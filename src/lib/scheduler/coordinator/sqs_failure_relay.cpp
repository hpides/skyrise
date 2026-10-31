#include "sqs_failure_relay.hpp"

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <utility>

#include <aws/core/utils/base64/Base64.h>
#include <aws/sqs/model/DeleteMessageRequest.h>
#include <aws/sqs/model/ReceiveMessageRequest.h>
#include <aws/sqs/model/SendMessageRequest.h>

#include "configuration.hpp"
#include "constants.hpp"
#include "utils/assert.hpp"
#include "utils/compression.hpp"

namespace skyrise {

SqsFailureRelay::SqsFailureRelay(std::shared_ptr<const Aws::SQS::SQSClient> sqs_client, std::string failure_queue_url)
    : thread_(Run, std::move(sqs_client), std::move(failure_queue_url)) {}

void SqsFailureRelay::RequestStop() { thread_.request_stop(); }

void SqsFailureRelay::Join() {
  RequestStop();
  if (thread_.joinable()) {
    thread_.join();
  }
}

void SqsFailureRelay::Run(const std::stop_token& stop_token,
                          const std::shared_ptr<const Aws::SQS::SQSClient>& sqs_client,
                          const std::string& failure_queue_url) {
  // Avoid a server-side long poll on the query's completion path. Between empty polls, wait on a stop-aware condition
  // variable so that joining an idle relay does not add the polling interval to the measured query runtime.
  auto receive_message_request = Aws::SQS::Model::ReceiveMessageRequest()
                                     .WithQueueUrl(failure_queue_url)
                                     .WithMaxNumberOfMessages(10)
                                     .WithWaitTimeSeconds(0);
  receive_message_request.SetContinueRequestHandler(
      [stop_token](const Aws::Http::HttpRequest* /*request*/) { return !stop_token.stop_requested(); });
  std::mutex wait_mutex;
  std::condition_variable_any poll_condition;

  while (!stop_token.stop_requested()) {
    const auto receive_message_outcome = sqs_client->ReceiveMessage(receive_message_request);
    if (stop_token.stop_requested()) {
      return;
    }
    if (!receive_message_outcome.IsSuccess()) {
      AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                          "Failure relay: ReceiveMessage failed: " << receive_message_outcome.GetError().GetMessage());
    } else {
      for (const auto& message : receive_message_outcome.GetResult().GetMessages()) {
        if (stop_token.stop_requested()) {
          return;
        }
        // A malformed record is discarded, but a failed forward remains in SQS for redelivery.
        bool forwarding = false;
        try {
          const auto record = Aws::Utils::Json::JsonValue(message.GetBody());
          Assert(record.WasParseSuccessful(), "Failure record is not valid JSON.");
          const auto record_view = record.View();
          Assert(record_view.IsObject() && record_view.ValueExists("requestPayload"),
                 "Failure record is missing its worker request.");
          auto request = record_view.GetObject("requestPayload").Materialize();
          if (request.View().KeyExists(kRequestCompressedAttribute)) {
            Assert(request.View().ValueExists(kRequestDecompressedSizeAttribute) &&
                       request.View().GetInt64(kRequestDecompressedSizeAttribute) > 0,
                   "Missing or invalid decompressed request size.");
            const auto compressed =
                Aws::Utils::Base64::Base64().Decode(request.View().GetString(kRequestCompressedAttribute));
            request = Aws::Utils::Json::JsonValue(Decompress(
                std::string(reinterpret_cast<const char*>(compressed.GetUnderlyingData()), compressed.GetLength()),
                static_cast<size_t>(request.View().GetInt64(kRequestDecompressedSizeAttribute))));
          }
          const auto request_view = request.View();
          Assert(request.WasParseSuccessful() && request_view.IsObject(), "Invalid worker request in failure record.");
          Assert(request_view.ValueExists(kWorkerRequestIdAttribute) &&
                     request_view.ValueExists(kPipelineIdAttribute) &&
                     request_view.ValueExists(kRequestResponseQueueUrlAttribute),
                 "Failure record is missing worker response routing fields.");
          const std::string worker_id = request_view.GetString(kWorkerRequestIdAttribute);
          const std::string pipeline_id = request_view.GetString(kPipelineIdAttribute);
          const std::string response_queue_url = request_view.GetString(kRequestResponseQueueUrlAttribute);
          Assert(!worker_id.empty() && !pipeline_id.empty() && !response_queue_url.empty(),
                 "Failure record is missing worker response routing fields.");

          std::string reason = "Lambda invocation failed";
          if (record_view.ValueExists("requestContext")) {
            const auto request_context = record_view.GetObject("requestContext");
            if (request_context.IsObject() && request_context.ValueExists("condition")) {
              reason = request_context.GetString("condition");
            }
          }
          const auto response_payload = record_view.ValueExists("responsePayload")
                                            ? record_view.GetObject("responsePayload")
                                            : Aws::Utils::Json::JsonView();
          if (response_payload.IsObject()) {
            const auto error_type =
                response_payload.ValueExists("errorType") ? response_payload.GetString("errorType") : "";
            const auto error_message =
                response_payload.ValueExists("errorMessage") ? response_payload.GetString("errorMessage") : "";
            if (!error_type.empty() || !error_message.empty()) {
              reason = error_type;
              if (!error_type.empty() && !error_message.empty()) {
                reason += ": ";
              }
              reason += error_message;
            }
          }

          AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(), "Failure relay: worker "
                                                           << worker_id << " of pipeline " << pipeline_id
                                                           << " failed without responding (" << reason << ").");
          Aws::Utils::Json::JsonValue response;
          response.WithInteger(kResponseIsSuccessAttribute, 0)
              .WithString(kResponseMessageAttribute, "Worker failed without responding: " + reason)
              .WithString(kWorkerResponseIdAttribute, worker_id)
              .WithString(kPipelineIdAttribute, pipeline_id)
              .WithInteger(kWorkerResponseRuntimeMsAttribute, 0)
              .WithInteger(kWorkerResponseMemorySizeMbAttribute, 0)
              .WithInt64(kWorkerResponseImportDataSizeBytesAttribute, 0)
              .WithInt64(kWorkerResponseExportDataSizeBytesAttribute, 0)
              .WithObject(kResponseMeteringAttribute, Aws::Utils::Json::JsonValue())
              .WithArray(kWorkerResponseOperatorStatisticsAttribute, Aws::Utils::Array<Aws::Utils::Json::JsonValue>(0));

          forwarding = true;
          const auto send_outcome = sqs_client->SendMessage(Aws::SQS::Model::SendMessageRequest()
                                                                .WithQueueUrl(response_queue_url)
                                                                .WithMessageBody(response.View().WriteCompact()));
          if (!send_outcome.IsSuccess() &&
              send_outcome.GetError().GetErrorType() != Aws::SQS::SQSErrors::QUEUE_DOES_NOT_EXIST) {
            AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(), "Failure relay: retaining record after SendMessage failed: "
                                                             << send_outcome.GetError().GetMessage());
            continue;
          }
          forwarding = false;
          // A response queue that has already been deleted belongs to a finished query; its record can be discarded.
        } catch (const std::exception& exception) {
          if (forwarding) {
            AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                                "Failure relay: retaining record after forwarding threw: " << exception.what());
            continue;
          }
          AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                              "Failure relay: dropping unparseable record: " << exception.what());
        }
        const auto delete_outcome = sqs_client->DeleteMessage(Aws::SQS::Model::DeleteMessageRequest()
                                                                  .WithQueueUrl(failure_queue_url)
                                                                  .WithReceiptHandle(message.GetReceiptHandle()));
        if (!delete_outcome.IsSuccess()) {
          AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                              "Failure relay: DeleteMessage failed: " << delete_outcome.GetError().GetMessage());
        }
      }
      if (!receive_message_outcome.GetResult().GetMessages().empty()) {
        continue;
      }
    }

    std::unique_lock lock(wait_mutex);
    poll_condition.wait_for(lock, stop_token, std::chrono::milliseconds(kFailureRelayPollIntervalMilliseconds),
                            [] { return false; });
  }
}

}  // namespace skyrise
