#include "scheduler/coordinator/lambda_executor.hpp"

#include <cmath>
#include <thread>

#include <aws/lambda/model/InvokeRequest.h>
#include <aws/sqs/model/ChangeMessageVisibilityRequest.h>
#include <aws/sqs/model/CreateQueueRequest.h>
#include <aws/sqs/model/DeleteMessageBatchRequest.h>
#include <aws/sqs/model/DeleteQueueRequest.h>
#include <aws/sqs/model/GetQueueUrlRequest.h>
#include <aws/sqs/model/ReceiveMessageRequest.h>

#include "client/base_client.hpp"
#include "compiler/physical_query_plan/pqp_serialization.hpp"
#include "configuration.hpp"
#include "constants.hpp"
#include "function/worker_invocation.hpp"
#include "scheduler/coordinator/sqs_failure_relay.hpp"
#include "scheduler/coordinator/sqs_worker_tracker.hpp"

namespace skyrise {

namespace {

// Materialize an array of JsonViews (as returned by JsonView::GetArray) into owning JsonValues, so it can be stored in
// a PqpPipelineFragmentExecutionResult that outlives the response buffer.
Aws::Utils::Array<Aws::Utils::Json::JsonValue> MaterializeJsonViewArray(
    const Aws::Utils::Array<Aws::Utils::Json::JsonView>& views) {
  Aws::Utils::Array<Aws::Utils::Json::JsonValue> values(views.GetLength());
  for (size_t i = 0; i < views.GetLength(); ++i) {
    values[i] = views.GetItem(i).Materialize();
  }
  return values;
}

}  // namespace

LambdaExecutor::LambdaExecutor(const std::shared_ptr<const BaseClient>& client, const std::string& worker_function_name)
    : client_(client), worker_function_name_(worker_function_name) {
  // Functions deployed with a failure queue (see UploadFunctions) get their failure records relayed; others fall back
  // to the collector's poll timeout.
  const auto queue_url_outcome = client_->GetSqsClient()->GetQueueUrl(
      Aws::SQS::Model::GetQueueUrlRequest().WithQueueName(GetFunctionFailureQueueName(worker_function_name_)));
  if (queue_url_outcome.IsSuccess()) {
    failure_relay_ =
        std::make_unique<SqsFailureRelay>(client_->GetSqsClient(), queue_url_outcome.GetResult().GetQueueUrl());
  } else {
    AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(), "No failure queue for " << worker_function_name_
                                                                        << "; worker failures without a response are "
                                                                           "detected by the poll timeout only.");
  }
}

LambdaExecutor::~LambdaExecutor() {
  // Backstop: the scheduler should already have called JoinCollectors() before being destroyed, but if a caller did
  // not (e.g. an early throw), request stop and join here so no collector outlives this object. Joining also guarantees
  // all callbacks have completed before we tear down the client and queues. Call the LambdaExecutor implementations
  // explicitly (not through virtual dispatch) — this is a destructor, and the overrides are final behavior here.
  LambdaExecutor::RequestStop();
  LambdaExecutor::JoinCollectors();

  // Each collector already deletes its own response queue when it finishes and records that in queue_deleted_flags_.
  // Only delete queues here whose collector never got that far (e.g. a caller that threw before Execute spawned the
  // collector, or a collector that exited via stop_requested before deleting). This avoids a second DeleteQueue on an
  // already-deleted queue, which the AWS SDK surfaces as a noisy QueueDoesNotExist HTTP 400.
  for (size_t i = 0; i < sqs_response_queue_urls_.size(); ++i) {
    if (i < queue_deleted_flags_.size() && queue_deleted_flags_[i]->load()) {
      continue;
    }
    const auto request = Aws::SQS::Model::DeleteQueueRequest().WithQueueUrl(sqs_response_queue_urls_[i]);
    client_->GetSqsClient()->DeleteQueue(request);
  }
}

void LambdaExecutor::Execute(
    const std::shared_ptr<PqpPipeline>& pqp_pipeline,
    const std::function<void(std::shared_ptr<PqpPipelineFragmentExecutionResult>)>& on_finished_callback) {
  std::string const sqs_response_queue_url = SetupSqsResponseQueue();
  sqs_response_queue_urls_.push_back(sqs_response_queue_url);
  queue_deleted_flags_.push_back(std::make_unique<std::atomic<bool>>(false));
  AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(), "Executing lambda pipeline "
                                                  << pqp_pipeline->Identity()
                                                  << " on SQS queue: " << sqs_response_queue_url);
  Aws::Lambda::Model::InvokeRequest invoke_request;
  invoke_request.WithFunctionName(worker_function_name_).WithInvocationType(Aws::Lambda::Model::InvocationType::Event);

  const std::string serialized_pqp_pipeline_template =
      SerializePqp(pqp_pipeline->PqpPipelineFragmentTemplate()->TemplatedPlan());
  auto request_body = Aws::Utils::Json::JsonValue().WithString(kWorkerRequestPqpPipelineTemplateAttribute,
                                                               serialized_pqp_pipeline_template);

  const std::vector<PipelineFragmentDefinition>& fragment_definitions = pqp_pipeline->FragmentDefinitions();
  const size_t fragment_count = fragment_definitions.size();
  const size_t fragments_per_worker_count =
      std::ceil(fragment_count / static_cast<double>(kWorkerRecursiveInvocationThreshold));

  const std::string pipeline_id = pqp_pipeline->Identity();
  const std::string worker_id_prefix = pipeline_id + "-worker";
  size_t worker_count = 0;

  for (size_t i = 0; i < fragment_count; i += fragments_per_worker_count) {
    const auto batch_size = std::min(fragments_per_worker_count, fragment_count - i);
    Aws::Utils::Array<Aws::Utils::Json::JsonValue> fragment_array(batch_size);
    for (size_t j = 0; j < batch_size; ++j) {
      fragment_array.GetItem(j) = Aws::Utils::Json::JsonValue().WithObject(kWorkerRequestFragmentDefinitionAttribute,
                                                                           fragment_definitions[i + j].ToJson());
    }
    request_body.WithArray(kWorkerRequestFragmentDefinitionsAttribute, fragment_array);

    const std::string worker_id = worker_id_prefix + std::to_string(worker_count);
    request_body.WithString(kWorkerRequestIdAttribute, worker_id)
        .WithString(kPipelineIdAttribute, pipeline_id)
        .WithString(kRequestResponseQueueUrlAttribute, sqs_response_queue_url);

    const auto payload = SerializeWorkerInvocationRequest(request_body);

    const auto request_stream = std::make_shared<Aws::StringStream>(payload);
    invoke_request.SetBody(request_stream);

    const auto lambda_client = client_->GetLambdaClient();
    lambda_client->InvokeAsync(
        invoke_request,
        [&](const Aws::Lambda::LambdaClient* /*client*/, const Aws::Lambda::Model::InvokeRequest& /*request*/,
            const Aws::Lambda::Model::InvokeOutcome& outcome,
            const std::shared_ptr<const Aws::Client::AsyncCallerContext>& /*context*/) {
          if (!outcome.IsSuccess()) {
            AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                                "Error invoking function: " << outcome.GetError().GetMessage());
          }
        });

    ++worker_count;
  }

  // Keep the collector JOINABLE (do not detach): the scheduler joins all collectors via JoinCollectors() before it is
  // destroyed, so a collector can never call on_finished_callback into freed scheduler state. std::cref keeps the
  // stop-flag reference stable across the thread's lifetime (the LambdaExecutor outlives the threads it joins).
  collector_threads_.emplace_back(CollectSqsMessages, client_->GetSqsClient(), sqs_response_queue_url, pipeline_id,
                                  fragment_count, on_finished_callback, std::cref(stop_requested_),
                                  std::ref(*queue_deleted_flags_.back()));
}

void LambdaExecutor::RequestStop() {
  stop_requested_.store(true);
  if (failure_relay_) {
    failure_relay_->RequestStop();
  }
}

void LambdaExecutor::JoinCollectors() {
  for (auto& collector_thread : collector_threads_) {
    if (collector_thread.joinable()) {
      collector_thread.join();
    }
  }
  collector_threads_.clear();
  // All pipeline collectors have finished, so no failure record can still matter: stop the relay and join it. Without
  // this, a query that succeeds (the scheduler then joins without RequestStop()) would wait for the relay forever.
  if (failure_relay_) {
    failure_relay_->Join();
  }
}

std::string LambdaExecutor::SetupSqsResponseQueue() const {
  const std::string queue_name = std::string(kRequestResponseQueueNamePrefix) + RandomString(8);
  Aws::SQS::Model::CreateQueueRequest request;
  request.WithQueueName(queue_name);
  const auto outcome = client_->GetSqsClient()->CreateQueue(request);
  Assert(outcome.IsSuccess(), outcome.GetError().GetMessage());
  return outcome.GetResult().GetQueueUrl();
}

void LambdaExecutor::CollectSqsMessages(
    const std::shared_ptr<const Aws::SQS::SQSClient>& sqs_client, const std::string& sqs_response_queue_url,
    const std::string pipeline_id, const size_t invocation_count,
    const std::function<void(std::shared_ptr<PqpPipelineFragmentExecutionResult>)> on_finished_callback,
    const std::atomic<bool>& stop_requested, std::atomic<bool>& queue_deleted) {
  // Delivers each worker's result to the scheduler exactly once (SqsWorkerTracker collapses SQS at-least-once
  // duplicates, double invocations, and failure-then-success retries), then tears down the queue. Runs synchronously:
  // one joinable collector thread per pipeline provides cross-pipeline concurrency, and each ReceiveMessage batch
  // (<=10 messages) is handled inline, so no unbounded worker threads are spawned.
  SqsWorkerTracker worker_tracker;

  const auto receive_message_request =
      Aws::SQS::Model::ReceiveMessageRequest()
          .WithQueueUrl(sqs_response_queue_url)
          .WithMaxNumberOfMessages(10)
          .WithWaitTimeSeconds(static_cast<int>(kSqsResponseCollectorLongPollWaitSeconds));

  auto const deliver_result = [&](const Aws::Utils::Json::JsonView& response_view) {
    Assert(pipeline_id == response_view.GetString(kPipelineIdAttribute),
           "Worker response arrived to the wrong handler.");
    AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(),
                       "Worker Message Processed "
                           << response_view.GetString(kWorkerResponseIdAttribute)
                           << "'s response - SQS response handler of pipeline " << pipeline_id
                           << " success=" << (response_view.GetInteger(kResponseIsSuccessAttribute) != 0));
    on_finished_callback(std::make_shared<PqpPipelineFragmentExecutionResult>(PqpPipelineFragmentExecutionResult{
        .pipeline_id = pipeline_id,
        .worker_id = response_view.GetString(kWorkerResponseIdAttribute),
        .is_success = response_view.GetInteger(kResponseIsSuccessAttribute) != 0,
        .message = response_view.GetString(kResponseMessageAttribute),
        .runtime_ms = static_cast<size_t>(response_view.GetInteger(kWorkerResponseRuntimeMsAttribute)),
        .function_instance_size_mb = static_cast<size_t>(response_view.GetInt64(kWorkerResponseMemorySizeMbAttribute)),
        .export_data_size_bytes =
            static_cast<size_t>(response_view.GetInteger(kWorkerResponseExportDataSizeBytesAttribute)),
        .import_data_size_bytes =
            static_cast<size_t>(response_view.GetInteger(kWorkerResponseImportDataSizeBytesAttribute)),
        .metering = response_view.GetObject(kResponseMeteringAttribute).Materialize(),
        .operator_statistics =
            MaterializeJsonViewArray(response_view.GetArray(kWorkerResponseOperatorStatisticsAttribute)),
        .output_object = response_view.KeyExists(kWorkerResponseOutputObjectAttribute)
                             ? std::make_optional(ObjectReference::FromJson(
                                   response_view.GetObject(kWorkerResponseOutputObjectAttribute)))
                             : std::nullopt,
        .output_target_uri = response_view.KeyExists(kWorkerResponseOutputTargetUriAttribute)
                                 ? response_view.GetString(kWorkerResponseOutputTargetUriAttribute)
                                 : "",
    }));
  };

  // Turns a lost/never-responding worker into a structured failure so the scheduler aborts promptly instead of the
  // whole query hanging until the coordinator's own timeout.
  auto const fail_missing_workers = [&](const std::string& reason) {
    const size_t missing_count = invocation_count - worker_tracker.DistinctCount();
    AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(), "SQS collector for pipeline "
                                                     << pipeline_id << " giving up with " << missing_count
                                                     << " worker(s) still un-responded: " << reason);
    on_finished_callback(std::make_shared<PqpPipelineFragmentExecutionResult>(PqpPipelineFragmentExecutionResult{
        .pipeline_id = pipeline_id,
        .worker_id = pipeline_id + "-missing",
        .is_success = false,
        .message = "SQS collector gave up: " + reason + " (" + std::to_string(missing_count) + " of " +
                   std::to_string(invocation_count) + " workers never responded)",
        .runtime_ms = 0,
        .function_instance_size_mb = 0,
        .export_data_size_bytes = 0,
        .import_data_size_bytes = 0,
        .metering = Aws::Utils::Json::JsonValue(),
        .operator_statistics = {},
        .output_target_uri = "",
    }));
  };

  size_t consecutive_empty_poll_count = 0;
  bool gave_up = false;

  while (worker_tracker.DistinctCount() < invocation_count) {
    // Cooperative stop: the scheduler requests stop when the query is already finishing/aborting. Exit promptly WITHOUT
    // synthesizing a failure result — the scheduler is being torn down, so invoking the callback here is pointless and
    // must be avoided while JoinCollectors() is in progress.
    if (stop_requested.load()) {
      break;
    }
    const auto receive_message_outcome = sqs_client->ReceiveMessage(receive_message_request);
    if (!receive_message_outcome.IsSuccess()) {
      fail_missing_workers("ReceiveMessage failed: " + receive_message_outcome.GetError().GetMessage());
      gave_up = true;
      break;
    }

    const auto& messages = receive_message_outcome.GetResult().GetMessages();
    if (messages.empty()) {
      if (++consecutive_empty_poll_count >= kSqsResponseCollectorMaxEmptyPollCount) {
        fail_missing_workers("no worker responses received within the poll-timeout window");
        gave_up = true;
        break;
      }
      continue;
    }
    consecutive_empty_poll_count = 0;

    auto delete_request = Aws::SQS::Model::DeleteMessageBatchRequest().WithQueueUrl(sqs_response_queue_url);
    for (const auto& message : messages) {
      // Defense-in-depth: this collector runs on a background thread, so an uncaught exception here would
      // std::terminate the whole coordinator. One malformed message must not crash the process — log and continue.
      try {
        // Keep the JsonValue alive: JsonView only references it, so taking .View() on a temporary would dangle.
        const auto response = Aws::Utils::Json::JsonValue(message.GetBody());
        const auto response_view = response.View();
        const std::string responder_worker_id = response_view.GetString(kWorkerResponseIdAttribute);

        // Deliver the first response per worker (success OR failure); drop later duplicates.
        if (worker_tracker.Observe(responder_worker_id) == SqsWorkerTracker::Disposition::kDeliver) {
          deliver_result(response_view);
        } else {
          AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(), "Duplicate message on SQS queue from worker "
                                                          << responder_worker_id << ". Message dropped.");
        }
      } catch (const std::exception& exception) {
        AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                            "SQS collector swallowed exception while handling message: " << exception.what());
      }
      delete_request.AddEntries(Aws::SQS::Model::DeleteMessageBatchRequestEntry()
                                    .WithId(std::to_string(delete_request.GetEntries().size()))
                                    .WithReceiptHandle(message.GetReceiptHandle()));
    }
    // ReceiveMessage returns at most ten messages, matching the batch-delete limit. Acknowledge the whole batch
    // after processing it to avoid a serial network round trip per worker. Failed deletions may be redelivered;
    // worker_tracker still prevents duplicate callbacks, and final queue deletion removes any remaining messages.
    const auto delete_outcome = sqs_client->DeleteMessageBatch(delete_request);
    if (!delete_outcome.IsSuccess()) {
      AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                          "Failed to remove SQS message batch: " << delete_outcome.GetError().GetMessage());
    } else {
      for (const auto& failure : delete_outcome.GetResult().GetFailed()) {
        AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(), "Failed to remove SQS batch entry " << failure.GetId() << ": "
                                                                                         << failure.GetCode() << " "
                                                                                         << failure.GetMessage());
      }
    }
  }

  // Delete this pipeline's response queue now that the collector is done, rather than leaving it alive for the whole
  // query lifetime. ~LambdaExecutor also deletes it as an idempotent best-effort backstop.
  const auto delete_queue_outcome =
      sqs_client->DeleteQueue(Aws::SQS::Model::DeleteQueueRequest().WithQueueUrl(sqs_response_queue_url));
  if (delete_queue_outcome.IsSuccess()) {
    // Record the deletion so ~LambdaExecutor does not re-delete this queue (which would log a QueueDoesNotExist 400).
    queue_deleted.store(true);
  } else {
    AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(),
                        "Failed to delete SQS response queue " << delete_queue_outcome.GetError().GetMessage());
  }

  if (gave_up) {
    AWS_LOGSTREAM_ERROR(kCoordinatorTag.c_str(), "SQS collector for pipeline " << pipeline_id << " terminated early.");
  }
}

}  // namespace skyrise
