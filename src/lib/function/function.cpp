#include "function.hpp"

#include <chrono>
#include <cstdlib>
#include <thread>
#include <utility>

#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/utils/base64/Base64.h>
#include <aws/core/utils/logging/ConsoleLogSystem.h>
#include <aws/core/utils/logging/LogLevel.h>
#include <aws/sqs/SQSClient.h>
#include <aws/sqs/model/SendMessageRequest.h>
#include <malloc.h>

#include "constants.hpp"
#include "metering/request_tracker/request_tracker.hpp"
#include "utils/assert.hpp"
#include "utils/compression.hpp"
#include "utils/profiling/function_host_information.hpp"
#include "utils/signal_handler.hpp"
#include "utils/unit_conversion.hpp"

namespace skyrise {

void Function::HandleRequest() const {
  RegisterSignalHandler();
  std::set_new_handler(MemoryAllocationExceptionHandler);

  // Prevent the AWS SDK from attempting to read non-existent credential and config files in Lambda,
  // which would produce ERROR logs (e.g., "Failed to open file ... ~/.aws/config").
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  setenv("AWS_CONFIG_FILE", "/dev/null", /*overwrite=*/0);
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  setenv("AWS_SHARED_CREDENTIALS_FILE", "/dev/null", /*overwrite=*/0);
  // Prevent IMDS from being used for region detection in ClientConfiguration constructors.
  // Note: Aws::InitAPI() unconditionally creates the EC2MetadataClient object (and logs it),
  // but this env var ensures it is never actually queried on the network.
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  setenv("AWS_EC2_METADATA_DISABLED", "true", /*overwrite=*/0);

  auto request_tracker = std::make_shared<RequestTracker>();

  Aws::SDKOptions sdk_options;
  const Aws::Utils::Logging::LogLevel log_level{Aws::Utils::Logging::LogLevel::Info};
  const Aws::Utils::Logging::LogLevel crt_log_level{Aws::Utils::Logging::LogLevel::Warn};
  sdk_options.httpOptions.installSigPipeHandler = true;
  sdk_options.loggingOptions.logLevel = log_level;
  sdk_options.loggingOptions.logger_create_fn = [log_level] {
    return Aws::MakeShared<Aws::Utils::Logging::ConsoleLogSystem>("console_log_system", log_level);
  };
  sdk_options.loggingOptions.crt_logger_create_fn = [crt_log_level] {
    return Aws::MakeShared<Aws::Utils::Logging::DefaultCRTLogSystem>("default_crt_log_system", crt_log_level);
  };
  // Install the request tracker once; counters are reset per invocation.
  request_tracker->Install(&sdk_options);

  // Initialize the AWS SDK once for the lifetime of the Lambda container (across warm invocations).
  // Previously, InitAPI/ShutdownAPI were called per invocation, adding ~35ms of CRT/TLS/HTTP setup overhead each time.
  Aws::InitAPI(sdk_options);

  // Cache the SQS client across warm invocations to avoid re-creating it (CurlHandleContainer, signer, etc.) each time.
  std::shared_ptr<Aws::SQS::SQSClient> cached_sqs_client;

  auto const run_handler_callback = [&](const aws::lambda_runtime::invocation_request& request) {
    std::string payload = request.payload;
    auto request_json = Aws::Utils::Json::JsonValue(payload);
    auto request_json_view = request_json.View();

    const bool is_url_request = request_json_view.KeyExists(kLambdaFunctionUrlParametersAttribute);
    if (is_url_request) {
      payload = request_json_view.GetObject(kLambdaFunctionUrlParametersAttribute).WriteReadable();
      request_json = Aws::Utils::Json::JsonValue(payload);
      request_json_view = request_json.View();
    }

    const bool is_compression_enabled = request_json_view.KeyExists(kRequestCompressedAttribute) &&
                                        request_json_view.KeyExists(kRequestDecompressedSizeAttribute);
    if (is_compression_enabled) {
      // Decompression involves three steps:
      // Decoding, moving the data to a string, decompression.
      // Decoding:
      const std::string encoded_payload = request_json_view.GetString(kRequestCompressedAttribute);
      const size_t decompressed_size = request_json_view.GetInt64(kRequestDecompressedSizeAttribute);
      static const Aws::Utils::Base64::Base64 kBase64Codec;
      auto const buffer = kBase64Codec.Decode(encoded_payload);

      // Moving data to a string:
      std::string compressed_payload;
      compressed_payload.resize(buffer.GetSize());
      std::memcpy(compressed_payload.data(), buffer.GetUnderlyingData(), buffer.GetSize());
      // Decompression:
      payload = Decompress(compressed_payload, decompressed_size);
      request_json = Aws::Utils::Json::JsonValue(payload);
      request_json_view = request_json.View();
    }

    // If compression or anything else is used on the request, we have to make a non-const copy before changing it.
    auto request_copy = request;
    request_copy.payload = payload;

    const std::string response_sqs_queue = request_json_view.KeyExists(kRequestResponseQueueUrlAttribute)
                                               ? request_json_view.GetString(kRequestResponseQueueUrlAttribute)
                                               : "";
    const bool is_introspection_enabled = request_json_view.KeyExists(kRequestEnableIntrospection)
                                              ? request_json_view.GetBool(kRequestEnableIntrospection)
                                              : false;
    const bool is_metering_enabled =
        request_json_view.KeyExists(kRequestEnableMetering) ? request_json_view.GetBool(kRequestEnableMetering) : true;

    // Reset metering counters for this invocation (the tracker and monitoring factory persist across warm invocations).
    if (is_metering_enabled) {
      request_tracker->Reset();
    }

    auto response = aws::lambda_runtime::invocation_response::failure("", "application/json");
    try {
      response = HandlerFunction(request_copy, request_tracker);
      /**
       * If HandlerFunction() returns a response that is a valid JSON object,
       * the response is extended by introspection and (optional) metering information.
       */
      Aws::Utils::Json::JsonValue response_json(response.get_payload());
      if (response_json.WasParseSuccessful()) {
        // Introspection.
        if (is_introspection_enabled) {
          FunctionHostInformationCollector collector;
          const auto environment_id = collector.CollectInformationIdentification().id;
          Aws::Utils::Json::JsonValue introspection_json;
          introspection_json.WithString("environment_id", environment_id);
          response_json.WithObject("introspection", introspection_json);
        }
        // The key kResponseMeteringAttribute contains nested keys with counts for every kind of request made with the
        // AWS SDK. The counts will get reset after each invocation.
        if (is_metering_enabled) {
          if (!response_sqs_queue.empty()) {
            // If we later send the response to SQS, we already have to add the SQS-request to the metering statistics
            // before creating the final response.
            request_tracker->RegisterRequestSucceeded("SQS", "SendMessage");
            request_tracker->RegisterRequestFinished("SQS", "SendMessage");
          }
          request_tracker->WriteSummaryToJson(&response_json);
          request_tracker->Reset();
        }
        response = aws::lambda_runtime::invocation_response(response_json.View().WriteCompact(),
                                                            response.get_content_type(), response.is_success());
      }
    } catch (const std::exception& exception) {
      Aws::Utils::Json::JsonValue message;
      message.WithString(kResponseMessageAttribute, exception.what()).WithInteger(kResponseIsSuccessAttribute, 0);
      response = aws::lambda_runtime::invocation_response::failure(message.View().WriteCompact(), "application/json");
    }

    if (!response_sqs_queue.empty()) {
      if (!cached_sqs_client) {
        // Use EnvironmentAWSCredentialsProvider explicitly to avoid the DefaultAWSCredentialsProviderChain, which
        // probes profile files, SSO, STS, and IMDS — all producing ERROR logs on Lambda.
        const auto sqs_credentials_provider = std::make_shared<Aws::Auth::EnvironmentAWSCredentialsProvider>();
        const Aws::Client::ClientConfiguration sqs_config;
        cached_sqs_client = std::make_shared<Aws::SQS::SQSClient>(sqs_credentials_provider, sqs_config);
      }
      const auto outcome = cached_sqs_client->SendMessage(Aws::SQS::Model::SendMessageRequest()
                                                              .WithQueueUrl(response_sqs_queue)
                                                              .WithMessageBody(response.get_payload()));
      if (!outcome.IsSuccess()) {
        // Non-fatal: the coordinator may already have given up on this worker and torn down the response queue (a late
        // Lambda async retry then finds QueueDoesNotExist). Log and continue rather than DebugAssert-aborting the
        // worker — the coordinator has already synthesized a failure for this un-responded worker.
        std::cerr << kBaseTag << "\tFailed to send worker response to SQS queue " << response_sqs_queue << ": "
                  << outcome.GetError().GetMessage() << "\n";
      }
    }

    /* We observe a growth in memory usage for consecutive invocations.
     We tracked this down to large chunks in the heap not being released properly after free(), since they are not on
     top of the heap. malloc_trim() takes care of this.
    */
    malloc_trim(0);
    return response;
  };

  {
    aws::lambda_runtime::run_handler(run_handler_callback);
  }
  Aws::ShutdownAPI(sdk_options);
  DeregisterSignalHandler();
}

void Function::MemoryAllocationExceptionHandler() {
  std::set_new_handler(nullptr);

  // We forward the output to stderr instead of AWS logging to prevent further dynamic memory allocation.
  std::cerr << kBaseTag << "\tMemory allocation failed\n";

  FunctionHostInformationCollector collector;
  const auto resource_usage = collector.CollectInformationResourceUsage();

  std::cerr << kBaseTag << "\tSystem Available Memory: " << KBToMB(resource_usage.system_available_memory_kb) << " MB"
            << "\tSystem Free Memory " << KBToMB(resource_usage.system_free_memory_kb) << " MB\n"
            << "\tProcess-used Memory: " << KBToMB(resource_usage.process_used_memory_kb) << " MB"
            << "\tProcess-used Memory in RAM: " << KBToMB(resource_usage.process_used_memory_in_ram_kb) << " MB";
}

aws::lambda_runtime::invocation_response Function::HandlerFunction(
    const aws::lambda_runtime::invocation_request& request,
    std::optional<std::shared_ptr<RequestTracker>> request_tracker) const {
  const auto json_value = Aws::Utils::Json::JsonValue(request.payload);
  const auto json_view = json_value.View();

  if (json_view.KeyExists("warmup") && json_view.KeyExists("concurrency_duration_seconds")) {
    std::this_thread::sleep_for(std::chrono::seconds(json_view.GetInteger("concurrency_duration_seconds")));
    return aws::lambda_runtime::invocation_response::success(json_view.WriteCompact(), "application/json");
  }

  return OnHandleRequest(json_view, std::move(request_tracker));
}

}  // namespace skyrise
