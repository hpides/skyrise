#include "worker_function.hpp"

#include <chrono>

#include <aws/lambda/model/InvokeRequest.h>
#include <magic_enum/magic_enum.hpp>

#include "client/base_client.hpp"
#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "compiler/physical_query_plan/pqp_serialization.hpp"
#include "constants.hpp"
#include "function/worker_invocation.hpp"
#include "operator/execution_context.hpp"
#include "operator/export_operator.hpp"
#include "operator/import_operator.hpp"
#include "scheduler/worker/fragment_scheduler.hpp"
#include "scheduler/worker/operator_task.hpp"
#include "storage/backend/s3_storage.hpp"
#include "utils/profiling/function_host_information.hpp"

namespace skyrise {

bool WorkerFunction::ValidateRequest(const Aws::Utils::Json::JsonView& request) {
  return request.KeyExists(kWorkerRequestIdAttribute) &&
         request.KeyExists(kWorkerRequestPqpPipelineTemplateAttribute) &&
         request.KeyExists(kWorkerRequestFragmentDefinitionsAttribute) &&
         request.GetArray(kWorkerRequestFragmentDefinitionsAttribute).GetLength() > 0;
}

void WorkerFunction::InvokeRecursive(const Aws::Utils::Json::JsonView& request,
                                     const std::shared_ptr<skyrise::BaseClient>& client) {
  Assert(request.KeyExists(kRequestResponseQueueUrlAttribute),
         "Recursive worker invocation requires an SQS queue to process responses.");

  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  const char* worker_function_name = std::getenv("AWS_LAMBDA_FUNCTION_NAME");
  const std::string worker_id = request.GetString(kWorkerRequestIdAttribute);

  const auto lambda_client = client->GetLambdaClient();
  Aws::Lambda::Model::InvokeRequest invoke_request;
  invoke_request.WithFunctionName(worker_function_name)
      .WithInvocationType(Aws::Lambda::Model::InvocationType::Event)
      .SetLogType(Aws::Lambda::Model::LogType::None);

  auto new_invoke_payload = request.Materialize();
  Aws::Utils::Array<Aws::Utils::Json::JsonValue> fragment_array(1);

  const auto fragment_definitions = request.GetArray(kWorkerRequestFragmentDefinitionsAttribute);
  AWS_LOGSTREAM_DEBUG(kWorkerTag.c_str(), std::string("Recursively invoke ") +
                                              std::to_string(fragment_definitions.GetLength() - 1) +
                                              std::string(" workers."));

  // Start with the second definition, as the first one is assigned to this worker.
  for (size_t i = 1; i < fragment_definitions.GetLength(); i++) {
    new_invoke_payload.WithString(kWorkerRequestIdAttribute, worker_id + "-" + std::to_string(i));
    fragment_array[0] = fragment_definitions.GetItem(i).Materialize();
    new_invoke_payload.WithArray(kWorkerRequestFragmentDefinitionsAttribute, fragment_array);

    const auto payload_stream =
        std::make_shared<std::stringstream>(SerializeWorkerInvocationRequest(new_invoke_payload));
    invoke_request.SetBody(payload_stream);

    lambda_client->InvokeAsync(
        invoke_request,
        [&](const Aws::Lambda::LambdaClient* /*client*/, const Aws::Lambda::Model::InvokeRequest& /*request*/,
            const Aws::Lambda::Model::InvokeOutcome& outcome,
            const std::shared_ptr<const Aws::Client::AsyncCallerContext>& /*context*/) {
          if (!outcome.IsSuccess()) {
            AWS_LOGSTREAM_ERROR(kWorkerTag.c_str(), "Error invoking function: " << outcome.GetError().GetMessage());
          }
        });
  }
}

aws::lambda_runtime::invocation_response WorkerFunction::OnHandleRequest(
    const Aws::Utils::Json::JsonView& request,
    std::optional<std::shared_ptr<RequestTracker>> /* request_tracker */) const {
  const auto runtime_start = std::chrono::steady_clock::now();

  AWS_LOGSTREAM_DEBUG(kWorkerTag.c_str(), std::string("Worker request: ") + request.WriteCompact());
  if (!ValidateRequest(request)) {
    return aws::lambda_runtime::invocation_response::failure("Invalid parameters provided.", "text/plain");
  }

  const std::string worker_id = request.GetString(kWorkerRequestIdAttribute);
  const std::string pipeline_id = request.GetString(kPipelineIdAttribute);
  size_t export_data_size_bytes = 0;
  size_t import_data_size_bytes = 0;
  std::optional<ObjectReference> output_object;
  std::string output_target_uri;
  // Per-operator execution statistics for this fragment, one entry per operator in GetAllSubOperators() order. Filled
  // on success; left empty if the worker fails before the operators finish executing.
  Aws::Utils::Array<Aws::Utils::Json::JsonValue> operator_statistics;

  std::string response_string = "Worker executed successfully.";
  int success = 1;

  try {
    const auto client = std::make_shared<BaseClient>();
    const auto fragment_definitions = request.GetArray(kWorkerRequestFragmentDefinitionsAttribute);
    if (fragment_definitions.GetLength() > 1) {
      InvokeRecursive(request, client);
    }

    const auto s3_client = client->GetS3Client();
    // Get pipeline fragment scheduler and schedule the root operator instance.
    std::shared_ptr<FragmentScheduler> scheduler = std::make_shared<FragmentScheduler>();
    const std::shared_ptr<OperatorExecutionContext> context = std::make_shared<OperatorExecutionContext>(
        nullptr,
        [&s3_client](const std::string& storage_name) -> std::shared_ptr<Storage> {
          return std::make_shared<S3Storage>(s3_client, storage_name);
        },
        [&scheduler] { return scheduler; });

    const std::string serialized_pqp_pipeline = request.GetString(kWorkerRequestPqpPipelineTemplateAttribute);
    const std::shared_ptr<skyrise::AbstractOperatorProxy> pqp_pipeline = DeserializePqp(serialized_pqp_pipeline);
    Assert(pqp_pipeline != nullptr, "Unable to deserialize the PQP pipeline.");
    const auto fragment_template = std::make_shared<PipelineFragmentTemplate>(pqp_pipeline);

    const Aws::Utils::Json::JsonView serialized_fragment =
        fragment_definitions.GetItem(0).GetObject(kWorkerRequestFragmentDefinitionAttribute);
    auto fragment_definition = PipelineFragmentDefinition::FromJson(serialized_fragment);
    output_target_uri = fragment_definition.target_object.S3Uri();
    fragment_definition.target_object =
        MakeWorkerOutputObject(fragment_definition.target_object, fragment_definition.target_format);

    const auto executable_fragment = fragment_template->GenerateFragmentPlan(fragment_definition);
    const auto operator_tree = executable_fragment->GetOrCreateOperatorInstance();
    const auto operator_task = OperatorTask::GenerateTasksFromOperator(operator_tree, context).first;
    AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "Starting execution.");
    AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(),
                       "Executing worker id "
                           << worker_id << " on SQS queue: " << request.GetString(kRequestResponseQueueUrlAttribute));
    scheduler->ScheduleAndWaitForTasks(operator_task);
    AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "Finished execution.");
    export_data_size_bytes = std::static_pointer_cast<ExportOperator>(operator_tree)->GetBytesWritten();
    const auto& metadata = std::static_pointer_cast<ExportOperator>(operator_tree)->GetParquetMetadata();
    output_object = fragment_definition.target_object;
    output_object->size_bytes = export_data_size_bytes;
    output_object->parquet_metadata = metadata;

    auto const all_operators = operator_tree->GetAllSubOperators();
    operator_statistics = Aws::Utils::Array<Aws::Utils::Json::JsonValue>(all_operators.size());
    for (size_t operator_index = 0; operator_index < all_operators.size(); ++operator_index) {
      const auto& query_operator = all_operators[operator_index];
      if (query_operator->Type() == OperatorType::kImport) {
        auto const import_op = std::static_pointer_cast<const ImportOperator>(query_operator);
        import_data_size_bytes += import_op->BytesConsumed();
      }

      // operator_index is the position in the deterministic post-order traversal, so the same logical operator carries
      // the same index across every worker running this fragment. The coordinator uses it to line up per-operator
      // statistics when aggregating across workers.
      operator_statistics[operator_index] =
          query_operator->GetPerformanceData()
              .ToJson()
              .WithString("operator_type", std::string(magic_enum::enum_name(query_operator->Type())))
              .WithInteger("operator_index", static_cast<int>(operator_index));
    }

  } catch (const std::exception& exception) {
    AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), exception.what());
    AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "Replying with failure to the coordinator.");

    response_string = "Worker failed " + std::string(exception.what());
    success = 0;
  }

  const size_t runtime_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - runtime_start).count();

  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  const char* memory_size_mb_string = std::getenv("AWS_LAMBDA_FUNCTION_MEMORY_SIZE");
  const size_t memory_size_mb = memory_size_mb_string != nullptr ? std::stoull(memory_size_mb_string, nullptr, 10) : 0;

  Aws::Utils::Json::JsonValue response;
  response.WithInteger(kResponseIsSuccessAttribute, success)
      .WithString(kResponseMessageAttribute, response_string)
      .WithString(kWorkerResponseIdAttribute, worker_id)
      // TODO(bori00): extract constants.
      .WithString(kPipelineIdAttribute, pipeline_id)
      .WithInteger(kWorkerResponseRuntimeMsAttribute, runtime_ms)
      .WithInteger(kWorkerResponseMemorySizeMbAttribute, memory_size_mb)
      .WithInt64(kWorkerResponseImportDataSizeBytesAttribute, import_data_size_bytes)
      .WithInt64(kWorkerResponseExportDataSizeBytesAttribute, export_data_size_bytes)
      .WithArray(kWorkerResponseOperatorStatisticsAttribute, operator_statistics);
  if (success != 0 && output_object.has_value()) {
    response.WithObject(kWorkerResponseOutputObjectAttribute, output_object->ToJson())
        .WithString(kWorkerResponseOutputTargetUriAttribute, output_target_uri);
  }

  return aws::lambda_runtime::invocation_response::success(response.View().WriteCompact(), "application/json");
}

}  // namespace skyrise

int main() {
  const skyrise::WorkerFunction worker;
  worker.HandleRequest();

  return 0;
}
