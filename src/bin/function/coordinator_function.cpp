#include "coordinator_function.hpp"

#include <set>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <aws/core/utils/json/JsonSerializer.h>
#include <boost/math/tools/config.hpp>
#include <boost/mpl/min_max.hpp>

#include "client/coordinator_client.hpp"
#include "compiler/abstract_compiler.hpp"
#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "compiler/physical_query_plan/pqp_serialization.hpp"
#include "constants.hpp"
#include "scheduler/coordinator/lambda_executor.hpp"
#include "utils/costs/cost_calculator.hpp"

namespace {

struct PipelineWorkerStatistics final {
  explicit PipelineWorkerStatistics() = default;

  size_t fragment_count = 0;

  std::vector<size_t> fragment_runtimes;
  size_t average_runtime_ms = 0;
  size_t max_fragment_runtime_ms = 0;

  std::vector<size_t> fragment_bytes_consumed;
  size_t average_bytes_consumed = 0;
  size_t max_bytes_consumed = 0;

  std::vector<size_t> fragment_bytes_written;
  size_t average_bytes_written = 0;
  size_t max_bytes_written = 0;

  // Per-worker operator statistics, positionally aligned with the fragment_* vectors: entry i holds worker i's
  // per-operator records (see OperatorPerformanceData).
  std::vector<Aws::Utils::Array<Aws::Utils::Json::JsonValue>> fragment_operator_statistics;

  Aws::Utils::Json::JsonValue ToJson() const {
    Aws::Utils::Json::JsonValue pipeline_json;

    pipeline_json.WithInteger("fragment_count", fragment_count)
        .WithInt64("avg_runtime", average_runtime_ms)
        .WithInt64("max_fragment_runtime", max_fragment_runtime_ms)
        .WithInt64("avg_bytes_consumed", average_bytes_consumed)
        .WithInt64("max_bytes_consumed", max_bytes_consumed)
        .WithInt64("avg_bytes_written", average_bytes_written)
        .WithInt64("max_bytes_written", max_bytes_written);

    Aws::Utils::Array<Aws::Utils::Json::JsonValue> json_fragment_runtimes(fragment_count);
    Aws::Utils::Array<Aws::Utils::Json::JsonValue> json_fragment_bytes_consumed(fragment_count);
    Aws::Utils::Array<Aws::Utils::Json::JsonValue> json_fragment_bytes_written(fragment_count);

    for (size_t i = 0; i < fragment_count; ++i) {
      Aws::Utils::Json::JsonValue runtime_json;
      json_fragment_runtimes[i] = runtime_json.AsInteger(fragment_runtimes[i]);

      Aws::Utils::Json::JsonValue bytes_consumed_json;
      json_fragment_bytes_consumed[i] = bytes_consumed_json.AsInteger(fragment_bytes_consumed[i]);

      Aws::Utils::Json::JsonValue bytes_written_json;
      json_fragment_bytes_written[i] = bytes_written_json.AsInteger(fragment_bytes_written[i]);
    }

    pipeline_json.WithArray("fragment_runtimes", json_fragment_runtimes);
    pipeline_json.WithArray("fragment_bytes_consumed", json_fragment_bytes_consumed);
    pipeline_json.WithArray("fragment_bytes_written", json_fragment_bytes_written);

    // Per-worker operator statistics as an array of arrays: entry i is worker i's list of per-operator records.
    Aws::Utils::Array<Aws::Utils::Json::JsonValue> json_fragment_operator_statistics(
        fragment_operator_statistics.size());
    for (size_t i = 0; i < fragment_operator_statistics.size(); ++i) {
      json_fragment_operator_statistics[i] = Aws::Utils::Json::JsonValue().AsArray(fragment_operator_statistics[i]);
    }
    pipeline_json.WithArray("fragment_operator_statistics", json_fragment_operator_statistics);

    return pipeline_json;
  }
};

PipelineWorkerStatistics GetPipelineWorkerStatistics(const std::shared_ptr<skyrise::PqpPipelineTask>& pipeline_task) {
  PipelineWorkerStatistics statistics;
  statistics.fragment_count = pipeline_task->fragment_execution_results.size();
  statistics.max_fragment_runtime_ms = 0;
  statistics.average_runtime_ms = 0;
  statistics.max_bytes_consumed = 0;
  statistics.average_bytes_consumed = 0;
  statistics.max_bytes_written = 0;
  statistics.average_bytes_written = 0;
  for (const auto& fragment_execution_result : pipeline_task->fragment_execution_results) {
    statistics.fragment_runtimes.push_back(fragment_execution_result->runtime_ms);
    statistics.fragment_bytes_consumed.push_back(fragment_execution_result->import_data_size_bytes);
    statistics.fragment_bytes_written.push_back(fragment_execution_result->export_data_size_bytes);
    statistics.fragment_operator_statistics.push_back(fragment_execution_result->operator_statistics);
    statistics.average_runtime_ms += fragment_execution_result->runtime_ms;
    statistics.max_fragment_runtime_ms =
        std::max(statistics.max_fragment_runtime_ms, fragment_execution_result->runtime_ms);
    statistics.average_bytes_consumed += fragment_execution_result->import_data_size_bytes;
    statistics.max_bytes_consumed =
        std::max(statistics.max_bytes_consumed, fragment_execution_result->import_data_size_bytes);
    statistics.average_bytes_written += fragment_execution_result->export_data_size_bytes;
    statistics.max_bytes_written =
        std::max(statistics.max_bytes_written, fragment_execution_result->export_data_size_bytes);
  }
  statistics.average_runtime_ms /= statistics.fragment_count;
  statistics.average_bytes_consumed /= statistics.fragment_count;
  statistics.average_bytes_written /= statistics.fragment_count;
  return statistics;
}

struct WorkerStatistics final {
  explicit WorkerStatistics() = default;

  size_t worker_memory_size_mb{0};
  size_t worker_invocation_count{0};
  size_t worker_accumulated_runtime_ms{0};
  size_t fragments_count{0};
  std::map<std::string, size_t> worker_accumulated_request_counts;
  std::map<std::string, PipelineWorkerStatistics> pipeline_workers_statistics;
};

WorkerStatistics GetWorkerStatistics(const std::vector<std::shared_ptr<skyrise::PqpPipelineTask>>& pipeline_tasks) {
  WorkerStatistics statistics;

  for (const auto& pipeline_task : pipeline_tasks) {
    const std::vector<std::shared_ptr<skyrise::PqpPipelineFragmentExecutionResult>>& fragment_execution_results =
        pipeline_task->fragment_execution_results;
    if (fragment_execution_results.empty()) {
      continue;
    }

    if (statistics.worker_memory_size_mb == 0) {
      statistics.worker_memory_size_mb = fragment_execution_results.front()->function_instance_size_mb;
    }

    statistics.worker_invocation_count += fragment_execution_results.size();

    statistics.pipeline_workers_statistics[pipeline_task->pqp_pipeline->Identity()] =
        GetPipelineWorkerStatistics(pipeline_task);

    for (const auto& fragment_execution_result : fragment_execution_results) {
      statistics.fragments_count++;
      statistics.worker_accumulated_runtime_ms += fragment_execution_result->runtime_ms;

      const auto& metering = fragment_execution_result->metering.View();
      for (const auto& request_type : metering.GetAllObjects()) {
        statistics.worker_accumulated_request_counts[request_type.first] += request_type.second.GetInteger("finished");
      }
    }
  }

  return statistics;
}

Aws::Utils::Json::JsonValue GetPipelineWorkerStatisticsJson(const WorkerStatistics& worker_statistics) {
  Aws::Utils::Json::JsonValue json;

  for (const auto& [pipeline_name, pipeline_stats] : worker_statistics.pipeline_workers_statistics) {
    const Aws::Utils::Json::JsonValue pipeline_stats_json = pipeline_stats.ToJson();
    json.WithObject(pipeline_name, pipeline_stats_json);
  }

  return json;
}

}  // namespace

namespace skyrise {

bool CoordinatorFunction::ValidateRequest(const Aws::Utils::Json::JsonView& request) {
  return request.KeyExists(kCoordinatorRequestCompilerNameAttribute) &&
         (request.KeyExists(kCoordinatorRequestQueryPlanAttribute) ||
          request.KeyExists(kCoordinatorRequestQueryStringAttribute)) &&
         request.KeyExists(kCoordinatorRequestScaleFactorAttribute) &&
         request.KeyExists(kCoordinatorRequestShuffleStorageAttribute) &&
         request.KeyExists(kCoordinatorRequestWorkerFunctionAttribute) &&
         request.KeyExists(kCoordinatorRequestQueryConfigurationAttribute);
}

namespace {
void AddCostStatisticsToQueryResult(size_t coordinator_runtime_ms, size_t coordinator_memory_size_mb,
                                    const WorkerStatistics& worker_statistics,
                                    const std::optional<std::shared_ptr<RequestTracker>>& coordinator_request_tracker,
                                    Aws::Utils::Json::JsonValue& query_result,
                                    const std::shared_ptr<const CostCalculator>& cost_calculator);
}  // namespace

aws::lambda_runtime::invocation_response CoordinatorFunction::OnHandleRequest(
    const Aws::Utils::Json::JsonView& request, std::optional<std::shared_ptr<RequestTracker>> request_tracker) const {
  AWS_LOGSTREAM_DEBUG(kCoordinatorTag.c_str(), std::string("Coordinator request: ") + request.WriteCompact());
  if (!ValidateRequest(request)) {
    return aws::lambda_runtime::invocation_response::failure("Invalid parameters provided.", "text/plain");
  }

  Aws::Utils::Json::JsonValue response;

  const auto compiler_config = AbstractCompilerConfig::FromJson(request);
  const auto compiler = compiler_config->GenerateCompiler();
  const std::vector<std::shared_ptr<PqpPipeline>> pipelines = compiler->GeneratePqp();
  const std::string worker_function_name = request.GetString(kCoordinatorRequestWorkerFunctionAttribute);

  const auto client = std::make_shared<CoordinatorClient>();
  const auto executor = std::make_shared<LambdaExecutor>(client, worker_function_name);

  try {
    PqpPipelineScheduler scheduler(executor, pipelines);
    AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(), "Starting execution.");
    const auto execution_start = std::chrono::steady_clock::now();
    const auto [result, tasks] = scheduler.Execute();
    if (scheduler.HasError()) {
      return aws::lambda_runtime::invocation_response::failure(scheduler.GetError(), "text/plain");
    }
    if (!result) {
      return aws::lambda_runtime::invocation_response::failure("Execution produced no result.", "text/plain");
    }
    AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(), "Finished execution.");

    const std::string result_url =
        std::const_pointer_cast<Aws::S3::S3Client>(client->GetS3Client())
            ->GeneratePresignedUrl(result->bucket_name, result->identifier, Aws::Http::HttpMethod::HTTP_GET, 3600);
    const size_t execution_runtime_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - execution_start)
            .count();

    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    const char* coordinator_memory_size_mb_string = std::getenv("AWS_LAMBDA_FUNCTION_MEMORY_SIZE");
    const size_t coordinator_memory_size_mb =
        coordinator_memory_size_mb_string != nullptr ? std::stoull(coordinator_memory_size_mb_string, nullptr, 10) : 0;

    const WorkerStatistics worker_statistics = GetWorkerStatistics(tasks);

    auto const cost_calculator =
        std::make_shared<const CostCalculator>(client->GetPricingClient(), client->GetClientRegion());

    Aws::Utils::Json::JsonValue serialized_statistics;
    serialized_statistics.WithInteger(kCoordinatorResponseExecutionRuntimeAttribute, execution_runtime_ms)
        .WithInteger(kCoordinatorResponseMemorySizeAttribute, coordinator_memory_size_mb)
        .WithInteger(kCoordinatorResponseWorkerMemorySizeAttribute, worker_statistics.worker_memory_size_mb)
        .WithInteger(kCoordinatorResponseWorkerInvocationCountAttribute, worker_statistics.worker_invocation_count)
        .WithInteger(kCoordinatorResponseWorkerAccumulatedRuntimeAttribute,
                     worker_statistics.worker_accumulated_runtime_ms);

    AddCostStatisticsToQueryResult(execution_runtime_ms, coordinator_memory_size_mb, worker_statistics, request_tracker,
                                   serialized_statistics, cost_calculator);

    serialized_statistics.WithObject("pipelines_stats", GetPipelineWorkerStatisticsJson(worker_statistics));

    // The executed plan, so that benchmark results are self-contained for plan feature extraction.
    Aws::Utils::Json::JsonValue serialized_pipelines;
    for (const auto& pipeline : pipelines) {
      Aws::Utils::Array<Aws::Utils::Json::JsonValue> predecessor_ids(pipeline->Predecessors().size());
      for (size_t i = 0; i < pipeline->Predecessors().size(); ++i) {
        predecessor_ids[i] = Aws::Utils::Json::JsonValue().AsString(pipeline->Predecessors()[i].lock()->Identity());
      }

      // Per import operator: the distinct objects read across all fragments and one example identifier, which tells
      // apart base table objects from intermediate results of a predecessor pipeline.
      std::unordered_map<std::string, std::set<std::string>> import_identity_to_object_identifiers;
      for (const auto& fragment_definition : pipeline->FragmentDefinitions()) {
        for (const auto& [identity, objects] : fragment_definition.identity_to_objects) {
          for (const auto& object : objects) {
            import_identity_to_object_identifiers[identity].insert(object.identifier);
          }
        }
      }
      Aws::Utils::Json::JsonValue serialized_inputs;
      for (const auto& [identity, object_identifiers] : import_identity_to_object_identifiers) {
        serialized_inputs.WithObject(identity,
                                     Aws::Utils::Json::JsonValue()
                                         .WithString("example_object", *object_identifiers.begin())
                                         .WithInt64("object_count", static_cast<int64_t>(object_identifiers.size())));
      }

      serialized_pipelines.WithObject(
          pipeline->Identity(),
          Aws::Utils::Json::JsonValue()
              .WithString("pqp_pipeline_template",
                          SerializePqp(pipeline->PqpPipelineFragmentTemplate()->TemplatedPlan()))
              .WithInt64("fragment_count", static_cast<int64_t>(pipeline->FragmentDefinitions().size()))
              .WithArray("predecessor_ids", predecessor_ids)
              .WithObject("inputs", serialized_inputs));
    }

    response.WithObject(kCoordinatorResponseResultObjectAttribute, result->ToJson())
        .WithString(kCoordinatorResponseResultUrlStringAttribute, result_url)
        .WithObject(kCoordinatorResponseExecutionStatisticsAttribute, serialized_statistics)
        .WithObject(kCoordinatorResponsePipelinesAttribute, serialized_pipelines);

  } catch (const std::exception& exception) {
    AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(), exception.what());
  }

  return aws::lambda_runtime::invocation_response::success(response.View().WriteCompact(), "application/json");
}

namespace {
// S3 request pricing has two tiers; tier-1 (PUT, COPY, POST, LIST) is ~10x tier-2 (GET and all others). Request names
// are formed as "S3:<OperationName>" by the request tracker. Classifying only PutObject as tier-1 under-charged
// multipart uploads (large exports) and LIST-heavy planning by ~10x.
bool IsS3Tier1Request(const std::string& request_name) {
  static const std::set<std::string_view> kS3Tier1Requests = {
      "S3:PutObject",
      "S3:CopyObject",
      "S3:PostObject",
      "S3:CreateMultipartUpload",
      "S3:UploadPart",
      "S3:UploadPartCopy",
      "S3:CompleteMultipartUpload",
      "S3:ListObjects",
      "S3:ListObjectsV2",
      "S3:ListObjectVersions",
      "S3:ListMultipartUploads",
      "S3:ListParts",
  };
  return kS3Tier1Requests.contains(request_name);
}

void AddCostStatisticsToQueryResult(size_t coordinator_runtime_ms, size_t coordinator_memory_size_mb,
                                    const WorkerStatistics& worker_statistics,
                                    const std::optional<std::shared_ptr<RequestTracker>>& coordinator_request_tracker,
                                    Aws::Utils::Json::JsonValue& query_result,
                                    const std::shared_ptr<const CostCalculator>& cost_calculator) {
  // Get Lambda compute costs.
  const double coordinator_cost =
      cost_calculator->CalculateCostLambda(coordinator_runtime_ms, coordinator_memory_size_mb);
  const double worker_cost = cost_calculator->CalculateCostLambda(worker_statistics.worker_accumulated_runtime_ms,
                                                                  worker_statistics.worker_memory_size_mb);
  const double compute_cost = coordinator_cost + worker_cost;

  Aws::Utils::Json::JsonValue request_count_statistics;
  size_t sqs_requests_count = 0;
  size_t s3_tier1_requests_count = 0;
  size_t s3_tier2_requests_count = 0;
  const size_t lambda_requests_count =
      1 /* coordinator invocation */ + worker_statistics.fragments_count /* worker invocations */;
  // TODO(bori00): consider the case when because of invocation errors, the same error gets invoked multiple times

  // add request counts from the workers
  for (auto const& [request_name, request_count] : worker_statistics.worker_accumulated_request_counts) {
    request_count_statistics.WithInt64(request_name, request_count);
    if (request_name.starts_with("SQS")) {
      sqs_requests_count += request_count;
    } else if (request_name.starts_with("S3")) {
      if (IsS3Tier1Request(request_name)) {
        s3_tier1_requests_count += request_count;
      } else {
        s3_tier2_requests_count += request_count;
      }
    }
  }

  // add request counts from the coordinator
  if (coordinator_request_tracker.has_value()) {
    for (auto const& [request_name, request_statistics] : coordinator_request_tracker.value()->GetRequests()) {
      if (request_name.starts_with("SQS")) {
        sqs_requests_count += request_statistics.finished;
      } else if (request_name.starts_with("S3")) {
        if (IsS3Tier1Request(request_name)) {
          s3_tier1_requests_count += request_statistics.finished;
        } else {
          s3_tier2_requests_count += request_statistics.finished;
        }
      }
    }
  }

  const double s3_requests_cost =
      cost_calculator->CalculateCostS3Requests(s3_tier1_requests_count, s3_tier2_requests_count);

  const double sqs_requests_cost = cost_calculator->CalculateCostSQSRequests(sqs_requests_count);

  const double lambda_requests_cost = cost_calculator->CalculateCostLambdaRequests(lambda_requests_count);

  query_result.WithDouble("execution_cost_dollars", compute_cost)
      .WithInt64("s3_tier1_requests_count", s3_tier1_requests_count)
      .WithInt64("s3_tier2_requests_count", s3_tier2_requests_count)
      .WithDouble("s3_request_cost_dollars", s3_requests_cost)
      .WithInt64("sqs_requests_count", sqs_requests_count)
      .WithDouble("sqs_requests_cost_dollars", sqs_requests_cost)
      .WithInt64("lambda_invocation_count", lambda_requests_count)
      .WithDouble("lambda_requests_cost_dollars", lambda_requests_cost)
      .WithDouble("total_cost_dollars", sqs_requests_cost + s3_requests_cost + compute_cost + lambda_requests_cost)
      .WithObject("worker_request_counts", request_count_statistics);
}
}  // namespace

}  // namespace skyrise

int main() {
  const skyrise::CoordinatorFunction coordinator;
  coordinator.HandleRequest();

  return 0;
}
