#include "tpch_pqp_generator.hpp"

#include <numeric>
#include <ranges>
#include <set>
#include <string_view>

#include <aws/core/utils/logging/LogMacros.h>
#include <magic_enum/magic_enum.hpp>

#include "compiler/abstract_compiler.hpp"
#include "compiler/physical_query_plan/operator_proxy/aggregate_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/alias_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/export_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/filter_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/import_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/join_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/limit_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/partition_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/projection_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/sort_operator_proxy.hpp"
#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "constants.hpp"
#include "expression/binary_predicate_expression.hpp"
#include "expression/expression_functional.hpp"
#include "storage/backend/s3_utils.hpp"
#include "storage/formats/csv_reader.hpp"
#include "utils/pipeline_generator.hpp"

namespace skyrise {

TpchPqpGenerator::TpchPqpGenerator(const QueryId& query_id, const ScaleFactor& scale_factor,
                                   const ObjectReference& shuffle_storage_prefix,
                                   const Aws::Utils::Json::JsonValue& query_configuration,
                                   std::shared_ptr<const Aws::S3::S3Client> s3_client)
    : AbstractCompiler(query_id, scale_factor, shuffle_storage_prefix),
      query_configuration_(query_configuration),
      s3_client_(std::move(s3_client)) {
  ValidateQueryConfiguration();
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GeneratePqp() const {
  std::vector<std::shared_ptr<PqpPipeline>> result;
  switch (query_id_) {
    case QueryId::kTpchQ1:
      result = GenerateQ1();
      break;
    case QueryId::kTpchQ2:
      result = GenerateQ2();
      break;
    case QueryId::kTpchQ3:
      result = GenerateQ3();
      break;
    case QueryId::kTpchQ4:
      result = GenerateQ4();
      break;
    case QueryId::kTpchQ5:
      result = GenerateQ5();
      break;
    case QueryId::kTpchQ6:
      result = GenerateQ6();
      break;
    case QueryId::kTpchQ7:
      result = GenerateQ7();
      break;
    case QueryId::kTpchQ8:
      result = GenerateQ8();
      break;
    case QueryId::kTpchQ9:
      result = GenerateQ9();
      break;
    case QueryId::kTpchQ10:
      result = GenerateQ10();
      break;
    case QueryId::kTpchQ11:
      result = GenerateQ11();
      break;
    case QueryId::kTpchQ12:
      result = GenerateQ12();
      break;
    case QueryId::kTpchQ13:
      result = GenerateQ13();
      break;
    case QueryId::kTpchQ14:
      result = GenerateQ14();
      break;
    case QueryId::kTpchQ15:
      result = GenerateQ15();
      break;
    case QueryId::kTpchQ16:
      result = GenerateQ16();
      break;
    case QueryId::kTpchQ17:
      result = GenerateQ17();
      break;
    case QueryId::kTpchQ18:
      result = GenerateQ18();
      break;
    case QueryId::kTpchQ19:
      result = GenerateQ19();
      break;
    case QueryId::kTpchQ20:
      result = GenerateQ20();
      break;
    case QueryId::kTpchQ21:
      result = GenerateQ21();
      break;
    case QueryId::kTpchQ22:
      result = GenerateQ22();
      break;
    default:
      Fail("Unknown query.");
  }
  return result;
}

std::vector<ObjectReference> TpchPqpGenerator::ListTableObjects(const std::string& table_name,
                                                                const FileFormat& import_format) const {
  std::string scale_factor_infix;
  switch (scale_factor_) {
    case ScaleFactor::kSf1: {
      scale_factor_infix = "1";
    } break;
    case ScaleFactor::kSf10: {
      scale_factor_infix = "10";
    } break;
    case ScaleFactor::kSf100: {
      scale_factor_infix = "100";
    } break;
    case ScaleFactor::kSf1000: {
      scale_factor_infix = "1000";
    }
  }
  const std::string table_prefix = std::string("tpc-h/standard/") + GetFormatName(import_format) + "/sf" +
                                   scale_factor_infix + "/" + table_name + "/";

  const auto s3_client = s3_client_ ? s3_client_ : std::make_shared<Aws::S3::S3Client>();
  S3Storage s3_storage(s3_client, kS3BenchmarkDatasetsBucket);
  const auto outcome = s3_storage.List(table_prefix);
  Assert(!outcome.second.IsError(), outcome.second.GetMessage());

  std::vector<ObjectReference> objects;
  objects.reserve(outcome.first.size());
  for (const auto& object : outcome.first) {
    objects.emplace_back(kS3BenchmarkDatasetsBucket, object.GetIdentifier(), object.GetChecksum());
  }
  return objects;
}

std::vector<ObjectReference> TpchPqpGenerator::GenerateOutputObjectIds(size_t count, const std::string& prefix,
                                                                       const FileFormat export_format) const {
  std::vector<ObjectReference> object_ids;
  object_ids.reserve(count);
  while (count-- > 0) {
    const std::string object_id =
        shuffle_storage_.identifier + "/" + prefix + "/" + RandomString(8) + GetFormatExtension(export_format);
    object_ids.emplace_back(shuffle_storage_.bucket_name, object_id);
  }
  return object_ids;
}

std::shared_ptr<PqpPipeline> TpchPqpGenerator::GeneratePipeline(const std::string& pipeline_id,
                                                                const std::string& import_id,
                                                                const std::shared_ptr<AbstractOperatorProxy>& pqp,
                                                                const FileFormat& export_format,
                                                                std::vector<ObjectReference> input_objects,
                                                                std::vector<ObjectReference>& output_objects) {
  // output_objects.size() is the configured worker count. Round-robin distribution requires each worker to receive at
  // least one input file, so a worker_count larger than the input file count would leave workers idle and previously
  // hard-asserted. Cap the worker count to the number of input files and warn, keeping worker_count configurable
  // without crashing valid requests (e.g. worker_count=16 on a 4-file scan). output_objects is capped IN PLACE (by
  // reference) so the caller returns the same trimmed list to the successor pipeline — otherwise the successor would
  // reference intermediate objects that were never written by this pipeline.
  if (output_objects.size() > input_objects.size()) {
    AWS_LOGSTREAM_WARN(kCoordinatorTag.c_str(), "Pipeline " << pipeline_id << " requested " << output_objects.size()
                                                            << " workers but only " << input_objects.size()
                                                            << " input file(s) are available; capping worker count to "
                                                            << input_objects.size() << ".");
    output_objects.erase(output_objects.begin() + static_cast<std::ptrdiff_t>(input_objects.size()),
                         output_objects.end());
  }
  Assert(!output_objects.empty(), "A pipeline must have at least one worker / output object.");
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> worker_input_mappings;
  worker_input_mappings.resize(output_objects.size());
  std::string input_id;
  input_id.append(pipeline_id).append("-").append(import_id);
  for (size_t i = 0; i < input_objects.size(); ++i) {
    worker_input_mappings[i % worker_input_mappings.size()][input_id].push_back(input_objects[i]);
  }

  auto pipeline = std::make_shared<PqpPipeline>(pipeline_id, pqp);
  for (size_t i = 0; i < output_objects.size(); ++i) {
    const PipelineFragmentDefinition fragment(worker_input_mappings[i], output_objects[i], export_format);
    pipeline->AddFragmentDefinition(fragment);
  }

  return pipeline;
}

namespace {
// Top-level query configuration key selecting an alternative join order (see GetPlanShape()).
const std::string kPlanShapeKey = "plan_shape";
}  // namespace

size_t TpchPqpGenerator::GetWorkerCount(const std::string& pipeline_id) const {
  if (query_configuration_.View().KeyExists(pipeline_id) &&
      query_configuration_.View().GetObject(pipeline_id).KeyExists("worker_count")) {
    return query_configuration_.View().GetObject(pipeline_id).GetInt64("worker_count");
  }

  return 1;
}

JoinAlgorithm TpchPqpGenerator::GetJoinAlgorithmForPipeline(const std::string& pipeline_id) const {
  if (query_configuration_.View().KeyExists(pipeline_id) &&
      query_configuration_.View().GetObject(pipeline_id).KeyExists("join_algorithm")) {
    const std::string algorithm_name = query_configuration_.View().GetObject(pipeline_id).GetString("join_algorithm");
    // Fatal on an invalid name rather than silently defaulting: a typo must not quietly run a different join
    // algorithm than the benchmark requested. ValidateQueryConfiguration already rejects this at construction;
    // this Fail is the defense-in-depth fallback.
    const auto algorithm = magic_enum::enum_cast<JoinAlgorithm>(algorithm_name);
    Assert(algorithm.has_value(),
           "Unknown join_algorithm '" + algorithm_name + "' in query configuration for " + pipeline_id + ".");
    return algorithm.value();
  }

  return JoinAlgorithm::kPartitionedHashJoin;
}

std::string TpchPqpGenerator::GetPlanShape() const {
  if (query_configuration_.View().KeyExists(kPlanShapeKey)) {
    return query_configuration_.View().GetString(kPlanShapeKey);
  }
  return "";
}

void TpchPqpGenerator::ValidateQueryConfiguration() const {
  const auto configuration_view = query_configuration_.View();

  // Top-level keys are per-pipeline config objects, plus an optional schema_version. Fatal on invalid values / unknown
  // per-pipeline keys; absent keys are fine (they fall back to defaults). Note: "worker_memory" is an
  // accepted, documented key that is not yet consumed by the generator (worker memory sizing is not wired through this
  // path yet); it is allowlisted so a config following the PR's documentation is not rejected.
  static const std::set<std::string_view> kAllowedPipelineKeys = {"worker_count", "worker_memory", "join_algorithm"};
  static const std::string kSchemaVersionKey = "schema_version";

  for (const auto& [pipeline_id, pipeline_config] : configuration_view.GetAllObjects()) {
    if (pipeline_id == kSchemaVersionKey) {
      continue;
    }
    if (pipeline_id == kPlanShapeKey) {
      Assert(pipeline_config.IsString(), "The query configuration's plan_shape must be a string.");
      continue;
    }

    for (const auto& [key, value] : pipeline_config.GetAllObjects()) {
      Assert(kAllowedPipelineKeys.contains(std::string_view(key)),
             "Unknown key '" + std::string(key) + "' in query configuration for pipeline '" + std::string(pipeline_id) +
                 "'. Allowed keys: worker_count, worker_memory, join_algorithm.");
      if (key == "worker_count") {
        Assert(value.IsIntegerType() && value.AsInt64() > 0,
               "worker_count must be a positive integer for pipeline '" + std::string(pipeline_id) + "'.");
      }
    }

    if (pipeline_config.KeyExists("join_algorithm")) {
      const std::string algorithm_name = pipeline_config.GetString("join_algorithm");
      Assert(magic_enum::enum_cast<JoinAlgorithm>(algorithm_name).has_value(),
             "Unknown join_algorithm '" + algorithm_name + "' in query configuration for pipeline '" +
                 std::string(pipeline_id) + "'.");
    }
  }
}

void TpchPqpGenerator::SetAsPredecessorOf(std::optional<std::shared_ptr<PqpPipeline>> predecessor,
                                          std::optional<std::shared_ptr<PqpPipeline>> successor) {
  if (predecessor.has_value() && successor.has_value()) {
    predecessor.value()->SetAsPredecessorOf(successor.value());
  }
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::FilterNonEmptyPipelines(
    const std::vector<std::optional<std::shared_ptr<PqpPipeline>>>& pipelines) {
  auto pipelines_range = pipelines | std::views::filter([](const auto& opt) { return opt.has_value(); }) |
                         std::views::transform([](const auto& opt) { return opt.value(); });
  std::vector<std::shared_ptr<PqpPipeline>> result;
  result.reserve(pipelines.size());
  std::ranges::copy(pipelines_range, std::back_inserter(result));
  return result;
}

TpchPqpGeneratorConfig::TpchPqpGeneratorConfig(const CompilerName& compiler_name, const QueryId& query_id,
                                               const ScaleFactor& scale_factor,
                                               const ObjectReference& shuffle_storage_prefix,
                                               const Aws::Utils::Json::JsonValue& query_configuration)
    : AbstractCompilerConfig(compiler_name, query_id, scale_factor, shuffle_storage_prefix),
      query_configuration_(query_configuration) {}

std::shared_ptr<AbstractCompiler> TpchPqpGeneratorConfig::GenerateCompiler() const {
  return std::make_shared<TpchPqpGenerator>(query_id_, scale_factor_, shuffle_storage_, query_configuration_);
}

bool TpchPqpGeneratorConfig::operator==(const TpchPqpGeneratorConfig& other) const {
  return query_id_ == other.query_id_ && scale_factor_ == other.scale_factor_ &&
         shuffle_storage_ == other.shuffle_storage_ &&
         query_configuration_.View().WriteCompact() == other.query_configuration_.View().WriteCompact();
}

Aws::Utils::Json::JsonValue TpchPqpGeneratorConfig::ToJson() const {
  // Serialize the base fields, then add query_configuration_ (per-pipeline worker_count / worker_memory /
  // join_algorithm). Without this, FromJson reads back an empty configuration and workers fall back to defaults.
  return AbstractCompilerConfig::ToJson().WithObject(kCoordinatorRequestQueryConfigurationAttribute,
                                                     query_configuration_);
}

}  // namespace skyrise
