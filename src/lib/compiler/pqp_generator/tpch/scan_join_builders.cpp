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
#include "compiler/pqp_generator/tpch_pqp_generator.hpp"
#include "compiler/pqp_generator/utils/pipeline_generator.hpp"
#include "constants.hpp"
#include "expression/binary_predicate_expression.hpp"
#include "expression/expression_functional.hpp"
#include "storage/backend/s3_utils.hpp"
#include "storage/formats/csv_reader.hpp"

namespace skyrise {

// Scan pipeline: import -> [filter] -> [projection] -> [partition for a partitioned-join successor] -> export.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateScan(const ScanSpec& spec) const {
  const std::string import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, spec.column_ids);
  import_operator->SetIdentity(import_id);
  std::shared_ptr<AbstractOperatorProxy> last = import_operator;
  if (spec.filter) {
    const auto filter_operator = std::make_shared<FilterOperatorProxy>(spec.filter);
    filter_operator->SetLeftInput(last);
    last = filter_operator;
  }
  size_t output_width = spec.column_ids.size();
  if (!spec.projection.empty()) {
    const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(spec.projection);
    projection_operator->SetLeftInput(last);
    last = projection_operator;
    output_width = spec.projection.size();
  }
  if (!spec.aggregates.empty()) {
    const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(spec.group_by, spec.aggregates);
    aggregate_operator->SetLeftInput(last);
    last = aggregate_operator;
    output_width = spec.group_by.size() + spec.aggregates.size();
  }
  const auto successor_algorithm = GetJoinAlgorithmForPipeline(spec.successor_pipeline_id);
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
                                            successor_algorithm == JoinAlgorithm::kBroadcastHashJoin);
  if (spec.partition_column.has_value() && successor_algorithm != JoinAlgorithm::kBroadcastHashJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{*spec.partition_column},
                                                   GetWorkerCount(spec.successor_pipeline_id)),
        /* sort_within_partition */ successor_algorithm == JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(last);
    last = partition_operator;
  }
  export_operator->SetLeftInput(last);

  auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(spec.pipeline_id), spec.pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline = GeneratePipeline(spec.pipeline_id, import_id, export_operator, kIntermediateResultsExportFormat,
                                         spec.input_objects, output_objects);
  std::vector<ColumnId> columns(output_width);
  std::iota(columns.begin(), columns.end(), 0);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = columns};
}

// Join pipeline over two intermediate results: imports -> hash join on one key -> [post-join filter] -> projection
// -> [partial aggregation] -> [partition for a partitioned-join successor] -> export. The join algorithm of the
// pipeline (partitioned / broadcast) is taken from the query configuration like for the hand-written plans.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateJoin(const JoinSpec& spec) const {
  const std::string left_import_id = "left_import";
  const std::string right_import_id = "right_import";
  const auto import_left = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, spec.left_columns);
  import_left->SetIdentity(left_import_id);
  const auto import_right = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, spec.right_columns);
  import_right->SetIdentity(right_import_id);

  const auto algorithm = GetJoinAlgorithmForPipeline(spec.pipeline_id);
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = spec.left_key,
      .column_id_right = spec.right_key,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(
      spec.join_mode, predicate, empty_secondary_predicates,
      algorithm == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin : OperatorType::kHashJoin);
  join_operator->SetLeftInput(import_left);
  if (spec.right_aggregates.empty()) {
    join_operator->SetRightInput(import_right);
  } else {
    // The right input is aggregated before the join; both inputs may even be the same objects (a per-key count
    // joined back to the rows of the key).
    const auto right_aggregate = std::make_shared<AggregateOperatorProxy>(spec.right_group_by, spec.right_aggregates);
    right_aggregate->SetLeftInput(import_right);
    std::shared_ptr<AbstractOperatorProxy> right_input = right_aggregate;
    if (algorithm == JoinAlgorithm::kSortMergeJoin) {
      // Hash aggregation can interleave keys from separately sorted input chunks. Restore the join-key order.
      const auto right_sort =
          std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{SortColumnDefinition(spec.right_key)});
      right_sort->SetLeftInput(right_input);
      right_input = right_sort;
    }
    join_operator->SetRightInput(right_input);
  }
  std::shared_ptr<AbstractOperatorProxy> last = join_operator;
  if (spec.post_join_filter) {
    const auto filter_operator = std::make_shared<FilterOperatorProxy>(spec.post_join_filter);
    filter_operator->SetLeftInput(last);
    last = filter_operator;
  }
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(spec.projection);
  projection_operator->SetLeftInput(last);
  last = projection_operator;
  size_t output_width = spec.projection.size();
  if (!spec.aggregates.empty()) {
    const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(spec.group_by, spec.aggregates);
    aggregate_operator->SetLeftInput(last);
    last = aggregate_operator;
    output_width = spec.group_by.size() + spec.aggregates.size();
  }
  const bool has_successor = !spec.successor_pipeline_id.empty();
  const auto successor_algorithm =
      has_successor ? GetJoinAlgorithmForPipeline(spec.successor_pipeline_id) : JoinAlgorithm::kPartitionedHashJoin;
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
                                            has_successor && successor_algorithm == JoinAlgorithm::kBroadcastHashJoin);
  if (has_successor && spec.partition_column.has_value() && successor_algorithm != JoinAlgorithm::kBroadcastHashJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{*spec.partition_column},
                                                   GetWorkerCount(spec.successor_pipeline_id)),
        /* sort_within_partition */ successor_algorithm == JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(last);
    last = partition_operator;
  }
  export_operator->SetLeftInput(last);

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(spec.pipeline_id), spec.pipeline_id, kIntermediateResultsExportFormat);
  auto pipeline = std::make_shared<PqpPipeline>(spec.pipeline_id, export_operator);
  const std::string left_input_id = spec.pipeline_id + "-" + left_import_id;
  const std::string right_input_id = spec.pipeline_id + "-" + right_import_id;
  // Broadcast join: the left input is split by file, the right input is read whole by every worker.
  pqp_utils::PipelineInput const left_input(left_input_id,
                                            algorithm == JoinAlgorithm::kBroadcastHashJoin
                                                ? pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead
                                                : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                                            spec.left_objects);
  pqp_utils::PipelineInput const right_input(right_input_id,
                                             algorithm == JoinAlgorithm::kBroadcastHashJoin
                                                 ? pqp_utils::PipelineInput::InputShareType::kBroadcastedRead
                                                 : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                                             spec.right_objects);
  const auto fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({left_input, right_input}, GetWorkerCount(spec.pipeline_id));
  for (size_t i = 0; i < GetWorkerCount(spec.pipeline_id); ++i) {
    pipeline->AddFragmentDefinition(
        PipelineFragmentDefinition(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet));
  }
  std::vector<ColumnId> columns(output_width);
  std::iota(columns.begin(), columns.end(), 0);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = columns};
}

// Aggregation over a partitioned intermediate result (one partition per worker).
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateAggregate(const AggregateSpec& spec) const {
  const std::string import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, spec.column_ids);
  import_operator->SetIdentity(import_id);
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(spec.group_by, spec.aggregates);
  aggregate_operator->SetLeftInput(import_operator);
  std::shared_ptr<AbstractOperatorProxy> last = aggregate_operator;
  size_t output_width = spec.group_by.size() + spec.aggregates.size();
  if (!spec.projection.empty()) {
    const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(spec.projection);
    projection_operator->SetLeftInput(last);
    last = projection_operator;
    output_width = spec.projection.size();
  }
  const bool has_successor = !spec.successor_pipeline_id.empty();
  const auto successor_algorithm =
      has_successor ? GetJoinAlgorithmForPipeline(spec.successor_pipeline_id) : JoinAlgorithm::kPartitionedHashJoin;
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
                                            has_successor && successor_algorithm == JoinAlgorithm::kBroadcastHashJoin);
  if (has_successor && spec.partition_column.has_value() && successor_algorithm != JoinAlgorithm::kBroadcastHashJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{*spec.partition_column},
                                                   GetWorkerCount(spec.successor_pipeline_id)),
        /* sort_within_partition */ successor_algorithm == JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(last);
    last = partition_operator;
  }
  export_operator->SetLeftInput(last);
  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(spec.pipeline_id), spec.pipeline_id, kIntermediateResultsExportFormat);
  auto pipeline = std::make_shared<PqpPipeline>(spec.pipeline_id, export_operator);
  pqp_utils::PipelineInput const input(spec.pipeline_id + "-" + import_id,
                                       pqp_utils::PipelineInput::InputShareType::kPartitionedRead, spec.input_objects);
  const auto fragment_to_inputs = pqp_utils::BuildPipelineFragmentsInputsMap({input}, GetWorkerCount(spec.pipeline_id));
  for (size_t i = 0; i < GetWorkerCount(spec.pipeline_id); ++i) {
    pipeline->AddFragmentDefinition(
        PipelineFragmentDefinition(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet));
  }
  std::vector<ColumnId> columns(output_width);
  std::iota(columns.begin(), columns.end(), 0);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = columns};
}

std::shared_ptr<PqpPipeline> TpchPqpGenerator::GenerateSingleWorkerPipeline(
    const std::string& pipeline_id, const std::shared_ptr<AbstractOperatorProxy>& pqp, const FileFormat& export_format,
    const std::vector<std::pair<std::string, std::vector<ObjectReference>>>& imports,
    std::vector<ObjectReference>& output_objects) {
  Assert(output_objects.size() == 1, "A single-worker pipeline has exactly one output object.");
  std::unordered_map<std::string, std::vector<ObjectReference>> worker_input_mappings;
  for (const auto& [import_id, objects] : imports) {
    std::string input_id = pipeline_id;
    input_id += '-';
    input_id += import_id;
    worker_input_mappings[input_id] = objects;
  }
  auto pipeline = std::make_shared<PqpPipeline>(pipeline_id, pqp);
  pipeline->AddFragmentDefinition(PipelineFragmentDefinition(worker_input_mappings, output_objects[0], export_format));
  return pipeline;
}

// Final single-worker pipeline writing the query result as CSV.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateFinal(const FinalSpec& spec) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, spec.column_ids);
  import_operator->SetIdentity(import_id);
  std::shared_ptr<AbstractOperatorProxy> last = import_operator;
  size_t output_width = spec.column_ids.size();
  if (!spec.aggregates.empty()) {
    const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(spec.group_by, spec.aggregates);
    aggregate_operator->SetLeftInput(last);
    last = aggregate_operator;
    output_width = spec.group_by.size() + spec.aggregates.size();
  }
  if (!spec.projection.empty()) {
    const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(spec.projection);
    projection_operator->SetLeftInput(last);
    last = projection_operator;
    output_width = spec.projection.size();
  }
  if (!spec.sort.empty()) {
    const auto sort_operator = std::make_shared<SortOperatorProxy>(spec.sort);
    sort_operator->SetLeftInput(last);
    last = sort_operator;
  }
  if (spec.limit > 0) {
    const auto limit_operator = std::make_shared<LimitOperatorProxy>(Value_(static_cast<int32_t>(spec.limit)));
    limit_operator->SetLeftInput(last);
    last = limit_operator;
  }
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kFinalResultsExportFormat, false);
  export_operator->SetLeftInput(last);
  auto output_objects = GenerateOutputObjectIds(1, spec.pipeline_id, kFinalResultsExportFormat);
  const auto pipeline = GeneratePipeline(spec.pipeline_id, import_id, export_operator, kFinalResultsExportFormat,
                                         spec.input_objects, output_objects);
  std::vector<ColumnId> columns(output_width);
  std::iota(columns.begin(), columns.end(), 0);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = columns};
}

}  // namespace skyrise
