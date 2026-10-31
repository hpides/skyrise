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

/**
 * TPC-H Q16 (parts/supplier relationship):
 *   SELECT p_brand, p_type, p_size, COUNT(DISTINCT ps_suppkey) AS supplier_cnt
 *   FROM partsupp, part
 *   WHERE p_partkey = ps_partkey AND p_brand <> 'Brand#45' AND p_type NOT LIKE 'MEDIUM POLISHED%'
 *     AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
 *     AND ps_suppkey NOT IN (SELECT s_suppkey FROM supplier WHERE s_comment LIKE '%Customer%Complaints%')
 *   GROUP BY p_brand, p_type, p_size ORDER BY supplier_cnt DESC, p_brand, p_type, p_size
 *
 * Pipelines 1-3 join partsupp with the filtered part (the selective part filters run before the shuffle). Pipeline 4
 * builds the set of suppliers with complaints, and pipeline 5 removes their partsupp rows with an anti join -- the
 * NOT IN subquery; this is the first plan to use an anti join mode. COUNT(DISTINCT) cannot be combined from per-worker
 * partial counts, so pipeline 5 shuffles its output on the group-by columns (p_brand, p_type, p_size): every group then
 * lies entirely within one worker of pipeline 6, where the distinct count is exact. Pipeline 7 sorts the groups.
 * (ps_partkey, ps_suppkey) is unique, so duplicates of (p_brand, p_type, p_size, ps_suppkey) are rare and
 * deduplicating before the shuffle would not reduce it. Counting on a single worker instead took 60 of 80 s at SF100.
 */
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ16Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-3";

  // partsupp columns (standard TPC-H column order): 0 ps_partkey, 1 ps_suppkey.
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin) {
    // As the (left) probe side of a broadcast join, partsupp is read directly and split by file; no shuffle needed.
    return {.output_objects = input_objects, .pqp_pipeline = std::nullopt, .columns_to_read_in_successor = {0, 1}};
  }
  Assert(GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
             GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin,
         "Unhandled join algorithm for pipeline 3 of Query 16");
  const std::string left_import_id = "left_import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  import_operator->SetIdentity(left_import_id);

  auto const partition_operator = std::make_shared<PartitionOperatorProxy>(
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
      /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin);
  partition_operator->SetLeftInput(import_operator);

  std::shared_ptr<ExportOperatorProxy> const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(partition_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline1 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline1, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ16Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // part columns (standard TPC-H column order): 0 p_partkey, 3 p_brand, 4 p_type, 5 p_size.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 3, 4, 5});
  import_operator->SetIdentity(left_import_id);

  // p_brand <> 'Brand#45'
  const auto predicate1 = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kNotEquals, PqpColumn_(1, DataType::kString, false, "p_brand"), Value_("Brand#45"));
  const auto filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  filter_operator1->SetLeftInput(import_operator);

  // p_type NOT LIKE 'MEDIUM POLISHED%'
  const auto predicate2 = NotLike_(PqpColumn_(2, DataType::kString, false, "p_type"), Value_("MEDIUM POLISHED%"));
  const auto filter_operator2 = std::make_shared<FilterOperatorProxy>(predicate2);
  filter_operator2->SetLeftInput(filter_operator1);

  // p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
  const auto predicate3 = In_(PqpColumn_(3, DataType::kInt, false, "p_size"), List_(49, 14, 23, 45, 19, 3, 36, 9));
  const auto filter_operator3 = std::make_shared<FilterOperatorProxy>(predicate3);
  filter_operator3->SetLeftInput(filter_operator2);

  // This side always runs as a pipeline (the filters must apply before the rows are shipped or broadcast).
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(filter_operator3);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(filter_operator3);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline2 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ16Pipeline3(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-3";
  const std::string successor_pipeline_id = "pipeline-5";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (partsupp): 0 ps_partkey, 1 ps_suppkey. Right (filtered part): 0 p_partkey, 1 p_brand, 2 p_type, 3 p_size.
  // The filtered part is the smaller side; under a broadcast join it is the one broadcast, and for an inner join the
  // hash join builds on the smaller input regardless of which side it is.
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, empty_secondary_predicates,
      GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin
                                                                                : OperatorType::kHashJoin);
  join_operator->SetLeftInput(import_operator_left);
  join_operator->SetRightInput(import_operator_right);

  // Join output: 0 ps_partkey, 1 ps_suppkey, 2 p_partkey, 3 p_brand, 4 p_type, 5 p_size. Keep what the anti join
  // and the final grouping need.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(1, DataType::kInt, false, "ps_suppkey"),
      PqpColumn_(3, DataType::kString, false, "p_brand"),
      PqpColumn_(4, DataType::kString, false, "p_type"),
      PqpColumn_(5, DataType::kInt, false, "p_size"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 ps_suppkey, 1 p_brand, 2 p_type, 3 p_size. This is the left (probe) side of the anti join in pipeline
  // 5, so it is partitioned by ps_suppkey unless that join is a broadcast join.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(projection_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(projection_operator);
  }

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline3 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string left_input_id;
  left_input_id.append(pipeline_id).append("-").append(left_import_id);
  std::string right_input_id;
  right_input_id.append(pipeline_id).append("-").append(right_import_id);

  pqp_utils::PipelineInput const left_input =
      pqp_utils::PipelineInput(left_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               input_objects_left);
  pqp_utils::PipelineInput const right_input =
      pqp_utils::PipelineInput(right_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kBroadcastedRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               input_objects_right);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({left_input, right_input}, GetWorkerCount(pipeline_id));

  for (size_t i = 0; i < GetWorkerCount(pipeline_id); ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline3->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline3, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ16Pipeline4(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-4";
  const std::string successor_pipeline_id = "pipeline-5";

  const std::string left_import_id = "left_import";
  // supplier columns: 0 s_suppkey, 6 s_comment.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 6});
  import_operator->SetIdentity(left_import_id);

  // Suppliers with complaints: s_comment LIKE '%Customer%Complaints%'.
  const auto predicate = Like_(PqpColumn_(1, DataType::kString, false, "s_comment"), Value_("%Customer%Complaints%"));
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(predicate);
  filter_operator->SetLeftInput(import_operator);

  // Only the key is needed for the anti join.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "s_suppkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

  // The complaint set is tiny, which makes it the natural side to broadcast for the anti join.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(projection_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(projection_operator);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline4 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline4, .columns_to_read_in_successor = {0}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ16Pipeline5(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  const std::string pipeline_id = "pipeline-5";

  // Only the hash join implements anti joins (SortedMergeJoinOperator rejects them), so fail at plan generation
  // rather than inside a worker if a sort-merge join was configured for this pipeline.
  Assert(GetJoinAlgorithmForPipeline(pipeline_id) != JoinAlgorithm::kSortMergeJoin,
         "Query 16 uses an anti join, which only the hash join implements; configure pipeline-5 with "
         "PartitionedHashJoin or BroadcastHashJoin.");

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (joined rows): 0 ps_suppkey, 1 p_brand, 2 p_type, 3 p_size. Right (complaint suppliers): 0 s_suppkey.
  // The anti join keeps each left row that has NO match and produces only the left columns, i.e. the NOT IN. The
  // keys are non-nullable, so the two anti modes coincide; kAntiNullAsTrue is the one that matches NOT IN
  // semantics. Under a broadcast join the (right) complaint set is broadcast, keeping every left row in exactly one
  // worker.
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(JoinMode::kAntiNullAsTrue, predicate,
                                                                 empty_secondary_predicates, OperatorType::kHashJoin);
  join_operator->SetLeftInput(import_operator_left);
  join_operator->SetRightInput(import_operator_right);

  // Output: 0 ps_suppkey, 1 p_brand, 2 p_type, 3 p_size. Partitioned on the group-by columns so that pipeline 6 sees
  // every row of a group in one worker.
  const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{1, 2, 3}, GetWorkerCount("pipeline-6")),
      /* sort_within_partition */ false);
  partition_operator->SetLeftInput(join_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(partition_operator);

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline5 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string left_input_id;
  left_input_id.append(pipeline_id).append("-").append(left_import_id);
  std::string right_input_id;
  right_input_id.append(pipeline_id).append("-").append(right_import_id);

  pqp_utils::PipelineInput const left_input =
      pqp_utils::PipelineInput(left_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               input_objects_left);
  pqp_utils::PipelineInput const right_input =
      pqp_utils::PipelineInput(right_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kBroadcastedRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               input_objects_right);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({left_input, right_input}, GetWorkerCount(pipeline_id));

  for (size_t i = 0; i < GetWorkerCount(pipeline_id); ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline5->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline5, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ16Pipeline6(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-6";

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: 0 ps_suppkey, 1 p_brand, 2 p_type, 3 p_size, partitioned on (p_brand, p_type, p_size). Group by those and
  // count distinct suppliers -- exact, because a group never spans workers. COUNT(DISTINCT) yields long.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      CountDistinct_(PqpColumn_(0, DataType::kInt, false, "ps_suppkey")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{1, 2, 3}, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  // Output: 0 p_brand, 1 p_type, 2 p_size, 3 supplier_cnt.
  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(aggregate_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  const auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline6 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string input_id;
  input_id.append(pipeline_id).append("-").append(left_import_id);
  pqp_utils::PipelineInput const input(input_id, pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                                       input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({input}, worker_count);

  for (size_t i = 0; i < worker_count; ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline6->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline6, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ16Pipeline7(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: the groups of all workers, disjoint: 0 p_brand, 1 p_type, 2 p_size, 3 supplier_cnt. ORDER BY supplier_cnt
  // DESC, p_brand, p_type, p_size.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{
      SortColumnDefinition(3, SortMode::kDescending),
      SortColumnDefinition(0),
      SortColumnDefinition(1),
      SortColumnDefinition(2),
  });
  sort_operator->SetLeftInput(import_operator);

  const auto alias_operator = std::make_shared<AliasOperatorProxy>(
      std::vector<ColumnId>{0, 1, 2, 3}, std::vector<std::string>{"p_brand", "p_type", "p_size", "supplier_cnt"});
  alias_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-7";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  const auto pipeline7 =
      GeneratePipeline(pipeline_id, left_import_id, export_operator, FileFormat::kCsv, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline7, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ16() const {
  const auto pipeline1_data = GenerateQ16Pipeline1(ListTableObjects("partsupp", FileFormat::kParquet));
  const auto pipeline2_data = GenerateQ16Pipeline2(ListTableObjects("part", FileFormat::kParquet));
  const auto pipeline3_data =
      GenerateQ16Pipeline3(pipeline1_data.output_objects, pipeline2_data.output_objects,
                           pipeline1_data.columns_to_read_in_successor, pipeline2_data.columns_to_read_in_successor);
  const auto pipeline4_data = GenerateQ16Pipeline4(ListTableObjects("supplier", FileFormat::kParquet));
  const auto pipeline5_data =
      GenerateQ16Pipeline5(pipeline3_data.output_objects, pipeline4_data.output_objects,
                           pipeline3_data.columns_to_read_in_successor, pipeline4_data.columns_to_read_in_successor);
  const auto pipeline6_data =
      GenerateQ16Pipeline6(pipeline5_data.output_objects, pipeline5_data.columns_to_read_in_successor);
  const auto pipeline7_data =
      GenerateQ16Pipeline7(pipeline6_data.output_objects, pipeline6_data.columns_to_read_in_successor);

  SetAsPredecessorOf(pipeline1_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline2_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline3_data.pqp_pipeline, pipeline5_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline4_data.pqp_pipeline, pipeline5_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline5_data.pqp_pipeline, pipeline6_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline6_data.pqp_pipeline, pipeline7_data.pqp_pipeline);

  return FilterNonEmptyPipelines({
      pipeline1_data.pqp_pipeline,
      pipeline2_data.pqp_pipeline,
      pipeline3_data.pqp_pipeline,
      pipeline4_data.pqp_pipeline,
      pipeline5_data.pqp_pipeline,
      pipeline6_data.pqp_pipeline,
      pipeline7_data.pqp_pipeline,
  });
}

}  // namespace skyrise
