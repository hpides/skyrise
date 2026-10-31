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
 * TPC-H Q4 (order priority checking):
 *   SELECT o_orderpriority, COUNT(*) AS order_count
 *   FROM orders
 *   WHERE o_orderdate >= DATE '1993-07-01' AND o_orderdate < DATE '1993-07-01' + 3 MONTH
 *     AND EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)
 *   GROUP BY o_orderpriority ORDER BY o_orderpriority
 *
 * The EXISTS is a semi join: pipeline 3 emits each qualifying order at most once if it has at least one late
 * lineitem, then counts per priority. Pipeline 1 filters orders by the date window and pipeline 2 filters lineitem by
 * l_commitdate < l_receiptdate, both before the shuffle; pipeline 4 combines the per-worker partial counts. This is the
 * first plan to use JoinMode::kSemi.
 */
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ4Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string o_orderdate_start = "1993-07-01";  // inclusive
  const std::string o_orderdate_end = "1993-10-01";    // exclusive

  const std::string left_import_id = "left_import";
  // orders columns: 0 o_orderkey, 4 o_orderdate, 5 o_orderpriority.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 4, 5});
  import_operator->SetIdentity(left_import_id);

  const auto predicate = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                             PqpColumn_(1, DataType::kString, false, "o_orderdate"),
                                                             Value_(o_orderdate_start), Value_(o_orderdate_end));
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(predicate);
  filter_operator->SetLeftInput(import_operator);

  // Drop o_orderdate; the semi join emits the order key and priority.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
      PqpColumn_(2, DataType::kString, false, "o_orderpriority"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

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
  const auto pipeline1 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline1, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ4Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // lineitem columns: 0 l_orderkey, 11 l_commitdate, 12 l_receiptdate.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 11, 12});
  import_operator->SetIdentity(left_import_id);

  // Late lineitems only: l_commitdate < l_receiptdate.
  const auto predicate = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kLessThan, PqpColumn_(1, DataType::kString, false, "l_commitdate"),
      PqpColumn_(2, DataType::kString, false, "l_receiptdate"));
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(predicate);
  filter_operator->SetLeftInput(import_operator);

  // Only the key is needed to test existence.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

  // Unlike the Q12/Q14 pattern, this side always runs as a pipeline (rather than reading the raw table under a
  // broadcast join) because the lateness filter must be applied before the keys are shipped.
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
  const auto pipeline2 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ4Pipeline3(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-3";

  // Only the hash join implements semi joins (SortedMergeJoinOperator rejects them), so fail at plan generation
  // rather than inside a worker if a sort-merge join was configured for this pipeline.
  Assert(GetJoinAlgorithmForPipeline(pipeline_id) != JoinAlgorithm::kSortMergeJoin,
         "Query 4 uses a semi join, which only the hash join implements; configure pipeline-3 with "
         "PartitionedHashJoin or BroadcastHashJoin.");

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (filtered orders): 0 o_orderkey, 1 o_orderpriority. Right (late lineitem keys): 0 l_orderkey.
  // A semi join emits each left row at most once if it has any match and produces only the left columns.
  //
  // Partitioned join: both sides are hash-partitioned on the order key, every order ends up in exactly one worker,
  // and each worker emits partial counts per priority that pipeline 4 sums up.
  //
  // Broadcast join: the right side (late lineitem keys, ~63% of lineitem) is far too large to broadcast at scale
  // factor 100, so the small left side (orders of one quarter) is broadcast instead and the lineitem keys are split
  // by file. An order with late lineitems in several files is then emitted by several workers, so the workers export
  // the matched (o_orderkey, o_orderpriority) pairs and pipeline 4 counts distinct order keys per priority.
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(JoinMode::kSemi, predicate, empty_secondary_predicates,
                                                                 OperatorType::kHashJoin);
  join_operator->SetLeftInput(import_operator_left);
  join_operator->SetRightInput(import_operator_right);

  const bool is_broadcast_join = GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin;

  // Semi join output: 0 o_orderkey, 1 o_orderpriority.
  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  if (is_broadcast_join) {
    export_operator->SetLeftInput(join_operator);
  } else {
    // Per-worker partial counts per priority (COUNT yields long).
    const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
        Count_(PqpColumn_(0, DataType::kInt, false, "o_orderkey")),
    };
    const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{1}, aggregates);
    aggregate_operator->SetLeftInput(join_operator);
    export_operator->SetLeftInput(aggregate_operator);
  }

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline3 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string left_input_id;
  left_input_id.append(pipeline_id).append("-").append(left_import_id);
  std::string right_input_id;
  right_input_id.append(pipeline_id).append("-").append(right_import_id);

  // Broadcast join: every worker reads all orders and one share of the lineitem key files (see above).
  pqp_utils::PipelineInput const left_input =
      pqp_utils::PipelineInput(left_input_id,
                               is_broadcast_join ? pqp_utils::PipelineInput::InputShareType::kBroadcastedRead
                                                 : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               input_objects_left);
  pqp_utils::PipelineInput const right_input =
      pqp_utils::PipelineInput(right_input_id,
                               is_broadcast_join ? pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead
                                                 : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               input_objects_right);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({left_input, right_input}, GetWorkerCount(pipeline_id));

  for (size_t i = 0; i < GetWorkerCount(pipeline_id); ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline3->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline3, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ4Pipeline4(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  std::shared_ptr<AggregateOperatorProxy> aggregate_operator;
  if (GetJoinAlgorithmForPipeline("pipeline-3") == JoinAlgorithm::kBroadcastHashJoin) {
    // Input: 0 o_orderkey, 1 o_orderpriority of every matched order, possibly from several workers (see pipeline 3).
    const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
        CountDistinct_(PqpColumn_(0, DataType::kInt, false, "o_orderkey")),
    };
    aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{1}, aggregates);
  } else {
    // Input: 0 o_orderpriority, 1 order_count. Combine the per-worker partial counts.
    const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
        Sum_(PqpColumn_(1, DataType::kLong, false, "order_count")),
    };
    aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0}, aggregates);
  }
  aggregate_operator->SetLeftInput(import_operator);

  const auto sort_operator =
      std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{SortColumnDefinition(0)});
  sort_operator->SetLeftInput(aggregate_operator);

  const auto alias_operator = std::make_shared<AliasOperatorProxy>(
      std::vector<ColumnId>{0, 1}, std::vector<std::string>{"o_orderpriority", "order_count"});
  alias_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-4";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  const auto pipeline4 =
      GeneratePipeline(pipeline_id, left_import_id, export_operator, FileFormat::kCsv, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline4, .columns_to_read_in_successor = {0, 1}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ4() const {
  const auto pipeline1_data = GenerateQ4Pipeline1(ListTableObjects("orders", FileFormat::kParquet));
  const auto pipeline2_data = GenerateQ4Pipeline2(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline3_data =
      GenerateQ4Pipeline3(pipeline1_data.output_objects, pipeline2_data.output_objects,
                          pipeline1_data.columns_to_read_in_successor, pipeline2_data.columns_to_read_in_successor);
  const auto pipeline4_data =
      GenerateQ4Pipeline4(pipeline3_data.output_objects, pipeline3_data.columns_to_read_in_successor);

  SetAsPredecessorOf(pipeline1_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline2_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline3_data.pqp_pipeline, pipeline4_data.pqp_pipeline);

  return FilterNonEmptyPipelines({
      pipeline1_data.pqp_pipeline,
      pipeline2_data.pqp_pipeline,
      pipeline3_data.pqp_pipeline,
      pipeline4_data.pqp_pipeline,
  });
}

}  // namespace skyrise
