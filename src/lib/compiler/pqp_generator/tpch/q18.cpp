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
 * TPC-H Q18 (large volume customer):
 *   SELECT c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice, SUM(l_quantity)
 *   FROM customer, orders, lineitem
 *   WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING SUM(l_quantity) > 300)
 *     AND c_custkey = o_custkey AND o_orderkey = l_orderkey
 *   GROUP BY c_name, c_custkey, o_orderkey, o_orderdate, o_totalprice
 *   ORDER BY o_totalprice DESC, o_orderdate LIMIT 100
 *
 * The outer SUM(l_quantity) per order is the same sum as in the HAVING, so the subquery's result (orderkey, sum) is
 * the join input and the outer aggregation disappears. Pipelines 1-2 sum quantities per order (partial, then exact
 * after a shuffle on orderkey) and keep orders above 300 -- a few hundred rows. Pipeline 4 joins them with orders on
 * orderkey and keeps a local top 100 by (o_totalprice DESC, o_orderdate); pipeline 5 merges into the global top 100.
 * As in Q10, the customer name is fetched late: pipeline 6 joins customer (split by file) with the broadcast 100
 * rows, and pipeline 7 sorts. The ranking does not depend on customer columns, so this is exact.
 */
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ18Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-2";

  const std::string left_import_id = "left_import";
  // lineitem columns: 0 l_orderkey, 4 l_quantity.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 4});
  import_operator->SetIdentity(left_import_id);

  // Partial sum of quantities per order (an order's lineitems may be spread over files). SUM over float widens to
  // double.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(1, DataType::kFloat, false, "l_quantity")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0}, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  // Output: 0 l_orderkey, 1 sum_qty (partial). Partitioned by orderkey for the exact sum in pipeline 2.
  const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
      /* sort_within_partition */ false);
  partition_operator->SetLeftInput(aggregate_operator);

  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(partition_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline1 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline1, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ18Pipeline2(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-4";

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: 0 l_orderkey, 1 sum_qty (partial), partitioned by orderkey: the sum is exact here.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(1, DataType::kDouble, false, "sum_qty")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0}, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  // HAVING SUM(l_quantity) > 300.
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(
      GreaterThan_(PqpColumn_(1, DataType::kDouble, false, "sum_qty"), Value_(300.0)));
  filter_operator->SetLeftInput(aggregate_operator);

  // Output: 0 l_orderkey, 1 sum_qty. Left side of the orders join in pipeline 4.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(filter_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(filter_operator);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  const auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline2 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string input_id;
  input_id.append(pipeline_id).append("-").append(left_import_id);
  pqp_utils::PipelineInput const input(input_id, pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                                       input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({input}, worker_count);

  for (size_t i = 0; i < worker_count; ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline2->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ18Pipeline3(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-3";
  const std::string successor_pipeline_id = "pipeline-4";

  const std::string left_import_id = "left_import";
  // orders columns: 0 o_orderkey, 1 o_custkey, 3 o_totalprice, 4 o_orderdate.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 3, 4});
  import_operator->SetIdentity(left_import_id);

  // Output: 0 o_orderkey, 1 o_custkey, 2 o_totalprice, 3 o_orderdate. Right side of the join in pipeline 4.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(import_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(import_operator);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline3 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline3, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ18Pipeline4(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-4";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (large orders): 0 l_orderkey, 1 sum_qty. Right (orders): 0 o_orderkey, 1 o_custkey, 2 o_totalprice,
  // 3 o_orderdate. Join on orderkey.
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

  // Join output: 0 l_orderkey, 1 sum_qty, 2 o_orderkey, 3 o_custkey, 4 o_totalprice, 5 o_orderdate. Keep the
  // columns of the result that do not come from customer.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(3, DataType::kInt, false, "o_custkey"),      PqpColumn_(2, DataType::kInt, false, "o_orderkey"),
      PqpColumn_(5, DataType::kString, false, "o_orderdate"), PqpColumn_(4, DataType::kFloat, false, "o_totalprice"),
      PqpColumn_(1, DataType::kDouble, false, "sum_qty"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Local top 100 by (o_totalprice DESC, o_orderdate); pipeline 5 merges the workers' top 100s.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{
      SortColumnDefinition(3, SortMode::kDescending),
      SortColumnDefinition(2),
  });
  sort_operator->SetLeftInput(projection_operator);

  const auto limit_operator = std::make_shared<LimitOperatorProxy>(Value_(int32_t{100}));
  limit_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(limit_operator);

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline4 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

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
    pipeline4->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline4, .columns_to_read_in_successor = {0, 1, 2, 3, 4}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ18Pipeline5(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: the workers' local top 100s (0 o_custkey, 1 o_orderkey, 2 o_orderdate, 3 o_totalprice, 4 sum_qty).
  // Orders are disjoint across workers: merge, sort, limit.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{
      SortColumnDefinition(3, SortMode::kDescending),
      SortColumnDefinition(2),
  });
  sort_operator->SetLeftInput(import_operator);

  const auto limit_operator = std::make_shared<LimitOperatorProxy>(Value_(int32_t{100}));
  limit_operator->SetLeftInput(sort_operator);

  // The 100-row result is read by every worker of pipeline 6.
  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, true);
  export_operator->SetLeftInput(limit_operator);

  const std::string pipeline_id = "pipeline-5";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline5 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline5, .columns_to_read_in_successor = {0, 1, 2, 3, 4}};
}

// customer ⋈ top 100: customer is split by file, the 100-row result is broadcast.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ18Pipeline6(
    const std::vector<ObjectReference>& customer_input_objects,
    const std::vector<ObjectReference>& top_orders_input_objects,
    const std::vector<ColumnId>& top_orders_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-6";

  const auto pipeline_6_join_algorithm = GetJoinAlgorithmForPipeline(pipeline_id);
  Assert(pipeline_6_join_algorithm == JoinAlgorithm::kPartitionedHashJoin,
         "Q18 pipeline-6 hardcodes kHashJoin with the top 100 broadcast; only the default kPartitionedHashJoin is "
         "supported. Got: " +
             std::string(magic_enum::enum_name(pipeline_6_join_algorithm)));

  const std::string customer_import_id = "left_import";
  // customer columns: 0 c_custkey, 1 c_name.
  const auto customer_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  customer_import_operator->SetIdentity(customer_import_id);

  const std::string top_orders_import_id = "right_import";
  // Top orders: 0 o_custkey, 1 o_orderkey, 2 o_orderdate, 3 o_totalprice, 4 sum_qty.
  const auto top_orders_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, top_orders_column_indices);
  top_orders_import_operator->SetIdentity(top_orders_import_id);

  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, predicate,
                                                                 empty_secondary_predicates, OperatorType::kHashJoin);
  join_operator->SetLeftInput(customer_import_operator);
  join_operator->SetRightInput(top_orders_import_operator);

  // Join output: 0 c_custkey, 1 c_name, 2 o_custkey, 3 o_orderkey, 4 o_orderdate, 5 o_totalprice, 6 sum_qty. Project
  // into the specification's output order.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(1, DataType::kString, false, "c_name"),      PqpColumn_(0, DataType::kInt, false, "c_custkey"),
      PqpColumn_(3, DataType::kInt, false, "o_orderkey"),     PqpColumn_(4, DataType::kString, false, "o_orderdate"),
      PqpColumn_(5, DataType::kFloat, false, "o_totalprice"), PqpColumn_(6, DataType::kDouble, false, "sum_qty"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(projection_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  const auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline6 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string customer_input_id;
  customer_input_id.append(pipeline_id).append("-").append(customer_import_id);
  std::string top_orders_input_id;
  top_orders_input_id.append(pipeline_id).append("-").append(top_orders_import_id);

  pqp_utils::PipelineInput const customer_input(
      customer_input_id, pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead, customer_input_objects);
  pqp_utils::PipelineInput const top_orders_input(
      top_orders_input_id, pqp_utils::PipelineInput::InputShareType::kBroadcastedRead, top_orders_input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({customer_input, top_orders_input}, worker_count);

  for (size_t i = 0; i < worker_count; ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline6->AddFragmentDefinition(fragment);
  }
  return {
      .output_objects = output_objects,
      .pqp_pipeline = pipeline6,
      .columns_to_read_in_successor = {0, 1, 2, 3, 4, 5},
  };
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ18Pipeline7(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: the 100 result rows, spread over the workers of pipeline 6: 0 c_name, 1 c_custkey, 2 o_orderkey,
  // 3 o_orderdate, 4 o_totalprice, 5 sum_qty. ORDER BY o_totalprice DESC, o_orderdate.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{
      SortColumnDefinition(4, SortMode::kDescending),
      SortColumnDefinition(3),
  });
  sort_operator->SetLeftInput(import_operator);

  const auto alias_operator = std::make_shared<AliasOperatorProxy>(
      std::vector<ColumnId>{0, 1, 2, 3, 4, 5},
      std::vector<std::string>{"c_name", "c_custkey", "o_orderkey", "o_orderdate", "o_totalprice", "sum_qty"});
  alias_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-7";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  const auto pipeline7 =
      GeneratePipeline(pipeline_id, left_import_id, export_operator, FileFormat::kCsv, input_objects, output_objects);
  return {
      .output_objects = output_objects,
      .pqp_pipeline = pipeline7,
      .columns_to_read_in_successor = {0, 1, 2, 3, 4, 5},
  };
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ18() const {
  const auto pipeline1_data = GenerateQ18Pipeline1(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline2_data =
      GenerateQ18Pipeline2(pipeline1_data.output_objects, pipeline1_data.columns_to_read_in_successor);
  const auto pipeline3_data = GenerateQ18Pipeline3(ListTableObjects("orders", FileFormat::kParquet));
  const auto pipeline4_data =
      GenerateQ18Pipeline4(pipeline2_data.output_objects, pipeline3_data.output_objects,
                           pipeline2_data.columns_to_read_in_successor, pipeline3_data.columns_to_read_in_successor);
  const auto pipeline5_data =
      GenerateQ18Pipeline5(pipeline4_data.output_objects, pipeline4_data.columns_to_read_in_successor);
  const auto pipeline6_data =
      GenerateQ18Pipeline6(ListTableObjects("customer", FileFormat::kParquet), pipeline5_data.output_objects,
                           pipeline5_data.columns_to_read_in_successor);
  const auto pipeline7_data =
      GenerateQ18Pipeline7(pipeline6_data.output_objects, pipeline6_data.columns_to_read_in_successor);

  SetAsPredecessorOf(pipeline1_data.pqp_pipeline, pipeline2_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline2_data.pqp_pipeline, pipeline4_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline3_data.pqp_pipeline, pipeline4_data.pqp_pipeline);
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
