#include <numeric>
#include <set>

#include "compiler/physical_query_plan/operator_proxy/aggregate_operator_proxy.hpp"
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
#include "constants.hpp"
#include "expression/between_expression.hpp"
#include "expression/binary_predicate_expression.hpp"
#include "expression/expression_functional.hpp"
#include "expression/logical_expression.hpp"

/**
 * TPC-H Q20: Canadian suppliers holding more than half of the 1994 shipped quantity of a forest part in stock.
 * Pipelines 1-3 compute the shipped quantity per (part, supplier) for the forest parts (partial sums in the lineitem
 * scan, combined in the join with the parts), pipelines 4-5 join partsupp on the composite key, finish combining the
 * quantities if the part join was broadcast, and keep suppliers with excess stock (distinct per partition).
 * Pipeline 6 joins nation(CANADA) with supplier on one worker, pipeline 7 makes the supplier keys distinct, pipeline 8
 * joins the Canadian suppliers, pipeline 9 sorts the result.
 */
namespace skyrise {

// nation(CANADA) x supplier -> 0 s_suppkey, 1 s_name, 2 s_address, partitioned by suppkey for pipeline 8.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ20Pipeline6(
    const std::vector<ObjectReference>& nation_input_objects,
    const std::vector<ObjectReference>& supplier_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-6";
  const std::string successor_pipeline_id = "pipeline-8";
  const std::string supplier_import_id = "left_import";
  const std::string nation_import_id = "right_import";

  // supplier: 0 s_suppkey, 1 s_name, 2 s_address, 3 s_nationkey.
  const auto supplier_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2, 3});
  supplier_import->SetIdentity(supplier_import_id);
  // nation: 0 n_nationkey, 1 n_name.
  const auto nation_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  nation_import->SetIdentity(nation_import_id);
  const auto nation_filter = std::make_shared<FilterOperatorProxy>(
      Equals_(PqpColumn_(1, DataType::kString, false, "n_name"), Value_("CANADA")));
  nation_filter->SetLeftInput(nation_import);
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 3,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, std::vector<std::shared_ptr<JoinOperatorPredicate>>{}, OperatorType::kHashJoin);
  join->SetLeftInput(supplier_import);
  join->SetRightInput(nation_filter);
  const auto projection = std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
      PqpColumn_(0, DataType::kInt, false, "s_suppkey"),
      PqpColumn_(1, DataType::kString, false, "s_name"),
      PqpColumn_(2, DataType::kString, false, "s_address"),
  });
  projection->SetLeftInput(join);
  const auto successor_algorithm = GetJoinAlgorithmForPipeline(successor_pipeline_id);
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
                                            successor_algorithm == JoinAlgorithm::kBroadcastHashJoin);
  std::shared_ptr<AbstractOperatorProxy> last = projection;
  if (successor_algorithm != JoinAlgorithm::kBroadcastHashJoin) {
    const auto partition = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        successor_algorithm == JoinAlgorithm::kSortMergeJoin);
    partition->SetLeftInput(last);
    last = partition;
  }
  export_operator->SetLeftInput(last);
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline = GenerateSingleWorkerPipeline(
      pipeline_id, export_operator, kIntermediateResultsExportFormat,
      {{supplier_import_id, supplier_input_objects}, {nation_import_id, nation_input_objects}}, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = {0, 1, 2}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ20() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // part: 0 p_partkey, 1 p_name -> forest parts: 0 p_partkey
  ScanSpec part_spec;
  part_spec.pipeline_id = "pipeline-1";
  part_spec.successor_pipeline_id = "pipeline-3";
  part_spec.input_objects = ListTableObjects("part", FileFormat::kParquet);
  part_spec.column_ids = {0, 1};
  part_spec.filter = Like_(PqpColumn_(1, DataType::kString, false, "p_name"), Value_("forest%"));
  part_spec.projection = {PqpColumn_(0, DataType::kInt, false, "p_partkey")};
  part_spec.partition_column = 0;
  const auto parts = GenerateScan(part_spec);
  // lineitem: 1 l_partkey, 2 l_suppkey, 4 l_quantity, 10 l_shipdate -> 1994 shipments, partial quantity sums per
  // (part, supplier): 0 l_partkey, 1 l_suppkey, 2 quantity
  ScanSpec lineitem_spec;
  lineitem_spec.pipeline_id = "pipeline-2";
  lineitem_spec.successor_pipeline_id = "pipeline-3";
  lineitem_spec.input_objects = ListTableObjects("lineitem", FileFormat::kParquet);
  lineitem_spec.column_ids = {1, 2, 4, 10};
  lineitem_spec.filter = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                             PqpColumn_(3, DataType::kString, false, "l_shipdate"),
                                                             Value_("1994-01-01"), Value_("1995-01-01"));
  lineitem_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "l_partkey"),
      PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(2, DataType::kFloat, false, "l_quantity"),
  };
  lineitem_spec.group_by = {0, 1};
  lineitem_spec.aggregates = {Sum_(PqpColumn_(2, DataType::kFloat, false, "l_quantity"))};
  lineitem_spec.partition_column = 0;
  const auto lineitem = GenerateScan(lineitem_spec);
  // x forest parts on partkey, combining the partial sums: 0 l_partkey, 1 l_suppkey, 2 quantity
  JoinSpec part_join_spec;
  part_join_spec.pipeline_id = "pipeline-3";
  part_join_spec.successor_pipeline_id = "pipeline-5";
  part_join_spec.left_objects = lineitem.output_objects;
  part_join_spec.right_objects = parts.output_objects;
  part_join_spec.left_columns = lineitem.columns_to_read_in_successor;
  part_join_spec.right_columns = parts.columns_to_read_in_successor;
  part_join_spec.left_key = 0;
  part_join_spec.right_key = 0;
  part_join_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "l_partkey"),
      PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(2, DataType::kDouble, false, "quantity"),
  };
  part_join_spec.group_by = {0, 1};
  part_join_spec.aggregates = {Sum_(PqpColumn_(2, DataType::kDouble, false, "quantity"))};
  part_join_spec.partition_column = 0;
  const auto part_join = GenerateJoin(part_join_spec);
  // partsupp: 0 ps_partkey, 1 ps_suppkey, 2 ps_availqty
  ScanSpec partsupp_spec;
  partsupp_spec.pipeline_id = "pipeline-4";
  partsupp_spec.successor_pipeline_id = "pipeline-5";
  partsupp_spec.input_objects = ListTableObjects("partsupp", FileFormat::kParquet);
  partsupp_spec.column_ids = {0, 1, 2};
  partsupp_spec.partition_column = 0;
  const auto partsupp = GenerateScan(partsupp_spec);
  // partsupp x quantities on partkey (suppkey equality as a filter), availqty > 0.5 x quantity:
  // 0 ps_partkey, 1 ps_suppkey, 2 ps_availqty, 3 l_partkey, 4 l_suppkey, 5 quantity -> distinct suppliers per partition
  JoinSpec stock_spec;
  stock_spec.pipeline_id = "pipeline-5";
  stock_spec.successor_pipeline_id = "pipeline-7";
  stock_spec.left_objects = partsupp.output_objects;
  stock_spec.right_objects = part_join.output_objects;
  stock_spec.left_columns = partsupp.columns_to_read_in_successor;
  stock_spec.right_columns = part_join.columns_to_read_in_successor;
  stock_spec.left_key = 0;
  stock_spec.right_key = 0;
  if (GetJoinAlgorithmForPipeline(part_join_spec.pipeline_id) == JoinAlgorithm::kBroadcastHashJoin) {
    // The part join splits lineitem by file, so a (part, supplier) quantity can still span workers. The right input
    // here contains every partial for each part, either partitioned by partkey or broadcast in full. Combine them
    // before comparing the shipped quantity with stock.
    stock_spec.right_group_by = {0, 1};
    stock_spec.right_aggregates = {Sum_(PqpColumn_(2, DataType::kDouble, false, "quantity"))};
  }
  stock_spec.post_join_filter = std::make_shared<LogicalExpression>(
      LogicalOperator::kAnd,
      Equals_(PqpColumn_(1, DataType::kInt, false, "ps_suppkey"), PqpColumn_(4, DataType::kInt, false, "l_suppkey")),
      GreaterThan_(Cast_(PqpColumn_(2, DataType::kInt, false, "ps_availqty"), DataType::kDouble),
                   Mul_(Value_(0.5), PqpColumn_(5, DataType::kDouble, false, "quantity"))));
  stock_spec.projection = {PqpColumn_(1, DataType::kInt, false, "ps_suppkey")};
  stock_spec.group_by = {0};
  stock_spec.aggregates = {Count_(PqpColumn_(0, DataType::kInt, false, "ps_suppkey"))};
  stock_spec.partition_column = 0;
  const auto stock = GenerateJoin(stock_spec);
  const auto suppliers = GenerateQ20Pipeline6(ListTableObjects("nation", FileFormat::kParquet),
                                              ListTableObjects("supplier", FileFormat::kParquet));
  // Distinct supplier keys across partitions: 0 ps_suppkey, 1 count
  AggregateSpec distinct_spec;
  distinct_spec.pipeline_id = "pipeline-7";
  distinct_spec.successor_pipeline_id = "pipeline-8";
  distinct_spec.input_objects = stock.output_objects;
  distinct_spec.column_ids = stock.columns_to_read_in_successor;
  distinct_spec.group_by = {0};
  distinct_spec.aggregates = {Sum_(PqpColumn_(1, DataType::kLong, false, "count"))};
  distinct_spec.partition_column = 0;
  const auto distinct = GenerateAggregate(distinct_spec);
  // x Canadian suppliers on suppkey: 0 ps_suppkey, 1 count, 2 s_suppkey, 3 s_name, 4 s_address -> s_name, s_address
  JoinSpec supplier_join_spec;
  supplier_join_spec.pipeline_id = "pipeline-8";
  supplier_join_spec.successor_pipeline_id = "pipeline-9";
  supplier_join_spec.left_objects = distinct.output_objects;
  supplier_join_spec.right_objects = suppliers.output_objects;
  supplier_join_spec.left_columns = distinct.columns_to_read_in_successor;
  supplier_join_spec.right_columns = suppliers.columns_to_read_in_successor;
  supplier_join_spec.left_key = 0;
  supplier_join_spec.right_key = 0;
  supplier_join_spec.projection = {
      PqpColumn_(3, DataType::kString, false, "s_name"),
      PqpColumn_(4, DataType::kString, false, "s_address"),
  };
  const auto supplier_join = GenerateJoin(supplier_join_spec);
  FinalSpec final_spec;
  final_spec.pipeline_id = "pipeline-9";
  final_spec.input_objects = supplier_join.output_objects;
  final_spec.column_ids = supplier_join.columns_to_read_in_successor;
  final_spec.sort = {SortColumnDefinition(0)};
  const auto final_pipeline = GenerateFinal(final_spec);
  SetAsPredecessorOf(lineitem.pqp_pipeline, part_join.pqp_pipeline);
  SetAsPredecessorOf(parts.pqp_pipeline, part_join.pqp_pipeline);
  SetAsPredecessorOf(partsupp.pqp_pipeline, stock.pqp_pipeline);
  SetAsPredecessorOf(part_join.pqp_pipeline, stock.pqp_pipeline);
  SetAsPredecessorOf(stock.pqp_pipeline, distinct.pqp_pipeline);
  SetAsPredecessorOf(distinct.pqp_pipeline, supplier_join.pqp_pipeline);
  SetAsPredecessorOf(suppliers.pqp_pipeline, supplier_join.pqp_pipeline);
  SetAsPredecessorOf(supplier_join.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      parts.pqp_pipeline,
      lineitem.pqp_pipeline,
      part_join.pqp_pipeline,
      partsupp.pqp_pipeline,
      stock.pqp_pipeline,
      suppliers.pqp_pipeline,
      distinct.pqp_pipeline,
      supplier_join.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

}  // namespace skyrise
