#include <numeric>
#include <set>

#include "compiler/physical_query_plan/operator_proxy/aggregate_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/export_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/filter_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/import_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/join_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/partition_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/projection_operator_proxy.hpp"
#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "compiler/pqp_generator/tpch_pqp_generator.hpp"
#include "constants.hpp"
#include "expression/expression_functional.hpp"

/**
 * TPC-H Q21: suppliers of SAUDI ARABIA that were the only supplier late on a multi-supplier order (status F), counted
 * by late line items. The EXISTS / NOT EXISTS self-joins over lineitem are rewritten as per-order supplier counts:
 * pipelines 1 and 3 count the distinct suppliers per order, pipelines 2, 4 and 5 count the late line items per
 * (order, supplier) and keep the rows of the orders with exactly one late supplier (a per-order count from the same
 * partition joined back). Pipeline 6 keeps those of the orders with more than one supplier, pipeline 8 joins the
 * F orders, pipeline 9 joins nation(SAUDI ARABIA) with supplier on one worker, pipeline 10 joins the suppliers and
 * sums per name, pipeline 11 sums again (the sums are partial under a broadcast join), sorts and limits.
 */
namespace skyrise {

// nation(SAUDI ARABIA) x supplier -> 0 s_suppkey, 1 s_name, partitioned by suppkey for pipeline 10.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ21Pipeline9(
    const std::vector<ObjectReference>& nation_input_objects,
    const std::vector<ObjectReference>& supplier_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-9";
  const std::string successor_pipeline_id = "pipeline-10";
  const std::string supplier_import_id = "left_import";
  const std::string nation_import_id = "right_import";

  // supplier: 0 s_suppkey, 1 s_name, 3 s_nationkey.
  const auto supplier_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 3});
  supplier_import->SetIdentity(supplier_import_id);
  // nation: 0 n_nationkey, 1 n_name.
  const auto nation_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  nation_import->SetIdentity(nation_import_id);
  const auto nation_filter = std::make_shared<FilterOperatorProxy>(
      Equals_(PqpColumn_(1, DataType::kString, false, "n_name"), Value_("SAUDI ARABIA")));
  nation_filter->SetLeftInput(nation_import);
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 2,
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
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = {0, 1}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ21() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const auto lineitem_objects = ListTableObjects("lineitem", FileFormat::kParquet);
  // lineitem: 0 l_orderkey, 2 l_suppkey -> distinct (order, supplier) pairs per worker: 0 l_orderkey, 1 l_suppkey,
  // 2 count (unused)
  ScanSpec pairs_spec;
  pairs_spec.pipeline_id = "pipeline-1";
  pairs_spec.successor_pipeline_id = "pipeline-3";
  pairs_spec.input_objects = lineitem_objects;
  pairs_spec.column_ids = {0, 2};
  pairs_spec.group_by = {0, 1};
  pairs_spec.aggregates = {Count_(PqpColumn_(1, DataType::kInt, false, "l_suppkey"))};
  pairs_spec.partition_column = 0;
  const auto pairs = GenerateScan(pairs_spec);
  // lineitem: 0 l_orderkey, 2 l_suppkey, 11 l_commitdate, 12 l_receiptdate -> late line items per (order, supplier)
  // per worker: 0 l_orderkey, 1 l_suppkey, 2 late_count
  ScanSpec late_spec;
  late_spec.pipeline_id = "pipeline-2";
  late_spec.successor_pipeline_id = "pipeline-4";
  late_spec.input_objects = lineitem_objects;
  late_spec.column_ids = {0, 2, 11, 12};
  late_spec.filter = GreaterThan_(PqpColumn_(3, DataType::kString, false, "l_receiptdate"),
                                  PqpColumn_(2, DataType::kString, false, "l_commitdate"));
  late_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
  };
  late_spec.group_by = {0, 1};
  late_spec.aggregates = {Count_(PqpColumn_(1, DataType::kInt, false, "l_suppkey"))};
  late_spec.partition_column = 0;
  const auto late = GenerateScan(late_spec);
  // suppliers per order: 0 l_orderkey, 1 supplier_count
  AggregateSpec suppliers_spec;
  suppliers_spec.pipeline_id = "pipeline-3";
  suppliers_spec.successor_pipeline_id = "pipeline-6";
  suppliers_spec.input_objects = pairs.output_objects;
  suppliers_spec.column_ids = {0, 1};
  suppliers_spec.group_by = {0};
  suppliers_spec.aggregates = {CountDistinct_(PqpColumn_(1, DataType::kInt, false, "l_suppkey"))};
  suppliers_spec.partition_column = 0;
  const auto suppliers = GenerateAggregate(suppliers_spec);
  // late line items per (order, supplier), combined: 0 l_orderkey, 1 l_suppkey, 2 late_count
  AggregateSpec late_pairs_spec;
  late_pairs_spec.pipeline_id = "pipeline-4";
  late_pairs_spec.successor_pipeline_id = "pipeline-5";
  late_pairs_spec.input_objects = late.output_objects;
  late_pairs_spec.column_ids = late.columns_to_read_in_successor;
  late_pairs_spec.group_by = {0, 1};
  late_pairs_spec.aggregates = {Sum_(PqpColumn_(2, DataType::kLong, false, "late_count"))};
  late_pairs_spec.partition_column = 0;
  const auto late_pairs = GenerateAggregate(late_pairs_spec);
  // the late (order, supplier) rows whose order has exactly one late supplier: the rows (left: 0 l_orderkey,
  // 1 l_suppkey, 2 late_count) joined with the late suppliers per order (right, aggregated from the same partition:
  // 3 l_orderkey, 4 late_supplier_count) -> 0 l_orderkey, 1 l_suppkey, 2 late_count
  JoinSpec sole_spec;
  sole_spec.pipeline_id = "pipeline-5";
  sole_spec.successor_pipeline_id = "pipeline-6";
  sole_spec.left_objects = late_pairs.output_objects;
  sole_spec.right_objects = late_pairs.output_objects;
  sole_spec.left_columns = late_pairs.columns_to_read_in_successor;
  sole_spec.right_columns = {0, 1};
  sole_spec.right_group_by = {0};
  sole_spec.right_aggregates = {Count_(PqpColumn_(1, DataType::kInt, false, "l_suppkey"))};
  sole_spec.left_key = 0;
  sole_spec.right_key = 0;
  sole_spec.post_join_filter =
      Equals_(PqpColumn_(4, DataType::kLong, false, "late_supplier_count"), Value_(int64_t{1}));
  sole_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(2, DataType::kLong, false, "late_count"),
  };
  sole_spec.partition_column = 0;
  const auto sole = GenerateJoin(sole_spec);
  // orders with several suppliers (left: 0 l_orderkey, 1 supplier_count) x their sole late supplier
  // (right: 2 l_orderkey, 3 l_suppkey, 4 late_count) -> 0 l_orderkey, 1 l_suppkey, 2 late_count
  JoinSpec waiting_spec;
  waiting_spec.pipeline_id = "pipeline-6";
  waiting_spec.successor_pipeline_id = "pipeline-8";
  waiting_spec.left_objects = suppliers.output_objects;
  waiting_spec.right_objects = sole.output_objects;
  waiting_spec.left_columns = suppliers.columns_to_read_in_successor;
  waiting_spec.right_columns = sole.columns_to_read_in_successor;
  waiting_spec.left_key = 0;
  waiting_spec.right_key = 0;
  waiting_spec.post_join_filter =
      GreaterThan_(PqpColumn_(1, DataType::kLong, false, "supplier_count"), Value_(int64_t{1}));
  waiting_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(3, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(4, DataType::kLong, false, "late_count"),
  };
  waiting_spec.partition_column = 0;
  const auto waiting = GenerateJoin(waiting_spec);
  // orders: 0 o_orderkey, 2 o_orderstatus -> F orders: 0 o_orderkey
  ScanSpec orders_spec;
  orders_spec.pipeline_id = "pipeline-7";
  orders_spec.successor_pipeline_id = "pipeline-8";
  orders_spec.input_objects = ListTableObjects("orders", FileFormat::kParquet);
  orders_spec.column_ids = {0, 2};
  orders_spec.filter = Equals_(PqpColumn_(1, DataType::kString, false, "o_orderstatus"), Value_("F"));
  orders_spec.projection = {PqpColumn_(0, DataType::kInt, false, "o_orderkey")};
  orders_spec.partition_column = 0;
  const auto orders = GenerateScan(orders_spec);
  // x F orders on orderkey -> late line items per supplier (partial): 0 l_suppkey, 1 numwait
  JoinSpec orders_join_spec;
  orders_join_spec.pipeline_id = "pipeline-8";
  orders_join_spec.successor_pipeline_id = "pipeline-10";
  orders_join_spec.left_objects = waiting.output_objects;
  orders_join_spec.right_objects = orders.output_objects;
  orders_join_spec.left_columns = waiting.columns_to_read_in_successor;
  orders_join_spec.right_columns = orders.columns_to_read_in_successor;
  orders_join_spec.left_key = 0;
  orders_join_spec.right_key = 0;
  orders_join_spec.projection = {
      PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(2, DataType::kLong, false, "late_count"),
  };
  orders_join_spec.group_by = {0};
  orders_join_spec.aggregates = {Sum_(PqpColumn_(1, DataType::kLong, false, "late_count"))};
  orders_join_spec.partition_column = 0;
  const auto orders_join = GenerateJoin(orders_join_spec);
  const auto saudi_suppliers = GenerateQ21Pipeline9(ListTableObjects("nation", FileFormat::kParquet),
                                                    ListTableObjects("supplier", FileFormat::kParquet));
  // x Saudi suppliers on suppkey (left: 0 l_suppkey, 1 numwait; right: 2 s_suppkey, 3 s_name)
  // -> 0 s_name, 1 numwait (partial per worker)
  JoinSpec supplier_join_spec;
  supplier_join_spec.pipeline_id = "pipeline-10";
  supplier_join_spec.successor_pipeline_id = "pipeline-11";
  supplier_join_spec.left_objects = orders_join.output_objects;
  supplier_join_spec.right_objects = saudi_suppliers.output_objects;
  supplier_join_spec.left_columns = orders_join.columns_to_read_in_successor;
  supplier_join_spec.right_columns = saudi_suppliers.columns_to_read_in_successor;
  supplier_join_spec.left_key = 0;
  supplier_join_spec.right_key = 0;
  supplier_join_spec.projection = {
      PqpColumn_(3, DataType::kString, false, "s_name"),
      PqpColumn_(1, DataType::kLong, false, "numwait"),
  };
  supplier_join_spec.group_by = {0};
  supplier_join_spec.aggregates = {Sum_(PqpColumn_(1, DataType::kLong, false, "numwait"))};
  const auto supplier_join = GenerateJoin(supplier_join_spec);
  // The per-supplier sums are complete per partition only; with a broadcast supplier join the rows of a supplier
  // are spread over the workers of pipeline 10 (its left input is split by file), so the final pipeline sums again.
  FinalSpec final_spec;
  final_spec.pipeline_id = "pipeline-11";
  final_spec.input_objects = supplier_join.output_objects;
  final_spec.column_ids = supplier_join.columns_to_read_in_successor;
  final_spec.group_by = {0};
  final_spec.aggregates = {Sum_(PqpColumn_(1, DataType::kLong, false, "numwait"))};
  final_spec.sort = {SortColumnDefinition(1, SortMode::kDescending), SortColumnDefinition(0)};
  final_spec.limit = 100;
  const auto final_pipeline = GenerateFinal(final_spec);
  SetAsPredecessorOf(pairs.pqp_pipeline, suppliers.pqp_pipeline);
  SetAsPredecessorOf(late.pqp_pipeline, late_pairs.pqp_pipeline);
  SetAsPredecessorOf(late_pairs.pqp_pipeline, sole.pqp_pipeline);
  SetAsPredecessorOf(suppliers.pqp_pipeline, waiting.pqp_pipeline);
  SetAsPredecessorOf(sole.pqp_pipeline, waiting.pqp_pipeline);
  SetAsPredecessorOf(waiting.pqp_pipeline, orders_join.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, orders_join.pqp_pipeline);
  SetAsPredecessorOf(orders_join.pqp_pipeline, supplier_join.pqp_pipeline);
  SetAsPredecessorOf(saudi_suppliers.pqp_pipeline, supplier_join.pqp_pipeline);
  SetAsPredecessorOf(supplier_join.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      pairs.pqp_pipeline,
      late.pqp_pipeline,
      suppliers.pqp_pipeline,
      late_pairs.pqp_pipeline,
      sole.pqp_pipeline,
      waiting.pqp_pipeline,
      orders.pqp_pipeline,
      orders_join.pqp_pipeline,
      saudi_suppliers.pqp_pipeline,
      supplier_join.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

}  // namespace skyrise
