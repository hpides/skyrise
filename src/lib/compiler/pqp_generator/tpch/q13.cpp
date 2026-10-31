#include <numeric>
#include <set>

#include "compiler/physical_query_plan/operator_proxy/aggregate_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/export_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/filter_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/import_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/join_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/projection_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/sort_operator_proxy.hpp"
#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "compiler/pqp_generator/tpch_pqp_generator.hpp"
#include "constants.hpp"
#include "expression/binary_predicate_expression.hpp"
#include "expression/expression_functional.hpp"
#include "expression/logical_expression.hpp"

/**
 * TPC-H Q13: distribution of customers by number of orders (orders with special requests excluded). Pipeline 3
 * left-outer-joins the customers with the filtered orders and counts the orders per customer (0 for customers without
 * any); pipeline 4 counts the customers per order count; pipeline 5 sorts.
 */
namespace skyrise {

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ13() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  ScanSpec customer_spec;
  customer_spec.pipeline_id = "pipeline-1";
  customer_spec.successor_pipeline_id = "pipeline-3";
  customer_spec.input_objects = ListTableObjects("customer", FileFormat::kParquet);
  customer_spec.column_ids = {0};
  customer_spec.partition_column = 0;
  const auto customer = GenerateScan(customer_spec);
  // orders: 1 o_custkey, 8 o_comment -> orders without special requests: 0 o_custkey
  ScanSpec orders_spec;
  orders_spec.pipeline_id = "pipeline-2";
  orders_spec.successor_pipeline_id = "pipeline-3";
  orders_spec.input_objects = ListTableObjects("orders", FileFormat::kParquet);
  orders_spec.column_ids = {1, 8};
  orders_spec.filter = NotLike_(PqpColumn_(1, DataType::kString, false, "o_comment"), Value_("%special%requests%"));
  orders_spec.projection = {PqpColumn_(0, DataType::kInt, false, "o_custkey")};
  orders_spec.partition_column = 0;
  const auto orders = GenerateScan(orders_spec);
  // customer (left) left outer join orders (right) on custkey: 0 c_custkey, 1 o_custkey (NULL without orders)
  // -> orders per customer: 0 c_custkey, 1 c_count, partitioned by c_count for pipeline 4.
  JoinSpec join_spec;
  join_spec.pipeline_id = "pipeline-3";
  join_spec.successor_pipeline_id = "pipeline-4";
  join_spec.left_objects = customer.output_objects;
  join_spec.right_objects = orders.output_objects;
  join_spec.left_columns = customer.columns_to_read_in_successor;
  join_spec.right_columns = orders.columns_to_read_in_successor;
  join_spec.left_key = 0;
  join_spec.right_key = 0;
  join_spec.join_mode = JoinMode::kLeftOuter;
  join_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "c_custkey"),
      PqpColumn_(1, DataType::kInt, true, "o_custkey"),
  };
  join_spec.group_by = {0};
  join_spec.aggregates = {Count_(PqpColumn_(1, DataType::kInt, true, "o_custkey"))};
  join_spec.partition_column = 1;
  const auto counts = GenerateJoin(join_spec);
  // customers per order count: 0 c_count, 1 custdist
  AggregateSpec distribution_spec;
  distribution_spec.pipeline_id = "pipeline-4";
  distribution_spec.successor_pipeline_id = "pipeline-5";
  distribution_spec.input_objects = counts.output_objects;
  distribution_spec.column_ids = counts.columns_to_read_in_successor;
  distribution_spec.group_by = {1};
  distribution_spec.aggregates = {Count_(PqpColumn_(0, DataType::kInt, false, "c_custkey"))};
  const auto distribution = GenerateAggregate(distribution_spec);
  FinalSpec final_spec;
  final_spec.pipeline_id = "pipeline-5";
  final_spec.input_objects = distribution.output_objects;
  final_spec.column_ids = distribution.columns_to_read_in_successor;
  final_spec.sort = {SortColumnDefinition(1, SortMode::kDescending), SortColumnDefinition(0, SortMode::kDescending)};
  const auto final_pipeline = GenerateFinal(final_spec);
  SetAsPredecessorOf(customer.pqp_pipeline, counts.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, counts.pqp_pipeline);
  SetAsPredecessorOf(counts.pqp_pipeline, distribution.pqp_pipeline);
  SetAsPredecessorOf(distribution.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      customer.pqp_pipeline,
      orders.pqp_pipeline,
      counts.pqp_pipeline,
      distribution.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

}  // namespace skyrise
