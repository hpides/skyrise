#include <numeric>
#include <set>

#include "compiler/physical_query_plan/operator_proxy/aggregate_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/export_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/filter_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/import_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/join_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/partition_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/projection_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/sort_operator_proxy.hpp"
#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "compiler/pqp_generator/tpch_pqp_generator.hpp"
#include "constants.hpp"
#include "expression/between_expression.hpp"
#include "expression/binary_predicate_expression.hpp"
#include "expression/expression_functional.hpp"

/**
 * TPC-H Q15: the supplier(s) with the maximum revenue in the first quarter of 1996. Pipeline 1 scans lineitem and
 * aggregates the revenue per supplier partially; pipeline 2 combines the partial sums per supplier (partitioned);
 * pipeline 3 (one worker) computes the maximum, joins it in on a constant key, keeps the suppliers reaching it, and
 * joins the supplier table for the output columns.
 */
namespace skyrise {

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ15Pipeline3(
    const std::vector<ObjectReference>& revenue_input_objects,
    const std::vector<ObjectReference>& supplier_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-3";
  const std::string revenue_import_id = "left_import";
  const std::string maximum_import_id = "right_import";
  const std::string supplier_import_id = "supplier_import";

  // Input (pipeline 2): 0 supplier_no, 1 total_revenue.
  const auto revenue_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  revenue_import->SetIdentity(revenue_import_id);
  // -> 0 supplier_no, 1 total_revenue, 2 key (constant).
  const auto revenue_projection =
      std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
          PqpColumn_(0, DataType::kInt, false, "supplier_no"),
          PqpColumn_(1, DataType::kDouble, false, "total_revenue"),
          Value_(int32_t{1}),
      });
  revenue_projection->SetLeftInput(revenue_import);

  const auto maximum_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  maximum_import->SetIdentity(maximum_import_id);
  const auto maximum_aggregate = std::make_shared<AggregateOperatorProxy>(
      std::vector<ColumnId>{},
      std::vector<std::shared_ptr<AbstractExpression>>{Max_(PqpColumn_(1, DataType::kDouble, false, "total_revenue"))});
  maximum_aggregate->SetLeftInput(maximum_import);
  // -> 0 max_revenue, 1 key (constant).
  const auto maximum_projection =
      std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
          PqpColumn_(0, DataType::kDouble, false, "max_revenue"),
          Value_(int32_t{1}),
      });
  maximum_projection->SetLeftInput(maximum_aggregate);

  // Join on the constant key: 0 supplier_no, 1 total_revenue, 2 key, 3 max_revenue, 4 key.
  const auto constant_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 2,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto maximum_join = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, constant_predicate,
                                                                std::vector<std::shared_ptr<JoinOperatorPredicate>>{},
                                                                OperatorType::kHashJoin);
  maximum_join->SetLeftInput(revenue_projection);
  maximum_join->SetRightInput(maximum_projection);
  const auto is_maximum =
      std::make_shared<FilterOperatorProxy>(Equals_(PqpColumn_(1, DataType::kDouble, false, "total_revenue"),
                                                    PqpColumn_(3, DataType::kDouble, false, "max_revenue")));
  is_maximum->SetLeftInput(maximum_join);
  // -> 0 supplier_no, 1 total_revenue.
  const auto best_projection =
      std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
          PqpColumn_(0, DataType::kInt, false, "supplier_no"),
          PqpColumn_(1, DataType::kDouble, false, "total_revenue"),
      });
  best_projection->SetLeftInput(is_maximum);

  // supplier columns: 0 s_suppkey, 1 s_name, 2 s_address, 4 s_phone.
  const auto supplier_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2, 4});
  supplier_import->SetIdentity(supplier_import_id);
  // Left: 0 supplier_no, 1 total_revenue. Right: 0 s_suppkey, 1 s_name, 2 s_address, 3 s_phone.
  const auto supplier_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto supplier_join = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, supplier_predicate,
                                                                 std::vector<std::shared_ptr<JoinOperatorPredicate>>{},
                                                                 OperatorType::kHashJoin);
  supplier_join->SetLeftInput(best_projection);
  supplier_join->SetRightInput(supplier_import);
  // Join output: 0 supplier_no, 1 total_revenue, 2 s_suppkey, 3 s_name, 4 s_address, 5 s_phone.
  const auto projection = std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
      PqpColumn_(2, DataType::kInt, false, "s_suppkey"),
      PqpColumn_(3, DataType::kString, false, "s_name"),
      PqpColumn_(4, DataType::kString, false, "s_address"),
      PqpColumn_(5, DataType::kString, false, "s_phone"),
      PqpColumn_(1, DataType::kDouble, false, "total_revenue"),
  });
  projection->SetLeftInput(supplier_join);
  const auto sort = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{SortColumnDefinition(0)});
  sort->SetLeftInput(projection);
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kFinalResultsExportFormat, false);
  export_operator->SetLeftInput(sort);
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kFinalResultsExportFormat);
  const auto pipeline = GenerateSingleWorkerPipeline(pipeline_id, export_operator, kFinalResultsExportFormat,
                                                     {
                                                         {revenue_import_id, revenue_input_objects},
                                                         {maximum_import_id, revenue_input_objects},
                                                         {supplier_import_id, supplier_input_objects},
                                                     },
                                                     output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = {0, 1, 2, 3, 4}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ15() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // lineitem: 2 l_suppkey, 5 l_extendedprice, 6 l_discount, 10 l_shipdate -> partial revenue per supplier
  ScanSpec lineitem_spec;
  lineitem_spec.pipeline_id = "pipeline-1";
  lineitem_spec.successor_pipeline_id = "pipeline-2";
  lineitem_spec.input_objects = ListTableObjects("lineitem", FileFormat::kParquet);
  lineitem_spec.column_ids = {2, 5, 6, 10};
  lineitem_spec.filter = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                             PqpColumn_(3, DataType::kString, false, "l_shipdate"),
                                                             Value_("1996-01-01"), Value_("1996-04-01"));
  lineitem_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "l_suppkey"),
      Mul_(PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
           Sub_(Value_(1), PqpColumn_(2, DataType::kFloat, false, "l_discount"))),
  };
  lineitem_spec.group_by = {0};
  lineitem_spec.aggregates = {Sum_(PqpColumn_(1, DataType::kFloat, false, "revenue"))};
  lineitem_spec.partition_column = 0;
  const auto lineitem = GenerateScan(lineitem_spec);
  // Combine the partial sums per supplier: 0 supplier_no, 1 total_revenue.
  AggregateSpec revenue_spec;
  revenue_spec.pipeline_id = "pipeline-2";
  revenue_spec.successor_pipeline_id = "pipeline-3";
  revenue_spec.input_objects = lineitem.output_objects;
  revenue_spec.column_ids = lineitem.columns_to_read_in_successor;
  revenue_spec.group_by = {0};
  revenue_spec.aggregates = {Sum_(PqpColumn_(1, DataType::kDouble, false, "revenue"))};
  const auto revenue = GenerateAggregate(revenue_spec);
  const auto final_pipeline =
      GenerateQ15Pipeline3(revenue.output_objects, ListTableObjects("supplier", FileFormat::kParquet));
  SetAsPredecessorOf(lineitem.pqp_pipeline, revenue.pqp_pipeline);
  SetAsPredecessorOf(revenue.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({lineitem.pqp_pipeline, revenue.pqp_pipeline, final_pipeline.pqp_pipeline});
}

}  // namespace skyrise
