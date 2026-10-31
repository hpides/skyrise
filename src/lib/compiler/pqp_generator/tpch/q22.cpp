#include <numeric>
#include <ranges>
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
 * TPC-H Q22: customers of seven country codes without orders whose balance is above the average positive balance of
 * those countries. Pipeline 1 scans the customers of the country codes (the code is the phone prefix, derived with a
 * CASE over LIKE patterns), pipeline 2 scans the order customer keys, pipeline 3 anti-joins them, pipeline 4 (one
 * worker) computes the average from a second import of the filtered customers, joins it in on a constant key, keeps
 * the customers above it, and aggregates per country code.
 */
namespace skyrise {

namespace {
const std::vector<std::string> kCountryCodes = {"13", "31", "23", "29", "30", "18", "17"};
}  // namespace

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ22Pipeline4(
    const std::vector<ObjectReference>& customer_input_objects,
    const std::vector<ObjectReference>& no_orders_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-4";
  const std::string no_orders_import_id = "left_import";
  const std::string average_import_id = "right_import";

  // Input (pipeline 3): 0 cntrycode, 1 c_acctbal.
  const auto no_orders_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  no_orders_import->SetIdentity(no_orders_import_id);
  const auto no_orders_projection =
      std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
          PqpColumn_(0, DataType::kString, false, "cntrycode"),
          PqpColumn_(1, DataType::kFloat, false, "c_acctbal"),
          Value_(int32_t{1}),
      });
  no_orders_projection->SetLeftInput(no_orders_import);
  // Input (pipeline 1): 0 c_custkey, 1 cntrycode, 2 c_acctbal -> average positive balance.
  const auto average_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2});
  average_import->SetIdentity(average_import_id);
  const auto positive_filter = std::make_shared<FilterOperatorProxy>(
      GreaterThan_(PqpColumn_(2, DataType::kFloat, false, "c_acctbal"), Value_(0.0F)));
  positive_filter->SetLeftInput(average_import);
  const auto average_aggregate = std::make_shared<AggregateOperatorProxy>(
      std::vector<ColumnId>{},
      std::vector<std::shared_ptr<AbstractExpression>>{Avg_(PqpColumn_(2, DataType::kFloat, false, "c_acctbal"))});
  average_aggregate->SetLeftInput(positive_filter);
  const auto average_projection =
      std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
          PqpColumn_(0, DataType::kDouble, false, "average"),
          Value_(int32_t{1}),
      });
  average_projection->SetLeftInput(average_aggregate);
  // Join on the constant key: 0 cntrycode, 1 c_acctbal, 2 key, 3 average, 4 key.
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 2,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, std::vector<std::shared_ptr<JoinOperatorPredicate>>{}, OperatorType::kHashJoin);
  join->SetLeftInput(no_orders_projection);
  join->SetRightInput(average_projection);
  const auto above_average = std::make_shared<FilterOperatorProxy>(
      GreaterThan_(Cast_(PqpColumn_(1, DataType::kFloat, false, "c_acctbal"), DataType::kDouble),
                   PqpColumn_(3, DataType::kDouble, false, "average")));
  above_average->SetLeftInput(join);
  const auto projection = std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
      PqpColumn_(0, DataType::kString, false, "cntrycode"),
      PqpColumn_(1, DataType::kFloat, false, "c_acctbal"),
  });
  projection->SetLeftInput(above_average);
  const auto aggregate = std::make_shared<AggregateOperatorProxy>(
      std::vector<ColumnId>{0}, std::vector<std::shared_ptr<AbstractExpression>>{
                                    Count_(PqpColumn_(1, DataType::kFloat, false, "c_acctbal")),
                                    Sum_(PqpColumn_(1, DataType::kFloat, false, "c_acctbal")),
                                });
  aggregate->SetLeftInput(projection);
  const auto sort = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{SortColumnDefinition(0)});
  sort->SetLeftInput(aggregate);
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kFinalResultsExportFormat, false);
  export_operator->SetLeftInput(sort);
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kFinalResultsExportFormat);
  const auto pipeline = GenerateSingleWorkerPipeline(
      pipeline_id, export_operator, kFinalResultsExportFormat,
      {{no_orders_import_id, no_orders_input_objects}, {average_import_id, customer_input_objects}}, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = {0, 1, 2}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ22() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // customer: 0 c_custkey, 4 c_phone, 5 c_acctbal. The country code is the phone's two-digit prefix.
  const auto phone = [] { return PqpColumn_(1, DataType::kString, false, "c_phone"); };
  std::shared_ptr<AbstractExpression> in_codes;
  std::shared_ptr<AbstractExpression> code = Value_("");
  for (const auto& country_code : std::views::reverse(kCountryCodes)) {
    const std::shared_ptr<AbstractExpression> matches = Like_(phone(), Value_(country_code + "%"));
    in_codes = in_codes ? Or_(in_codes, matches) : matches;
    code = Case_(Like_(phone(), Value_(country_code + "%")), Value_(country_code), code);
  }
  ScanSpec customer_spec;
  customer_spec.pipeline_id = "pipeline-1";
  customer_spec.successor_pipeline_id = "pipeline-3";
  customer_spec.input_objects = ListTableObjects("customer", FileFormat::kParquet);
  customer_spec.column_ids = {0, 4, 5};
  customer_spec.filter = std::move(in_codes);
  customer_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "c_custkey"),
      code,
      PqpColumn_(2, DataType::kFloat, false, "c_acctbal"),
  };
  customer_spec.partition_column = 0;
  const auto customer = GenerateScan(customer_spec);
  ScanSpec orders_spec;
  orders_spec.pipeline_id = "pipeline-2";
  orders_spec.successor_pipeline_id = "pipeline-3";
  orders_spec.input_objects = ListTableObjects("orders", FileFormat::kParquet);
  orders_spec.column_ids = {1};
  orders_spec.partition_column = 0;
  const auto orders = GenerateScan(orders_spec);
  // customers (left) without orders (right, anti join on custkey) -> 0 cntrycode, 1 c_acctbal
  JoinSpec anti_spec;
  anti_spec.pipeline_id = "pipeline-3";
  anti_spec.successor_pipeline_id = "pipeline-4";
  anti_spec.left_objects = customer.output_objects;
  anti_spec.right_objects = orders.output_objects;
  anti_spec.left_columns = customer.columns_to_read_in_successor;
  anti_spec.right_columns = orders.columns_to_read_in_successor;
  anti_spec.left_key = 0;
  anti_spec.right_key = 0;
  anti_spec.join_mode = JoinMode::kAntiNullAsFalse;
  anti_spec.projection = {
      PqpColumn_(1, DataType::kString, false, "cntrycode"),
      PqpColumn_(2, DataType::kFloat, false, "c_acctbal"),
  };
  const auto no_orders = GenerateJoin(anti_spec);
  const auto final_pipeline = GenerateQ22Pipeline4(customer.output_objects, no_orders.output_objects);
  SetAsPredecessorOf(customer.pqp_pipeline, no_orders.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, no_orders.pqp_pipeline);
  SetAsPredecessorOf(no_orders.pqp_pipeline, final_pipeline.pqp_pipeline);
  SetAsPredecessorOf(customer.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines(
      {customer.pqp_pipeline, orders.pqp_pipeline, no_orders.pqp_pipeline, final_pipeline.pqp_pipeline});
}

}  // namespace skyrise
