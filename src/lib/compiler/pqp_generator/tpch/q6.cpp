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

std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ6Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string l_shipdate_start = "1994-01-01";
  const float l_discount = 0.06;
  const int32_t l_quantity = 24;

  const std::string import_id = "import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{4, 5, 6, 10});
  import_operator->SetIdentity(import_id);

  auto l_shipdate_end = l_shipdate_start;
  l_shipdate_end[3] += 1;
  const auto predicate1 = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                              PqpColumn_(3, DataType::kString, false, "l_shipdate"),
                                                              Value_(l_shipdate_start), Value_(l_shipdate_end));
  const auto filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  filter_operator1->SetLeftInput(import_operator);

  const auto predicate2 = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenInclusive,
                                                              PqpColumn_(2, DataType::kFloat, false, "l_discount"),
                                                              Value_(l_discount - 0.01f), Value_(l_discount + 0.01f));
  const auto filter_operator2 = std::make_shared<FilterOperatorProxy>(predicate2);
  filter_operator2->SetLeftInput(filter_operator1);

  const auto predicate3 = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kLessThan, PqpColumn_(0, DataType::kFloat, false, "l_quantity"), Value_(l_quantity));
  const auto filter_operator3 = std::make_shared<FilterOperatorProxy>(predicate3);
  filter_operator3->SetLeftInput(filter_operator2);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      Mul_(PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
           PqpColumn_(2, DataType::kFloat, false, "l_discount")),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator3);

  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(0, DataType::kFloat, false, "revenue")),
  };
  const std::vector<ColumnId> groupby_column_ids{};
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(groupby_column_ids, aggregates);
  aggregate_operator->SetLeftInput(projection_operator);

  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(aggregate_operator);

  const std::string pipeline_id = "pipeline-1";
  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  // GeneratePipeline may cap output_objects in place; sequence it before reading output_objects for the return tuple.
  auto const pipeline = GeneratePipeline(pipeline_id, import_id, export_operator, kIntermediateResultsExportFormat,
                                         input_objects, output_objects);
  return {output_objects, pipeline};
}

std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ6Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string import_id = "import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0});
  import_operator->SetIdentity(import_id);

  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      std::make_shared<AggregateExpression>(AggregateFunction::kSum,
                                            PqpColumn_(0, DataType::kDouble, false, "revenue")),
  };
  const std::vector<ColumnId> groupby_column_ids{};
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(groupby_column_ids, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  const std::vector<ColumnId>& column_ids_alias = {0};
  const std::vector<std::string>& aliases = {"revenue"};
  const auto alias_operator = std::make_shared<AliasOperatorProxy>(column_ids_alias, aliases);
  alias_operator->SetLeftInput(aggregate_operator);

  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), FileFormat::kCsv, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-2";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  return {output_objects,
          GeneratePipeline(pipeline_id, import_id, export_operator, FileFormat::kCsv, input_objects, output_objects)};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ6() const {
  const auto pipeline1 = GenerateQ6Pipeline1(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline2 = GenerateQ6Pipeline2(pipeline1.first);

  pipeline1.second->SetAsPredecessorOf(pipeline2.second);

  return {pipeline1.second, pipeline2.second};
}

}  // namespace skyrise
