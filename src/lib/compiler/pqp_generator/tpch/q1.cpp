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

std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ1Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  // Read lineitems
  // Column 4: quantity. Column 5: extendedprice, Column 6: discount. Column 7: tax. Column 8: returnflag. Column 9:
  // linestatus. Column 10: shipdate.
  const std::string import_id = "import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{},
                                                                     std::vector<ColumnId>{4, 5, 6, 8, 9, 10, 7});
  import_operator->SetIdentity(import_id);

  // Filter based on l_shipdate
  // Column 0: quantity. Column 1: extendedprice, Column 2: discount. Column 3: returnflag. Column 4: linestatus. Column
  // 5: shipdate. Column 6: tax.
  const auto predicate1 = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kLessThanEquals, PqpColumn_(5, DataType::kString, false, "l_shipdate"), Value_("1998-09-02"));
  const auto filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  filter_operator1->SetLeftInput(import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      Mul_(PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
           Sub_(Value_(1), PqpColumn_(2, DataType::kFloat, false, "l_discount"))),
      // New Column 1: l_quantity
      PqpColumn_(0, DataType::kFloat, false, "l_quantity"),
      // New Column 2: l_extendedprice
      PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
      // New Column 3: l_discount
      PqpColumn_(2, DataType::kFloat, false, "l_discount"),
      // New Column 4: l_returnflag (Grouping Column)
      PqpColumn_(3, DataType::kString, false, "l_returnflag"),
      // New Column 5: l_linestatus (Grouping Column)
      PqpColumn_(4, DataType::kString, false, "l_linestatus"),
      Mul_(PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
           Mul_(Sub_(Value_(1), PqpColumn_(2, DataType::kFloat, false, "l_discount")),
                Add_(Value_(1), PqpColumn_(6, DataType::kFloat, false, "l_tax")))),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator1);

  // Column 0: l_extendedprice * (1 - l_discount). Column 1: quantity. Column 2: extendedprice, Column 3: discount.
  // Column 4: returnflag. Column 5: linestatus. Column 6: charge
  std::vector<std::shared_ptr<AbstractExpression>> const aggregates = {
      Sum_(PqpColumn_(0, DataType::kFloat, false, "disc_price")),
      Sum_(PqpColumn_(1, DataType::kFloat, false, "l_quantity")),
      Sum_(PqpColumn_(2, DataType::kFloat, false, "l_extendedprice")),
      Sum_(PqpColumn_(3, DataType::kFloat, false, "l_discount")),
      Count_(PqpColumn_(kInvalidColumnId, DataType::kFloat, false, "*")),  // invalid column for count(*)
      Sum_(PqpColumn_(6, DataType::kFloat, false, "charge")),
  };
  const std::vector<ColumnId> groupby_column_ids{4, 5};  // l_returnflag, l_linestatus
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

std::pair<std::vector<ObjectReference>, std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ1Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // Read partial aggregates
  // Column 0: returnflag. Column 1: linestatus, Column 2: sum(disc price). Column 3: sum(quantity). Column 4:
  // sum(extendedprice). Column 5: sum(discount). Column 6: count(*). Column 7: sum(charge)
  const std::string import_id = "import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{},
                                                                     std::vector<ColumnId>{0, 1, 2, 3, 4, 5, 6, 7});
  import_operator->SetIdentity(import_id);

  // Aggregate the partial aggregates
  std::vector<std::shared_ptr<AbstractExpression>> const aggregates = {
      Sum_(PqpColumn_(2, DataType::kDouble, false, "sum_disc_price")),
      Sum_(PqpColumn_(3, DataType::kDouble, false, "sum_qty")),
      Sum_(PqpColumn_(4, DataType::kDouble, false, "sum_extendedprice")),
      Sum_(PqpColumn_(6, DataType::kLong, false, "count")),
      Sum_(PqpColumn_(7, DataType::kDouble, false, "charge")),
      Sum_(PqpColumn_(5, DataType::kDouble, false, "discount")),
  };
  const std::vector<ColumnId> groupby_column_ids{0, 1};  // l_returnflag, l_linestatus
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(groupby_column_ids, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  // Get the averages as Sum / Count.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kString, false, "l_returnflag"),
      PqpColumn_(1, DataType::kString, false, "l_linestatus"),
      PqpColumn_(2, DataType::kDouble, false, "sum_disc_price"),
      PqpColumn_(3, DataType::kDouble, false, "sum_qty"),
      PqpColumn_(4, DataType::kDouble, false, "sum_price"),
      PqpColumn_(5, DataType::kLong, false, "count"),
      PqpColumn_(6, DataType::kDouble, false, "sum_charge"),
      Div_(PqpColumn_(3, DataType::kDouble, false, "sum_qty"), PqpColumn_(5, DataType::kLong, false, "count")),
      Div_(PqpColumn_(4, DataType::kDouble, false, "sum_price"), PqpColumn_(5, DataType::kLong, false, "count")),
      Div_(PqpColumn_(7, DataType::kDouble, false, "sum_disc"), PqpColumn_(5, DataType::kLong, false, "count")),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(aggregate_operator);

  // Sort by returnflag and lineitem.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(
      std::vector<SortColumnDefinition>{SortColumnDefinition(0), SortColumnDefinition(1)});
  sort_operator->SetLeftInput(projection_operator);

  // Rename columns and reorder to the TPC-H Q1 spec output order. The upstream projection emits physical columns
  // [l_returnflag(0), l_linestatus(1), sum_disc_price(2), sum_qty(3), sum_base_price(4), count_order(5), sum_charge(6),
  // avg_qty(7), avg_price(8), avg_disc(9)]. AliasOperatorProxy reorders by column id, so we select them in spec order:
  // [l_returnflag, l_linestatus, sum_qty, sum_base_price, sum_disc_price, sum_charge, avg_qty, avg_price, avg_disc,
  // count_order]. (The upstream sort is on columns 0/1 and is unaffected by this reorder.)
  const std::vector<ColumnId>& column_ids_alias = {0, 1, 3, 4, 2, 6, 7, 8, 9, 5};
  const std::vector<std::string>& aliases = {
      "l_returnflag", "l_linestatus", "sum_qty",   "sum_base_price", "sum_disc_price",
      "sum_charge",   "avg_qty",      "avg_price", "avg_disc",       "count_order",
  };
  const auto alias_operator = std::make_shared<AliasOperatorProxy>(column_ids_alias, aliases);
  alias_operator->SetLeftInput(sort_operator);

  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), FileFormat::kCsv, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-2";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  return {output_objects,
          GeneratePipeline(pipeline_id, import_id, export_operator, FileFormat::kCsv, input_objects, output_objects)};
}

// select
//   l_returnflag,
//   l_linestatus,
//   sum(l_quantity) as sum_qty,
//   sum(l_extendedprice) as sum_base_price,
//   sum(l_extendedprice * (1 - l_discount)) as sum_disc_price,
//   sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) as sum_charge,
//   avg(l_quantity) as avg_qty,
//   avg(l_extendedprice) as avg_price,
//   avg(l_discount) as avg_disc,
//   count(*) as count_order
// from
//   lineitem
// where
//   l_shipdate <= date '1998-12-01' - interval '90' day
// group by
//   l_returnflag,
//   l_linestatus
// order by
//   l_returnflag,
//   l_linestatus;
std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ1() const {
  const auto pipeline1 = GenerateQ1Pipeline1(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline2 = GenerateQ1Pipeline2(pipeline1.first);

  pipeline1.second->SetAsPredecessorOf(pipeline2.second);

  return {pipeline1.second, pipeline2.second};
}

}  // namespace skyrise
