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
 * TPC-H Q11: value of the parts supplied by German suppliers, keeping the parts whose value exceeds 0.01 % of the
 * total. Pipeline 1 joins nation(GERMANY) with supplier on one worker; pipeline 2 scans partsupp and computes
 * supplycost x availqty; pipeline 3 joins both on suppkey and aggregates per partkey; pipeline 4 (one worker)
 * combines the partial sums, computes the total, joins the threshold in on a constant key, filters and sorts.
 */
namespace skyrise {

// nation(GERMANY) x supplier -> 0 s_suppkey, partitioned by suppkey for pipeline 3.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ11Pipeline1(
    const std::vector<ObjectReference>& nation_input_objects,
    const std::vector<ObjectReference>& supplier_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-3";
  const std::string supplier_import_id = "left_import";
  const std::string nation_import_id = "right_import";

  // supplier columns: 0 s_suppkey, 3 s_nationkey.
  const auto supplier_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 3});
  supplier_import->SetIdentity(supplier_import_id);
  // nation columns: 0 n_nationkey, 1 n_name.
  const auto nation_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  nation_import->SetIdentity(nation_import_id);
  const auto nation_filter = std::make_shared<FilterOperatorProxy>(
      Equals_(PqpColumn_(1, DataType::kString, false, "n_name"), Value_("GERMANY")));
  nation_filter->SetLeftInput(nation_import);
  // Left (supplier): 0 s_suppkey, 1 s_nationkey. Right (nation): 0 n_nationkey, 1 n_name.
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 1,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, std::vector<std::shared_ptr<JoinOperatorPredicate>>{}, OperatorType::kHashJoin);
  join->SetLeftInput(supplier_import);
  join->SetRightInput(nation_filter);
  const auto projection = std::make_shared<ProjectionOperatorProxy>(
      std::vector<std::shared_ptr<AbstractExpression>>{PqpColumn_(0, DataType::kInt, false, "s_suppkey")});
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
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = {0}};
}

// Combines the per-partkey partial sums, computes the total, keeps the parts above 0.01 % of it, sorts by value.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ11Pipeline4(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-4";
  const std::string values_import_id = "left_import";
  const std::string total_import_id = "right_import";

  // Input (pipeline 3): 0 ps_partkey, 1 value (partial sum).
  const auto values_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  values_import->SetIdentity(values_import_id);
  const auto values_aggregate = std::make_shared<AggregateOperatorProxy>(
      std::vector<ColumnId>{0},
      std::vector<std::shared_ptr<AbstractExpression>>{Sum_(PqpColumn_(1, DataType::kDouble, false, "value"))});
  values_aggregate->SetLeftInput(values_import);
  // -> 0 ps_partkey, 1 value, 2 key (constant).
  const auto values_projection =
      std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
          PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
          PqpColumn_(1, DataType::kDouble, false, "value"),
          Value_(int32_t{1}),
      });
  values_projection->SetLeftInput(values_aggregate);

  const auto total_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  total_import->SetIdentity(total_import_id);
  const auto total_aggregate = std::make_shared<AggregateOperatorProxy>(
      std::vector<ColumnId>{},
      std::vector<std::shared_ptr<AbstractExpression>>{Sum_(PqpColumn_(1, DataType::kDouble, false, "value"))});
  total_aggregate->SetLeftInput(total_import);
  // -> 0 threshold, 1 key (constant). The TPC-H specification scales the fraction with the scale factor
  // (0.0001 / SF), so that the result keeps about a thousand parts at every scale.
  double fraction = 0.0001;
  switch (scale_factor_) {
    case ScaleFactor::kSf1:
      fraction = 0.0001;
      break;
    case ScaleFactor::kSf10:
      fraction = 0.00001;
      break;
    case ScaleFactor::kSf100:
      fraction = 0.000001;
      break;
    case ScaleFactor::kSf1000:
      fraction = 0.0000001;
      break;
  }
  const auto total_projection =
      std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
          Mul_(PqpColumn_(0, DataType::kDouble, false, "total"), Value_(fraction)),
          Value_(int32_t{1}),
      });
  total_projection->SetLeftInput(total_aggregate);

  // Join on the constant key: 0 ps_partkey, 1 value, 2 key, 3 threshold, 4 key.
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 2,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, std::vector<std::shared_ptr<JoinOperatorPredicate>>{}, OperatorType::kHashJoin);
  join->SetLeftInput(values_projection);
  join->SetRightInput(total_projection);
  const auto having = std::make_shared<FilterOperatorProxy>(GreaterThan_(
      PqpColumn_(1, DataType::kDouble, false, "value"), PqpColumn_(3, DataType::kDouble, false, "threshold")));
  having->SetLeftInput(join);
  const auto projection = std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
      PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
      PqpColumn_(1, DataType::kDouble, false, "value"),
  });
  projection->SetLeftInput(having);
  const auto sort = std::make_shared<SortOperatorProxy>(
      std::vector<SortColumnDefinition>{SortColumnDefinition(1, SortMode::kDescending)});
  sort->SetLeftInput(projection);
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kFinalResultsExportFormat, false);
  export_operator->SetLeftInput(sort);
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kFinalResultsExportFormat);
  const auto pipeline = GenerateSingleWorkerPipeline(
      pipeline_id, export_operator, kFinalResultsExportFormat,
      {{values_import_id, input_objects}, {total_import_id, input_objects}}, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline, .columns_to_read_in_successor = {0, 1}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ11() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const auto suppliers = GenerateQ11Pipeline1(ListTableObjects("nation", FileFormat::kParquet),
                                              ListTableObjects("supplier", FileFormat::kParquet));
  // partsupp: 0 ps_partkey, 1 ps_suppkey, 2 ps_availqty, 3 ps_supplycost -> 0 ps_partkey, 1 ps_suppkey, 2 value
  ScanSpec partsupp_spec;
  partsupp_spec.pipeline_id = "pipeline-2";
  partsupp_spec.successor_pipeline_id = "pipeline-3";
  partsupp_spec.input_objects = ListTableObjects("partsupp", FileFormat::kParquet);
  partsupp_spec.column_ids = {0, 1, 2, 3};
  partsupp_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
      PqpColumn_(1, DataType::kInt, false, "ps_suppkey"),
      Mul_(PqpColumn_(3, DataType::kFloat, false, "ps_supplycost"),
           Cast_(PqpColumn_(2, DataType::kInt, false, "ps_availqty"), DataType::kFloat)),
  };
  partsupp_spec.partition_column = 1;
  const auto partsupp = GenerateScan(partsupp_spec);
  // partsupp x German suppliers on suppkey: 0 ps_partkey, 1 ps_suppkey, 2 value, 3 s_suppkey
  // -> per partkey partial sums (0 ps_partkey, 1 value).
  JoinSpec join_spec;
  join_spec.pipeline_id = "pipeline-3";
  join_spec.successor_pipeline_id = "pipeline-4";
  join_spec.left_objects = partsupp.output_objects;
  join_spec.right_objects = suppliers.output_objects;
  join_spec.left_columns = partsupp.columns_to_read_in_successor;
  join_spec.right_columns = suppliers.columns_to_read_in_successor;
  join_spec.left_key = 1;
  join_spec.right_key = 0;
  join_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
      PqpColumn_(2, DataType::kFloat, false, "value"),
  };
  join_spec.group_by = {0};
  join_spec.aggregates = {Sum_(PqpColumn_(1, DataType::kFloat, false, "value"))};
  const auto join = GenerateJoin(join_spec);
  const auto final_pipeline = GenerateQ11Pipeline4(join.output_objects);
  SetAsPredecessorOf(partsupp.pqp_pipeline, join.pqp_pipeline);
  SetAsPredecessorOf(suppliers.pqp_pipeline, join.pqp_pipeline);
  SetAsPredecessorOf(join.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines(
      {suppliers.pqp_pipeline, partsupp.pqp_pipeline, join.pqp_pipeline, final_pipeline.pqp_pipeline});
}

}  // namespace skyrise
