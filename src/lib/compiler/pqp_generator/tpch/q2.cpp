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
 * TPC-H Q2: for the brass parts of size 15, the European supplier(s) with the minimum supply cost. Pipeline 1 scans
 * the parts, pipeline 2 joins region(EUROPE), nation and supplier on one worker, pipeline 3 scans partsupp, pipeline
 * 4 joins partsupp with the parts, pipeline 5 with the European suppliers; pipeline 6 (one worker) computes the
 * minimum supply cost per part from a second import of the same intermediate, joins it back on the part key, keeps
 * the rows at the minimum, sorts and limits.
 */
namespace skyrise {

// region(EUROPE) x nation x supplier -> 0 s_suppkey, 1 s_acctbal, 2 s_name, 3 s_address, 4 s_phone, 5 s_comment,
// 6 n_name, partitioned by suppkey for pipeline 5.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ2Pipeline2(
    const std::vector<ObjectReference>& region_input_objects, const std::vector<ObjectReference>& nation_input_objects,
    const std::vector<ObjectReference>& supplier_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-5";
  const std::string supplier_import_id = "left_import";
  const std::string nation_import_id = "right_import";
  const std::string region_import_id = "region_import";

  // region: 0 r_regionkey, 1 r_name.
  const auto region_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  region_import->SetIdentity(region_import_id);
  const auto region_filter = std::make_shared<FilterOperatorProxy>(
      Equals_(PqpColumn_(1, DataType::kString, false, "r_name"), Value_("EUROPE")));
  region_filter->SetLeftInput(region_import);
  // nation: 0 n_nationkey, 1 n_name, 2 n_regionkey.
  const auto nation_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2});
  nation_import->SetIdentity(nation_import_id);
  // nation (left) x region (right) on regionkey -> 0 n_nationkey, 1 n_name, 2 n_regionkey, 3 r_regionkey, 4 r_name.
  const auto region_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 2,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto region_join = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, region_predicate,
                                                               std::vector<std::shared_ptr<JoinOperatorPredicate>>{},
                                                               OperatorType::kHashJoin);
  region_join->SetLeftInput(nation_import);
  region_join->SetRightInput(region_filter);
  // supplier: 0 s_suppkey, 1 s_name, 2 s_address, 3 s_nationkey, 4 s_phone, 5 s_acctbal, 6 s_comment.
  const auto supplier_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2, 3, 4, 5, 6});
  supplier_import->SetIdentity(supplier_import_id);
  // supplier (left) x nations (right) on nationkey -> 0-6 supplier columns, 7 n_nationkey, 8 n_name, ...
  const auto nation_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 3,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto nation_join = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, nation_predicate,
                                                               std::vector<std::shared_ptr<JoinOperatorPredicate>>{},
                                                               OperatorType::kHashJoin);
  nation_join->SetLeftInput(supplier_import);
  nation_join->SetRightInput(region_join);
  const auto projection = std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
      PqpColumn_(0, DataType::kInt, false, "s_suppkey"),
      PqpColumn_(5, DataType::kFloat, false, "s_acctbal"),
      PqpColumn_(1, DataType::kString, false, "s_name"),
      PqpColumn_(2, DataType::kString, false, "s_address"),
      PqpColumn_(4, DataType::kString, false, "s_phone"),
      PqpColumn_(6, DataType::kString, false, "s_comment"),
      PqpColumn_(8, DataType::kString, false, "n_name"),
  });
  projection->SetLeftInput(nation_join);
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
  const auto pipeline = GenerateSingleWorkerPipeline(pipeline_id, export_operator, kIntermediateResultsExportFormat,
                                                     {
                                                         {supplier_import_id, supplier_input_objects},
                                                         {nation_import_id, nation_input_objects},
                                                         {region_import_id, region_input_objects},
                                                     },
                                                     output_objects);
  return {
      .output_objects = output_objects,
      .pqp_pipeline = pipeline,
      .columns_to_read_in_successor = {0, 1, 2, 3, 4, 5, 6},
  };
}

// Input (pipeline 5): 0 ps_partkey, 1 ps_supplycost, 2 p_mfgr, 3 s_acctbal, 4 s_name, 5 s_address, 6 s_phone,
// 7 s_comment, 8 n_name. Keeps the rows at the per-part minimum supply cost.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ2Pipeline6(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-6";
  const std::string rows_import_id = "left_import";
  const std::string minimum_import_id = "right_import";

  const auto rows_import = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{},
                                                                 std::vector<ColumnId>{0, 1, 2, 3, 4, 5, 6, 7, 8});
  rows_import->SetIdentity(rows_import_id);
  const auto minimum_import =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  minimum_import->SetIdentity(minimum_import_id);
  // -> 0 ps_partkey, 1 min_supplycost.
  const auto minimum_aggregate = std::make_shared<AggregateOperatorProxy>(
      std::vector<ColumnId>{0},
      std::vector<std::shared_ptr<AbstractExpression>>{Min_(PqpColumn_(1, DataType::kFloat, false, "ps_supplycost"))});
  minimum_aggregate->SetLeftInput(minimum_import);
  // rows (left, 0-8) x minimum (right: 9 ps_partkey, 10 min_supplycost) on partkey.
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, std::vector<std::shared_ptr<JoinOperatorPredicate>>{}, OperatorType::kHashJoin);
  join->SetLeftInput(rows_import);
  join->SetRightInput(minimum_aggregate);
  const auto is_minimum =
      std::make_shared<FilterOperatorProxy>(Equals_(PqpColumn_(1, DataType::kFloat, false, "ps_supplycost"),
                                                    PqpColumn_(10, DataType::kFloat, false, "min_supplycost")));
  is_minimum->SetLeftInput(join);
  // Output order of the query: s_acctbal, s_name, n_name, p_partkey, p_mfgr, s_address, s_phone, s_comment.
  const auto projection = std::make_shared<ProjectionOperatorProxy>(std::vector<std::shared_ptr<AbstractExpression>>{
      PqpColumn_(3, DataType::kFloat, false, "s_acctbal"),
      PqpColumn_(4, DataType::kString, false, "s_name"),
      PqpColumn_(8, DataType::kString, false, "n_name"),
      PqpColumn_(0, DataType::kInt, false, "p_partkey"),
      PqpColumn_(2, DataType::kString, false, "p_mfgr"),
      PqpColumn_(5, DataType::kString, false, "s_address"),
      PqpColumn_(6, DataType::kString, false, "s_phone"),
      PqpColumn_(7, DataType::kString, false, "s_comment"),
  });
  projection->SetLeftInput(is_minimum);
  const auto sort = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{
      SortColumnDefinition(0, SortMode::kDescending),
      SortColumnDefinition(2),
      SortColumnDefinition(1),
      SortColumnDefinition(3),
  });
  sort->SetLeftInput(projection);
  const auto limit = std::make_shared<LimitOperatorProxy>(Value_(int32_t{100}));
  limit->SetLeftInput(sort);
  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kFinalResultsExportFormat, false);
  export_operator->SetLeftInput(limit);
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kFinalResultsExportFormat);
  const auto pipeline = GenerateSingleWorkerPipeline(
      pipeline_id, export_operator, kFinalResultsExportFormat,
      {{rows_import_id, input_objects}, {minimum_import_id, input_objects}}, output_objects);
  return {
      .output_objects = output_objects,
      .pqp_pipeline = pipeline,
      .columns_to_read_in_successor = {0, 1, 2, 3, 4, 5, 6, 7},
  };
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ2() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // part: 0 p_partkey, 2 p_mfgr, 4 p_type, 5 p_size -> brass parts of size 15: 0 p_partkey, 1 p_mfgr
  ScanSpec part_spec;
  part_spec.pipeline_id = "pipeline-1";
  part_spec.successor_pipeline_id = "pipeline-4";
  part_spec.input_objects = ListTableObjects("part", FileFormat::kParquet);
  part_spec.column_ids = {0, 2, 4, 5};
  part_spec.filter = std::make_shared<LogicalExpression>(
      LogicalOperator::kAnd, Equals_(PqpColumn_(3, DataType::kInt, false, "p_size"), Value_(int32_t{15})),
      Like_(PqpColumn_(2, DataType::kString, false, "p_type"), Value_("%BRASS")));
  part_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "p_partkey"),
      PqpColumn_(1, DataType::kString, false, "p_mfgr"),
  };
  part_spec.partition_column = 0;
  const auto parts = GenerateScan(part_spec);
  const auto suppliers = GenerateQ2Pipeline2(ListTableObjects("region", FileFormat::kParquet),
                                             ListTableObjects("nation", FileFormat::kParquet),
                                             ListTableObjects("supplier", FileFormat::kParquet));
  // partsupp: 0 ps_partkey, 1 ps_suppkey, 3 ps_supplycost
  ScanSpec partsupp_spec;
  partsupp_spec.pipeline_id = "pipeline-3";
  partsupp_spec.successor_pipeline_id = "pipeline-4";
  partsupp_spec.input_objects = ListTableObjects("partsupp", FileFormat::kParquet);
  partsupp_spec.column_ids = {0, 1, 3};
  partsupp_spec.partition_column = 0;
  const auto partsupp = GenerateScan(partsupp_spec);
  // partsupp x parts on partkey: 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost, 3 p_partkey, 4 p_mfgr
  JoinSpec part_join_spec;
  part_join_spec.pipeline_id = "pipeline-4";
  part_join_spec.successor_pipeline_id = "pipeline-5";
  part_join_spec.left_objects = partsupp.output_objects;
  part_join_spec.right_objects = parts.output_objects;
  part_join_spec.left_columns = partsupp.columns_to_read_in_successor;
  part_join_spec.right_columns = parts.columns_to_read_in_successor;
  part_join_spec.left_key = 0;
  part_join_spec.right_key = 0;
  part_join_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
      PqpColumn_(1, DataType::kInt, false, "ps_suppkey"),
      PqpColumn_(2, DataType::kFloat, false, "ps_supplycost"),
      PqpColumn_(4, DataType::kString, false, "p_mfgr"),
  };
  part_join_spec.partition_column = 1;
  const auto part_join = GenerateJoin(part_join_spec);
  // x European suppliers on suppkey: 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost, 3 p_mfgr, 4 s_suppkey, 5 s_acctbal,
  // 6 s_name, 7 s_address, 8 s_phone, 9 s_comment, 10 n_name
  JoinSpec supplier_join_spec;
  supplier_join_spec.pipeline_id = "pipeline-5";
  supplier_join_spec.successor_pipeline_id = "pipeline-6";
  supplier_join_spec.left_objects = part_join.output_objects;
  supplier_join_spec.right_objects = suppliers.output_objects;
  supplier_join_spec.left_columns = part_join.columns_to_read_in_successor;
  supplier_join_spec.right_columns = suppliers.columns_to_read_in_successor;
  supplier_join_spec.left_key = 1;
  supplier_join_spec.right_key = 0;
  supplier_join_spec.projection = {
      PqpColumn_(0, DataType::kInt, false, "ps_partkey"), PqpColumn_(2, DataType::kFloat, false, "ps_supplycost"),
      PqpColumn_(3, DataType::kString, false, "p_mfgr"),  PqpColumn_(5, DataType::kFloat, false, "s_acctbal"),
      PqpColumn_(6, DataType::kString, false, "s_name"),  PqpColumn_(7, DataType::kString, false, "s_address"),
      PqpColumn_(8, DataType::kString, false, "s_phone"), PqpColumn_(9, DataType::kString, false, "s_comment"),
      PqpColumn_(10, DataType::kString, false, "n_name"),
  };
  const auto supplier_join = GenerateJoin(supplier_join_spec);
  const auto final_pipeline = GenerateQ2Pipeline6(supplier_join.output_objects);
  SetAsPredecessorOf(partsupp.pqp_pipeline, part_join.pqp_pipeline);
  SetAsPredecessorOf(parts.pqp_pipeline, part_join.pqp_pipeline);
  SetAsPredecessorOf(part_join.pqp_pipeline, supplier_join.pqp_pipeline);
  SetAsPredecessorOf(suppliers.pqp_pipeline, supplier_join.pqp_pipeline);
  SetAsPredecessorOf(supplier_join.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      parts.pqp_pipeline,
      suppliers.pqp_pipeline,
      partsupp.pqp_pipeline,
      part_join.pqp_pipeline,
      supplier_join.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

}  // namespace skyrise
