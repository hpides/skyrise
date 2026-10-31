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
 * TPC-H Q9 (product type profit measure):
 *   SELECT nation, o_year, SUM(amount) AS sum_profit FROM (
 *     SELECT n_name AS nation, EXTRACT(YEAR FROM o_orderdate) AS o_year,
 *            l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
 *     FROM part, supplier, lineitem, partsupp, orders, nation
 *     WHERE s_suppkey = l_suppkey AND ps_suppkey = l_suppkey AND ps_partkey = l_partkey AND p_partkey = l_partkey
 *       AND o_orderkey = l_orderkey AND s_nationkey = n_nationkey AND p_name LIKE '%green%'
 *   ) AS profit GROUP BY nation, o_year ORDER BY nation, o_year DESC
 *
 * Six tables and five joins, kept to two-input pipelines. The filtered part (p_name LIKE '%green%', ~5%) is joined
 * with partsupp first (pipelines 1-3), so the join against lineitem -- the fat table -- has a small right side and,
 * under a broadcast join, lineitem is never shuffled (pipelines 4-5). The partsupp/lineitem key is composite
 * (partkey AND suppkey); secondary join predicates are not supported, so pipeline 5 joins on partkey and then
 * filters l_suppkey = ps_suppkey, which is equivalent for an inner join. supplier is joined with the 25-row nation in
 * a single-worker pipeline (6, after Q5), then joined on suppkey (7), then with orders on orderkey (8-9) where the
 * year is extracted and per-worker partial sums formed; pipeline 10 combines and sorts. First plan to use Extract_.
 */
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // part columns (standard TPC-H column order): 0 p_partkey, 1 p_name.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  import_operator->SetIdentity(left_import_id);

  // p_name LIKE '%green%'
  const auto predicate = Like_(PqpColumn_(1, DataType::kString, false, "p_name"), Value_("%green%"));
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(predicate);
  filter_operator->SetLeftInput(import_operator);

  // Only the key is needed downstream.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "p_partkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(projection_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(projection_operator);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline1 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline1, .columns_to_read_in_successor = {0}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-3";

  // partsupp columns (standard TPC-H column order): 0 ps_partkey, 1 ps_suppkey, 3 ps_supplycost.
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin) {
    // As the (left) probe side of a broadcast join, partsupp is read directly and split by file; no shuffle needed.
    return {.output_objects = input_objects, .pqp_pipeline = std::nullopt, .columns_to_read_in_successor = {0, 1, 3}};
  }
  Assert(GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
             GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin,
         "Unhandled join algorithm for pipeline 3 of Query 9");
  const std::string left_import_id = "left_import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 3});
  import_operator->SetIdentity(left_import_id);

  auto const partition_operator = std::make_shared<PartitionOperatorProxy>(
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
      /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin);
  partition_operator->SetLeftInput(import_operator);

  std::shared_ptr<ExportOperatorProxy> const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(partition_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline2 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0, 1, 2}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline3(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-3";
  const std::string successor_pipeline_id = "pipeline-5";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (partsupp): 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost. Right (green parts): 0 p_partkey.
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

  // Join output: 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost, 3 p_partkey. Keep the partsupp columns: these are the
  // supply rows of green parts, the small right side of the lineitem join.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
      PqpColumn_(1, DataType::kInt, false, "ps_suppkey"),
      PqpColumn_(2, DataType::kFloat, false, "ps_supplycost"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost. Partitioned by partkey for pipeline 5 unless that join
  // broadcasts this (small) side.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(projection_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(projection_operator);
  }

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline3 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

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
    pipeline3->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline3, .columns_to_read_in_successor = {0, 1, 2}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline4(
    const std::vector<ObjectReference>& input_objects) const {
  const std::string pipeline_id = "pipeline-4";
  const std::string successor_pipeline_id = "pipeline-5";

  // lineitem columns: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 4 l_quantity, 5 l_extendedprice, 6 l_discount.
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin) {
    // As the (left) probe side of a broadcast join, lineitem is read directly and split by file: the fat table is
    // never shuffled.
    return {
        .output_objects = input_objects,
        .pqp_pipeline = std::nullopt,
        .columns_to_read_in_successor = {0, 1, 2, 4, 5, 6},
    };
  }
  Assert(GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
             GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin,
         "Unhandled join algorithm for pipeline 5 of Query 9");
  const std::string left_import_id = "left_import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2, 4, 5, 6});
  import_operator->SetIdentity(left_import_id);

  // After import: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 l_quantity, 4 l_extendedprice, 5 l_discount. Partition
  // by l_partkey.
  auto const partition_operator = std::make_shared<PartitionOperatorProxy>(
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{1}, GetWorkerCount(successor_pipeline_id)),
      /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin);
  partition_operator->SetLeftInput(import_operator);

  std::shared_ptr<ExportOperatorProxy> const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(partition_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline4 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {
      .output_objects = output_objects,
      .pqp_pipeline = pipeline4,
      .columns_to_read_in_successor = {0, 1, 2, 3, 4, 5},
  };
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline5(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-5";
  const std::string successor_pipeline_id = "pipeline-7";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (lineitem): 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 l_quantity, 4 l_extendedprice, 5 l_discount.
  // Right (green parts' supply rows): 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost. Join on partkey.
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 1,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, empty_secondary_predicates,
      GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin
                                                                                : OperatorType::kHashJoin);
  join_operator->SetLeftInput(import_operator_left);
  join_operator->SetRightInput(import_operator_right);

  // Join output: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 l_quantity, 4 l_extendedprice, 5 l_discount,
  // 6 ps_partkey, 7 ps_suppkey, 8 ps_supplycost. The join key is composite (partkey AND suppkey) but secondary
  // join predicates are unsupported, so the suppkey equality is applied as a filter after the partkey join.
  const auto suppkey_predicate = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kEquals, PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(7, DataType::kInt, false, "ps_suppkey"));
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(suppkey_predicate);
  filter_operator->SetLeftInput(join_operator);

  // amount = l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
      Sub_(Mul_(PqpColumn_(4, DataType::kFloat, false, "l_extendedprice"),
                Sub_(Value_(1), PqpColumn_(5, DataType::kFloat, false, "l_discount"))),
           Mul_(PqpColumn_(8, DataType::kFloat, false, "ps_supplycost"),
                PqpColumn_(3, DataType::kFloat, false, "l_quantity"))),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

  // Output: 0 l_orderkey, 1 l_suppkey, 2 amount. This is the left side of the supplier join in pipeline 7, so it is
  // partitioned by suppkey unless that join is a broadcast join.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{1}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(projection_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(projection_operator);
  }

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline5 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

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
    pipeline5->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline5, .columns_to_read_in_successor = {0, 1, 2}};
}

// supplier ⋈ nation in a single worker (after Q5 pipeline 1): both tables are small and nation has 25 rows.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline6(
    const std::vector<ObjectReference>& supplier_input_objects,
    const std::vector<ObjectReference>& nation_input_objects, const std::string& pipeline_id,
    const std::string& successor_pipeline_id) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const auto pipeline_6_join_algorithm = GetJoinAlgorithmForPipeline(pipeline_id);
  Assert(pipeline_6_join_algorithm == JoinAlgorithm::kPartitionedHashJoin,
         "Q9 pipeline-6 hardcodes kHashJoin; only the default kPartitionedHashJoin is supported. Got: " +
             std::string(magic_enum::enum_name(pipeline_6_join_algorithm)));

  const std::string supplier_import_id = "left_import";
  // supplier columns: 0 s_suppkey, 3 s_nationkey.
  const auto supplier_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 3});
  supplier_import_operator->SetIdentity(supplier_import_id);

  const std::string nation_import_id = "right_import";
  // nation columns: 0 n_nationkey, 1 n_name.
  const auto nation_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  nation_import_operator->SetIdentity(nation_import_id);

  // Left (supplier): 0 s_suppkey, 1 s_nationkey. Right (nation): 0 n_nationkey, 1 n_name.
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 1,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, predicate,
                                                                 empty_secondary_predicates, OperatorType::kHashJoin);
  join_operator->SetLeftInput(supplier_import_operator);
  join_operator->SetRightInput(nation_import_operator);

  // Join output: 0 s_suppkey, 1 s_nationkey, 2 n_nationkey, 3 n_name.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "s_suppkey"),
      PqpColumn_(3, DataType::kString, false, "n_name"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 s_suppkey, 1 n_name. Right side of the suppkey join in pipeline 7.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(projection_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(projection_operator);
  }

  // A single fragment reads both tables whole, so exactly one output object is produced.
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kIntermediateResultsExportFormat);
  std::unordered_map<std::string, std::vector<ObjectReference>> worker_input_mappings;
  std::string supplier_input_id;
  std::string nation_input_id;
  supplier_input_id.append(pipeline_id).append("-").append(supplier_import_id);
  nation_input_id.append(pipeline_id).append("-").append(nation_import_id);
  for (const auto& supplier_input_object : supplier_input_objects) {
    worker_input_mappings[supplier_input_id].push_back(supplier_input_object);
  }
  for (const auto& nation_input_object : nation_input_objects) {
    worker_input_mappings[nation_input_id].push_back(nation_input_object);
  }
  auto pipeline6 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);
  const PipelineFragmentDefinition fragment(worker_input_mappings, output_objects[0], kIntermediateResultsExportFormat);
  pipeline6->AddFragmentDefinition(fragment);

  return {.output_objects = output_objects, .pqp_pipeline = pipeline6, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline7(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-7";
  const std::string successor_pipeline_id = "pipeline-9";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left: 0 l_orderkey, 1 l_suppkey, 2 amount. Right: 0 s_suppkey, 1 n_name. Join on suppkey.
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 1,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, empty_secondary_predicates,
      GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin
                                                                                : OperatorType::kHashJoin);
  join_operator->SetLeftInput(import_operator_left);
  join_operator->SetRightInput(import_operator_right);

  // Join output: 0 l_orderkey, 1 l_suppkey, 2 amount, 3 s_suppkey, 4 n_name.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(4, DataType::kString, false, "n_name"),
      PqpColumn_(2, DataType::kFloat, false, "amount"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 l_orderkey, 1 n_name, 2 amount. Left side of the orders join in pipeline 9, partitioned by orderkey
  // unless that join is a broadcast join.
  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(projection_operator);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(projection_operator);
  }

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline7 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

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
    pipeline7->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline7, .columns_to_read_in_successor = {0, 1, 2}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline8(
    const std::vector<ObjectReference>& input_objects) const {
  const std::string pipeline_id = "pipeline-8";
  const std::string successor_pipeline_id = "pipeline-9";

  // orders columns: 0 o_orderkey, 4 o_orderdate.
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin) {
    // The join reads the raw orders objects directly and broadcasts them; no partitioning pipeline is needed.
    return {.output_objects = input_objects, .pqp_pipeline = std::nullopt, .columns_to_read_in_successor = {0, 4}};
  }
  Assert(GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
             GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin,
         "Unhandled join algorithm for pipeline 9 of Query 9");
  const std::string left_import_id = "left_import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 4});
  import_operator->SetIdentity(left_import_id);

  auto const partition_operator = std::make_shared<PartitionOperatorProxy>(
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
      /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin);
  partition_operator->SetLeftInput(import_operator);

  std::shared_ptr<ExportOperatorProxy> const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(partition_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline8 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline8, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline9(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-9";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left: 0 l_orderkey, 1 n_name, 2 amount. Right (orders): 0 o_orderkey, 1 o_orderdate. Join on orderkey.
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

  // Join output: 0 l_orderkey, 1 n_name, 2 amount, 3 o_orderkey, 4 o_orderdate. Extract the order year (dates are
  // YYYY-MM-DD strings, so the year is a string too).
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(1, DataType::kString, false, "n_name"),
      Extract_(DatetimeComponent::kYear, PqpColumn_(4, DataType::kString, false, "o_orderdate")),
      PqpColumn_(2, DataType::kFloat, false, "amount"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Projection output: 0 nation, 1 o_year, 2 amount. Per-worker partial sums per (nation, year); pipeline 10
  // combines them. SUM over float widens to double.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(2, DataType::kFloat, false, "amount")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0, 1}, aggregates);
  aggregate_operator->SetLeftInput(projection_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(aggregate_operator);

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline9 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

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
    pipeline9->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline9, .columns_to_read_in_successor = {0, 1, 2}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ9Pipeline10(const std::vector<ObjectReference>& input_objects,
                                                                      const std::vector<ColumnId>& column_indices,
                                                                      const std::string& pipeline_id) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: 0 nation, 1 o_year, 2 partial sum (double). Combine the partial sums per (nation, year).
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(2, DataType::kDouble, false, "sum_profit")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0, 1}, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  // ORDER BY nation, o_year DESC.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{
      SortColumnDefinition(0),
      SortColumnDefinition(1, SortMode::kDescending),
  });
  sort_operator->SetLeftInput(aggregate_operator);

  const auto alias_operator = std::make_shared<AliasOperatorProxy>(
      std::vector<ColumnId>{0, 1, 2}, std::vector<std::string>{"nation", "o_year", "sum_profit"});
  alias_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(alias_operator);

  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  const auto pipeline10 =
      GeneratePipeline(pipeline_id, left_import_id, export_operator, FileFormat::kCsv, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline10, .columns_to_read_in_successor = {0, 1, 2}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ9() const {
  if (GetPlanShape() == "left_deep") {
    return GenerateQ9LeftDeep();
  }
  if (GetPlanShape() == "bushy") {
    return GenerateQ9Bushy();
  }
  Assert(GetPlanShape().empty(), "Unknown plan_shape '" + GetPlanShape() + "' for Q9 (left_deep, bushy).");
  const auto pipeline1_data = GenerateQ9Pipeline1(ListTableObjects("part", FileFormat::kParquet));
  const auto pipeline2_data = GenerateQ9Pipeline2(ListTableObjects("partsupp", FileFormat::kParquet));
  const auto pipeline3_data =
      GenerateQ9Pipeline3(pipeline2_data.output_objects, pipeline1_data.output_objects,
                          pipeline2_data.columns_to_read_in_successor, pipeline1_data.columns_to_read_in_successor);
  const auto pipeline4_data = GenerateQ9Pipeline4(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline5_data =
      GenerateQ9Pipeline5(pipeline4_data.output_objects, pipeline3_data.output_objects,
                          pipeline4_data.columns_to_read_in_successor, pipeline3_data.columns_to_read_in_successor);
  const auto pipeline6_data = GenerateQ9Pipeline6(ListTableObjects("supplier", FileFormat::kParquet),
                                                  ListTableObjects("nation", FileFormat::kParquet));
  const auto pipeline7_data =
      GenerateQ9Pipeline7(pipeline5_data.output_objects, pipeline6_data.output_objects,
                          pipeline5_data.columns_to_read_in_successor, pipeline6_data.columns_to_read_in_successor);
  const auto pipeline8_data = GenerateQ9Pipeline8(ListTableObjects("orders", FileFormat::kParquet));
  const auto pipeline9_data =
      GenerateQ9Pipeline9(pipeline7_data.output_objects, pipeline8_data.output_objects,
                          pipeline7_data.columns_to_read_in_successor, pipeline8_data.columns_to_read_in_successor);
  const auto pipeline10_data =
      GenerateQ9Pipeline10(pipeline9_data.output_objects, pipeline9_data.columns_to_read_in_successor);

  SetAsPredecessorOf(pipeline1_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline2_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline3_data.pqp_pipeline, pipeline5_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline4_data.pqp_pipeline, pipeline5_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline5_data.pqp_pipeline, pipeline7_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline6_data.pqp_pipeline, pipeline7_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline7_data.pqp_pipeline, pipeline9_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline8_data.pqp_pipeline, pipeline9_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline9_data.pqp_pipeline, pipeline10_data.pqp_pipeline);

  return FilterNonEmptyPipelines({
      pipeline1_data.pqp_pipeline,
      pipeline2_data.pqp_pipeline,
      pipeline3_data.pqp_pipeline,
      pipeline4_data.pqp_pipeline,
      pipeline5_data.pqp_pipeline,
      pipeline6_data.pqp_pipeline,
      pipeline7_data.pqp_pipeline,
      pipeline8_data.pqp_pipeline,
      pipeline9_data.pqp_pipeline,
      pipeline10_data.pqp_pipeline,
  });
}

// The shape variants initialize only the fields of ScanSpec / JoinSpec they need; the others keep their defaults.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wmissing-designated-field-initializers"

/**
 * Q9, left-deep shape: lineitem x part(green) x partsupp x supplier x nation x orders as a chain of five join
 * stages (pipelines 3, 5, 7, 9, 11), each preceded by the scan of the next table. Same result as the default plan.
 */
std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ9LeftDeep() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // part: 0 p_partkey, 1 p_name -> {p_partkey}
  const auto part = GenerateScan({
      .pipeline_id = "pipeline-1",
      .successor_pipeline_id = "pipeline-3",
      .input_objects = ListTableObjects("part", FileFormat::kParquet),
      .column_ids = {0, 1},
      .filter = Like_(PqpColumn_(1, DataType::kString, false, "p_name"), Value_("%green%")),
      .projection = {PqpColumn_(0, DataType::kInt, false, "p_partkey")},
      .partition_column = 0,
  });
  // lineitem: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 l_quantity, 4 l_extendedprice, 5 l_discount
  const auto lineitem = GenerateScan({
      .pipeline_id = "pipeline-2",
      .successor_pipeline_id = "pipeline-3",
      .input_objects = ListTableObjects("lineitem", FileFormat::kParquet),
      .column_ids = {0, 1, 2, 4, 5, 6},
      .partition_column = 1,
  });
  // lineitem x part on partkey -> the six lineitem columns
  const auto join_part = GenerateJoin({
      .pipeline_id = "pipeline-3",
      .successor_pipeline_id = "pipeline-5",
      .left_objects = lineitem.output_objects,
      .right_objects = part.output_objects,
      .left_columns = lineitem.columns_to_read_in_successor,
      .right_columns = part.columns_to_read_in_successor,
      .left_key = 1,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
              PqpColumn_(1, DataType::kInt, false, "l_partkey"),
              PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(3, DataType::kFloat, false, "l_quantity"),
              PqpColumn_(4, DataType::kFloat, false, "l_extendedprice"),
              PqpColumn_(5, DataType::kFloat, false, "l_discount"),
          },
      .partition_column = 1,
  });
  // partsupp: 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost
  const auto partsupp = GenerateScan({
      .pipeline_id = "pipeline-4",
      .successor_pipeline_id = "pipeline-5",
      .input_objects = ListTableObjects("partsupp", FileFormat::kParquet),
      .column_ids = {0, 1, 3},
      .partition_column = 0,
  });
  // (lineitem x part) x partsupp on partkey, suppkey equality as a filter -> 0 l_orderkey, 1 l_suppkey, 2 amount
  const auto join_partsupp = GenerateJoin({
      .pipeline_id = "pipeline-5",
      .successor_pipeline_id = "pipeline-7",
      .left_objects = join_part.output_objects,
      .right_objects = partsupp.output_objects,
      .left_columns = join_part.columns_to_read_in_successor,
      .right_columns = partsupp.columns_to_read_in_successor,
      .left_key = 1,
      .right_key = 0,
      .post_join_filter = std::make_shared<BinaryPredicateExpression>(
          PredicateCondition::kEquals, PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
          PqpColumn_(7, DataType::kInt, false, "ps_suppkey")),
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
              PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
              Sub_(Mul_(PqpColumn_(4, DataType::kFloat, false, "l_extendedprice"),
                        Sub_(Value_(1), PqpColumn_(5, DataType::kFloat, false, "l_discount"))),
                   Mul_(PqpColumn_(8, DataType::kFloat, false, "ps_supplycost"),
                        PqpColumn_(3, DataType::kFloat, false, "l_quantity"))),
          },
      .partition_column = 1,
  });
  // supplier: 0 s_suppkey, 1 s_nationkey
  const auto supplier = GenerateScan({
      .pipeline_id = "pipeline-6",
      .successor_pipeline_id = "pipeline-7",
      .input_objects = ListTableObjects("supplier", FileFormat::kParquet),
      .column_ids = {0, 3},
      .partition_column = 0,
  });
  // x supplier on suppkey -> 0 l_orderkey, 1 s_nationkey, 2 amount
  const auto join_supplier = GenerateJoin({
      .pipeline_id = "pipeline-7",
      .successor_pipeline_id = "pipeline-9",
      .left_objects = join_partsupp.output_objects,
      .right_objects = supplier.output_objects,
      .left_columns = join_partsupp.columns_to_read_in_successor,
      .right_columns = supplier.columns_to_read_in_successor,
      .left_key = 1,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
              PqpColumn_(4, DataType::kInt, false, "s_nationkey"),
              PqpColumn_(2, DataType::kFloat, false, "amount"),
          },
      .partition_column = 1,
  });
  // nation: 0 n_nationkey, 1 n_name
  const auto nation = GenerateScan({
      .pipeline_id = "pipeline-8",
      .successor_pipeline_id = "pipeline-9",
      .input_objects = ListTableObjects("nation", FileFormat::kParquet),
      .column_ids = {0, 1},
      .partition_column = 0,
  });
  // x nation on nationkey -> 0 l_orderkey, 1 n_name, 2 amount
  const auto join_nation = GenerateJoin({
      .pipeline_id = "pipeline-9",
      .successor_pipeline_id = "pipeline-11",
      .left_objects = join_supplier.output_objects,
      .right_objects = nation.output_objects,
      .left_columns = join_supplier.columns_to_read_in_successor,
      .right_columns = nation.columns_to_read_in_successor,
      .left_key = 1,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
              PqpColumn_(4, DataType::kString, false, "n_name"),
              PqpColumn_(2, DataType::kFloat, false, "amount"),
          },
      .partition_column = 0,
  });
  // orders: 0 o_orderkey, 1 o_orderdate
  const auto orders = GenerateScan({
      .pipeline_id = "pipeline-10",
      .successor_pipeline_id = "pipeline-11",
      .input_objects = ListTableObjects("orders", FileFormat::kParquet),
      .column_ids = {0, 4},
      .partition_column = 0,
  });
  // x orders on orderkey -> (nation, o_year, amount), partial sums per (nation, year)
  const auto join_orders = GenerateJoin({
      .pipeline_id = "pipeline-11",
      .successor_pipeline_id = "",
      .left_objects = join_nation.output_objects,
      .right_objects = orders.output_objects,
      .left_columns = join_nation.columns_to_read_in_successor,
      .right_columns = orders.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(1, DataType::kString, false, "n_name"),
              Extract_(DatetimeComponent::kYear, PqpColumn_(4, DataType::kString, false, "o_orderdate")),
              PqpColumn_(2, DataType::kFloat, false, "amount"),
          },
      .group_by = {0, 1},
      .aggregates = {Sum_(PqpColumn_(2, DataType::kFloat, false, "amount"))},
  });
  const auto final_pipeline =
      GenerateQ9Pipeline10(join_orders.output_objects, join_orders.columns_to_read_in_successor, "pipeline-12");

  SetAsPredecessorOf(part.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(lineitem.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(join_part.pqp_pipeline, join_partsupp.pqp_pipeline);
  SetAsPredecessorOf(partsupp.pqp_pipeline, join_partsupp.pqp_pipeline);
  SetAsPredecessorOf(join_partsupp.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(supplier.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(join_supplier.pqp_pipeline, join_nation.pqp_pipeline);
  SetAsPredecessorOf(nation.pqp_pipeline, join_nation.pqp_pipeline);
  SetAsPredecessorOf(join_nation.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(join_orders.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      part.pqp_pipeline,
      lineitem.pqp_pipeline,
      join_part.pqp_pipeline,
      partsupp.pqp_pipeline,
      join_partsupp.pqp_pipeline,
      supplier.pqp_pipeline,
      join_supplier.pqp_pipeline,
      nation.pqp_pipeline,
      join_nation.pqp_pipeline,
      orders.pqp_pipeline,
      join_orders.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

/**
 * Q9, bushy shape: (lineitem x orders) and (partsupp x part(green) x (supplier x nation)) are built independently
 * (pipelines 3 and 8) and joined last (pipeline 9). Same result as the default plan.
 */
std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ9Bushy() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // Branch A: lineitem x orders on orderkey.
  const auto lineitem = GenerateScan({
      .pipeline_id = "pipeline-1",
      .successor_pipeline_id = "pipeline-3",
      .input_objects = ListTableObjects("lineitem", FileFormat::kParquet),
      .column_ids = {0, 1, 2, 4, 5, 6},
      .partition_column = 0,
  });
  const auto orders = GenerateScan({
      .pipeline_id = "pipeline-2",
      .successor_pipeline_id = "pipeline-3",
      .input_objects = ListTableObjects("orders", FileFormat::kParquet),
      .column_ids = {0, 4},
      .partition_column = 0,
  });
  // Left: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 l_quantity, 4 l_extendedprice, 5 l_discount; right: 6 o_orderkey,
  // 7 o_orderdate -> 0 l_partkey, 1 l_suppkey, 2 l_quantity, 3 l_extendedprice, 4 l_discount, 5 o_year
  const auto join_orders = GenerateJoin({
      .pipeline_id = "pipeline-3",
      .successor_pipeline_id = "pipeline-9",
      .left_objects = lineitem.output_objects,
      .right_objects = orders.output_objects,
      .left_columns = lineitem.columns_to_read_in_successor,
      .right_columns = orders.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(1, DataType::kInt, false, "l_partkey"),
              PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(3, DataType::kFloat, false, "l_quantity"),
              PqpColumn_(4, DataType::kFloat, false, "l_extendedprice"),
              PqpColumn_(5, DataType::kFloat, false, "l_discount"),
              Extract_(DatetimeComponent::kYear, PqpColumn_(7, DataType::kString, false, "o_orderdate")),
          },
      .partition_column = 0,
  });
  // Branch B: partsupp x part(green) x (supplier x nation).
  const auto part = GenerateScan({
      .pipeline_id = "pipeline-4",
      .successor_pipeline_id = "pipeline-6",
      .input_objects = ListTableObjects("part", FileFormat::kParquet),
      .column_ids = {0, 1},
      .filter = Like_(PqpColumn_(1, DataType::kString, false, "p_name"), Value_("%green%")),
      .projection = {PqpColumn_(0, DataType::kInt, false, "p_partkey")},
      .partition_column = 0,
  });
  const auto partsupp = GenerateScan({
      .pipeline_id = "pipeline-5",
      .successor_pipeline_id = "pipeline-6",
      .input_objects = ListTableObjects("partsupp", FileFormat::kParquet),
      .column_ids = {0, 1, 3},
      .partition_column = 0,
  });
  // partsupp x part on partkey -> 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost
  const auto join_part = GenerateJoin({
      .pipeline_id = "pipeline-6",
      .successor_pipeline_id = "pipeline-8",
      .left_objects = partsupp.output_objects,
      .right_objects = part.output_objects,
      .left_columns = partsupp.columns_to_read_in_successor,
      .right_columns = part.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
              PqpColumn_(1, DataType::kInt, false, "ps_suppkey"),
              PqpColumn_(2, DataType::kFloat, false, "ps_supplycost"),
          },
      .partition_column = 1,
  });
  // supplier x nation (single worker) -> 0 s_suppkey, 1 n_name, partitioned by suppkey for pipeline 8
  const auto supplier_nation =
      GenerateQ9Pipeline6(ListTableObjects("supplier", FileFormat::kParquet),
                          ListTableObjects("nation", FileFormat::kParquet), "pipeline-7", "pipeline-8");
  // x (supplier x nation) on suppkey -> 0 ps_partkey, 1 ps_suppkey, 2 ps_supplycost, 3 n_name
  const auto join_supplier = GenerateJoin({
      .pipeline_id = "pipeline-8",
      .successor_pipeline_id = "pipeline-9",
      .left_objects = join_part.output_objects,
      .right_objects = supplier_nation.output_objects,
      .left_columns = join_part.columns_to_read_in_successor,
      .right_columns = supplier_nation.columns_to_read_in_successor,
      .left_key = 1,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "ps_partkey"),
              PqpColumn_(1, DataType::kInt, false, "ps_suppkey"),
              PqpColumn_(2, DataType::kFloat, false, "ps_supplycost"),
              PqpColumn_(4, DataType::kString, false, "n_name"),
          },
      .partition_column = 0,
  });
  // Branch A x branch B on partkey, suppkey equality as a filter -> (nation, o_year, amount), partial sums.
  // Left: 0 l_partkey, 1 l_suppkey, 2 l_quantity, 3 l_extendedprice, 4 l_discount, 5 o_year; right: 6 ps_partkey,
  // 7 ps_suppkey, 8 ps_supplycost, 9 n_name.
  const auto join_final = GenerateJoin({
      .pipeline_id = "pipeline-9",
      .successor_pipeline_id = "",
      .left_objects = join_orders.output_objects,
      .right_objects = join_supplier.output_objects,
      .left_columns = join_orders.columns_to_read_in_successor,
      .right_columns = join_supplier.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .post_join_filter = std::make_shared<BinaryPredicateExpression>(
          PredicateCondition::kEquals, PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
          PqpColumn_(7, DataType::kInt, false, "ps_suppkey")),
      .projection =
          {
              PqpColumn_(9, DataType::kString, false, "n_name"),
              PqpColumn_(5, DataType::kString, false, "o_year"),  // Extract_ yields kString
              Sub_(Mul_(PqpColumn_(3, DataType::kFloat, false, "l_extendedprice"),
                        Sub_(Value_(1), PqpColumn_(4, DataType::kFloat, false, "l_discount"))),
                   Mul_(PqpColumn_(8, DataType::kFloat, false, "ps_supplycost"),
                        PqpColumn_(2, DataType::kFloat, false, "l_quantity"))),
          },
      .group_by = {0, 1},
      .aggregates = {Sum_(PqpColumn_(2, DataType::kFloat, false, "amount"))},
  });
  const auto final_pipeline =
      GenerateQ9Pipeline10(join_final.output_objects, join_final.columns_to_read_in_successor, "pipeline-10");

  SetAsPredecessorOf(lineitem.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(part.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(partsupp.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(join_part.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(supplier_nation.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(join_orders.pqp_pipeline, join_final.pqp_pipeline);
  SetAsPredecessorOf(join_supplier.pqp_pipeline, join_final.pqp_pipeline);
  SetAsPredecessorOf(join_final.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      lineitem.pqp_pipeline,
      orders.pqp_pipeline,
      join_orders.pqp_pipeline,
      part.pqp_pipeline,
      partsupp.pqp_pipeline,
      join_part.pqp_pipeline,
      supplier_nation.pqp_pipeline,
      join_supplier.pqp_pipeline,
      join_final.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

#pragma clang diagnostic pop

}  // namespace skyrise
