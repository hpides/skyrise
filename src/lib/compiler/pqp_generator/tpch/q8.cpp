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
 * TPC-H Q8 (national market share):
 *   SELECT o_year, SUM(CASE WHEN nation = 'BRAZIL' THEN volume ELSE 0 END) / SUM(volume) AS mkt_share FROM (
 *     SELECT EXTRACT(YEAR FROM o_orderdate) AS o_year, l_extendedprice * (1 - l_discount) AS volume,
 *            n2.n_name AS nation
 *     FROM part, supplier, lineitem, orders, customer, nation n1, nation n2, region
 *     WHERE p_partkey = l_partkey AND s_suppkey = l_suppkey AND l_orderkey = o_orderkey AND o_custkey = c_custkey
 *       AND c_nationkey = n1.n_nationkey AND n1.n_regionkey = r_regionkey AND r_name = 'AMERICA'
 *       AND s_nationkey = n2.n_nationkey AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
 *       AND p_type = 'ECONOMY ANODIZED STEEL') AS all_nations
 *   GROUP BY o_year ORDER BY o_year
 *
 * Eight tables, seven joins. The most selective predicate is on part (one of 150 types), so lineitem is joined with
 * the filtered part first (pipelines 1-3, ~0.7% of lineitem survive). Customers of the AMERICA region are found in
 * one pipeline over customer, nation, and region (4), joined with the date-filtered orders (5-6), and that with the
 * lineitem side on orderkey (7). The supplier nation comes last (8-9), where the CASE and the partial sums are
 * formed; pipeline 10 combines, divides, and sorts.
 */
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // part columns: 0 p_partkey, 4 p_type.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 4});
  import_operator->SetIdentity(left_import_id);

  const auto filter_operator = std::make_shared<FilterOperatorProxy>(
      Equals_(PqpColumn_(1, DataType::kString, false, "p_type"), Value_("ECONOMY ANODIZED STEEL")));
  filter_operator->SetLeftInput(import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "p_partkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

  // Output: 0 p_partkey. Right side of the partkey join in pipeline 3.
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

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // lineitem columns: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 5 l_extendedprice, 6 l_discount.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2, 5, 6});
  import_operator->SetIdentity(left_import_id);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(1, DataType::kInt, false, "l_partkey"),
      PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
      Mul_(PqpColumn_(3, DataType::kFloat, false, "l_extendedprice"),
           Sub_(Value_(1), PqpColumn_(4, DataType::kFloat, false, "l_discount"))),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(import_operator);

  // Output: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 volume. Left side of the partkey join in pipeline 3.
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
  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline2 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline3(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-3";
  const std::string successor_pipeline_id = "pipeline-7";

  // Left (lineitem): 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 volume. Right (filtered part): 0 p_partkey.
  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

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

  // Join output: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 volume, 4 p_partkey.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(3, DataType::kFloat, false, "volume"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 l_orderkey, 1 l_suppkey, 2 volume. Left side of the orderkey join in pipeline 7.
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

// Customers of the AMERICA region: customer is split by file; nation and region are broadcast.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline4(
    const std::vector<ObjectReference>& customer_input_objects,
    const std::vector<ObjectReference>& nation_input_objects, const std::vector<ObjectReference>& region_input_objects,
    const std::string& pipeline_id, const std::string& successor_pipeline_id) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const auto pipeline_4_join_algorithm = GetJoinAlgorithmForPipeline(pipeline_id);
  Assert(pipeline_4_join_algorithm == JoinAlgorithm::kPartitionedHashJoin,
         "Q8 pipeline-4 hardcodes kHashJoin with nation and region broadcast; only the default "
         "kPartitionedHashJoin is supported. Got: " +
             std::string(magic_enum::enum_name(pipeline_4_join_algorithm)));

  const std::string region_import_id = "region_import";
  // region columns: 0 r_regionkey, 1 r_name.
  const auto region_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  region_import_operator->SetIdentity(region_import_id);
  const auto region_filter_operator = std::make_shared<FilterOperatorProxy>(
      Equals_(PqpColumn_(1, DataType::kString, false, "r_name"), Value_("AMERICA")));
  region_filter_operator->SetLeftInput(region_import_operator);

  const std::string nation_import_id = "right_import";
  // nation columns: 0 n_nationkey, 2 n_regionkey.
  const auto nation_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 2});
  nation_import_operator->SetIdentity(nation_import_id);

  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;

  // nation ⋈ region on regionkey. Left (nation): 0 n_nationkey, 1 n_regionkey. Right (region): 0 r_regionkey,
  // 1 r_name.
  const auto region_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 1,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto region_join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, region_predicate, empty_secondary_predicates, OperatorType::kHashJoin);
  region_join_operator->SetLeftInput(nation_import_operator);
  region_join_operator->SetRightInput(region_filter_operator);

  const std::string customer_import_id = "left_import";
  // customer columns: 0 c_custkey, 3 c_nationkey.
  const auto customer_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 3});
  customer_import_operator->SetIdentity(customer_import_id);

  // customer ⋈ (nation ⋈ region) on nationkey. Right: 0 n_nationkey, 1 n_regionkey, 2 r_regionkey, 3 r_name.
  const auto nation_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 1,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto nation_join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, nation_predicate, empty_secondary_predicates, OperatorType::kHashJoin);
  nation_join_operator->SetLeftInput(customer_import_operator);
  nation_join_operator->SetRightInput(region_join_operator);

  // Join output: 0 c_custkey, 1 c_nationkey, 2 n_nationkey, 3 n_regionkey, 4 r_regionkey, 5 r_name.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "c_custkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(nation_join_operator);

  // Output: 0 c_custkey. Right side of the custkey join in pipeline 6.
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
  const auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline4 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string customer_input_id;
  customer_input_id.append(pipeline_id).append("-").append(customer_import_id);
  std::string nation_input_id;
  nation_input_id.append(pipeline_id).append("-").append(nation_import_id);
  std::string region_input_id;
  region_input_id.append(pipeline_id).append("-").append(region_import_id);

  pqp_utils::PipelineInput const customer_input(
      customer_input_id, pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead, customer_input_objects);
  pqp_utils::PipelineInput const nation_input(
      nation_input_id, pqp_utils::PipelineInput::InputShareType::kBroadcastedRead, nation_input_objects);
  pqp_utils::PipelineInput const region_input(
      region_input_id, pqp_utils::PipelineInput::InputShareType::kBroadcastedRead, region_input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({customer_input, nation_input, region_input}, worker_count);

  for (size_t i = 0; i < worker_count; ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline4->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline4, .columns_to_read_in_successor = {0}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline5(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-5";
  const std::string successor_pipeline_id = "pipeline-6";

  const std::string left_import_id = "left_import";
  // orders columns: 0 o_orderkey, 1 o_custkey, 4 o_orderdate.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 4});
  import_operator->SetIdentity(left_import_id);

  // o_orderdate BETWEEN '1995-01-01' AND '1996-12-31' (inclusive).
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(std::make_shared<BetweenExpression>(
      PredicateCondition::kBetweenInclusive, PqpColumn_(2, DataType::kString, false, "o_orderdate"),
      Value_("1995-01-01"), Value_("1996-12-31")));
  filter_operator->SetLeftInput(import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
      PqpColumn_(1, DataType::kInt, false, "o_custkey"),
      Extract_(DatetimeComponent::kYear, PqpColumn_(2, DataType::kString, false, "o_orderdate")),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

  // Output: 0 o_orderkey, 1 o_custkey, 2 o_year. Left side of the custkey join in pipeline 6.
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
  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline5 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline5, .columns_to_read_in_successor = {0, 1, 2}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline6(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-6";
  const std::string successor_pipeline_id = "pipeline-7";

  // Left (orders): 0 o_orderkey, 1 o_custkey, 2 o_year. Right (AMERICA customers): 0 c_custkey. Join on custkey.
  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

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

  // Join output: 0 o_orderkey, 1 o_custkey, 2 o_year, 3 c_custkey.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
      PqpColumn_(2, DataType::kString, false, "o_year"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 o_orderkey, 1 o_year. Right side of the orderkey join in pipeline 7.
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

  auto pipeline6 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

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
    pipeline6->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline6, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline7(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-7";
  const std::string successor_pipeline_id = "pipeline-9";

  // Left (lineitem ⋈ part): 0 l_orderkey, 1 l_suppkey, 2 volume. Right (orders ⋈ customer): 0 o_orderkey, 1 o_year.
  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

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

  // Join output: 0 l_orderkey, 1 l_suppkey, 2 volume, 3 o_orderkey, 4 o_year.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
      PqpColumn_(2, DataType::kFloat, false, "volume"),
      PqpColumn_(4, DataType::kString, false, "o_year"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 l_suppkey, 1 volume, 2 o_year. Left side of the suppkey join in pipeline 9.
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

// supplier ⋈ nation on a single worker; both tables are small.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline8(
    const std::vector<ObjectReference>& supplier_input_objects,
    const std::vector<ObjectReference>& nation_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-8";
  const std::string successor_pipeline_id = "pipeline-9";

  const auto pipeline_8_join_algorithm = GetJoinAlgorithmForPipeline(pipeline_id);
  Assert(pipeline_8_join_algorithm == JoinAlgorithm::kPartitionedHashJoin,
         "Q8 pipeline-8 hardcodes kHashJoin; only the default kPartitionedHashJoin is supported. Got: " +
             std::string(magic_enum::enum_name(pipeline_8_join_algorithm)));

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
      PqpColumn_(3, DataType::kString, false, "nation"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Output: 0 s_suppkey, 1 nation. Right side of the suppkey join in pipeline 9.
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
  auto pipeline8 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);
  const PipelineFragmentDefinition fragment(worker_input_mappings, output_objects[0], kIntermediateResultsExportFormat);
  pipeline8->AddFragmentDefinition(fragment);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline8, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline9(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-9";

  // Left: 0 l_suppkey, 1 volume, 2 o_year. Right (supplier ⋈ nation): 0 s_suppkey, 1 nation. Join on suppkey.
  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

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

  // Join output: 0 l_suppkey, 1 volume, 2 o_year, 3 s_suppkey, 4 nation. The CASE keeps the volume of Brazilian
  // suppliers and zero otherwise, so that both sums of the market share are partial sums per year.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(2, DataType::kString, false, "o_year"),
      PqpColumn_(1, DataType::kFloat, false, "volume"),
      Case_(Equals_(PqpColumn_(4, DataType::kString, false, "nation"), Value_("BRAZIL")),
            PqpColumn_(1, DataType::kFloat, false, "volume"), Value_(0.0f)),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Partial sums per year; pipeline 10 combines them. SUM over float widens to double.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(1, DataType::kFloat, false, "volume")),
      Sum_(PqpColumn_(2, DataType::kFloat, false, "brazil_volume")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0}, aggregates);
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

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ8Pipeline10(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: 0 o_year, 1 sum_volume (partial), 2 sum_brazil_volume (partial). Combine per year, divide, sort.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(1, DataType::kDouble, false, "sum_volume")),
      Sum_(PqpColumn_(2, DataType::kDouble, false, "sum_brazil_volume")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0}, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  // Aggregate output: 0 o_year, 1 sum_volume, 2 sum_brazil_volume.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kString, false, "o_year"),
      Div_(PqpColumn_(2, DataType::kDouble, false, "sum_brazil_volume"),
           PqpColumn_(1, DataType::kDouble, false, "sum_volume")),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(aggregate_operator);

  const auto sort_operator =
      std::make_shared<SortOperatorProxy>(std::vector<SortColumnDefinition>{SortColumnDefinition(0)});
  sort_operator->SetLeftInput(projection_operator);

  const auto alias_operator = std::make_shared<AliasOperatorProxy>(std::vector<ColumnId>{0, 1},
                                                                   std::vector<std::string>{"o_year", "mkt_share"});
  alias_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-10";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  const auto pipeline10 =
      GeneratePipeline(pipeline_id, left_import_id, export_operator, FileFormat::kCsv, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline10, .columns_to_read_in_successor = {0, 1}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ8() const {
  if (GetPlanShape() == "left_deep") {
    return GenerateQ8LeftDeep();
  }
  if (GetPlanShape() == "orders_first") {
    return GenerateQ8OrdersFirst();
  }
  Assert(GetPlanShape().empty(), "Unknown plan_shape '" + GetPlanShape() + "' for Q8 (left_deep, orders_first).");
  const auto nation_objects = ListTableObjects("nation", FileFormat::kParquet);
  const auto pipeline1_data = GenerateQ8Pipeline1(ListTableObjects("part", FileFormat::kParquet));
  const auto pipeline2_data = GenerateQ8Pipeline2(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline3_data =
      GenerateQ8Pipeline3(pipeline2_data.output_objects, pipeline1_data.output_objects,
                          pipeline2_data.columns_to_read_in_successor, pipeline1_data.columns_to_read_in_successor);
  const auto pipeline4_data =
      GenerateQ8Pipeline4(ListTableObjects("customer", FileFormat::kParquet), nation_objects,
                          ListTableObjects("region", FileFormat::kParquet), "pipeline-4", "pipeline-6");
  const auto pipeline5_data = GenerateQ8Pipeline5(ListTableObjects("orders", FileFormat::kParquet));
  const auto pipeline6_data =
      GenerateQ8Pipeline6(pipeline5_data.output_objects, pipeline4_data.output_objects,
                          pipeline5_data.columns_to_read_in_successor, pipeline4_data.columns_to_read_in_successor);
  const auto pipeline7_data =
      GenerateQ8Pipeline7(pipeline3_data.output_objects, pipeline6_data.output_objects,
                          pipeline3_data.columns_to_read_in_successor, pipeline6_data.columns_to_read_in_successor);
  const auto pipeline8_data = GenerateQ8Pipeline8(ListTableObjects("supplier", FileFormat::kParquet), nation_objects);
  const auto pipeline9_data =
      GenerateQ8Pipeline9(pipeline7_data.output_objects, pipeline8_data.output_objects,
                          pipeline7_data.columns_to_read_in_successor, pipeline8_data.columns_to_read_in_successor);
  const auto pipeline10_data =
      GenerateQ8Pipeline10(pipeline9_data.output_objects, pipeline9_data.columns_to_read_in_successor);

  SetAsPredecessorOf(pipeline1_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline2_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline4_data.pqp_pipeline, pipeline6_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline5_data.pqp_pipeline, pipeline6_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline3_data.pqp_pipeline, pipeline7_data.pqp_pipeline);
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
 * Q8, left-deep shape with the most selective join first: lineitem x part(ECONOMY ANODIZED STEEL) x orders(1995-96)
 * x customer(AMERICA) x (supplier x nation). The default plan is bushy: (lineitem x part) x (orders x customer).
 */
std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ8LeftDeep() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const auto nation_objects = ListTableObjects("nation", FileFormat::kParquet);
  // Pipelines 1-2 as in the default plan: part(filtered) -> 0 p_partkey; lineitem -> 0 l_orderkey, 1 l_partkey,
  // 2 l_suppkey, 3 volume; both partitioned by partkey for pipeline 3.
  const auto part = GenerateQ8Pipeline1(ListTableObjects("part", FileFormat::kParquet));
  const auto lineitem = GenerateQ8Pipeline2(ListTableObjects("lineitem", FileFormat::kParquet));
  // -> 0 l_orderkey, 1 l_suppkey, 2 volume, partitioned by orderkey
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
              PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(3, DataType::kFloat, false, "volume"),
          },
      .partition_column = 0,
  });
  // orders(1995-96) -> 0 o_orderkey, 1 o_custkey, 2 o_year, partitioned by orderkey
  const auto orders = GenerateScan({
      .pipeline_id = "pipeline-4",
      .successor_pipeline_id = "pipeline-5",
      .input_objects = ListTableObjects("orders", FileFormat::kParquet),
      .column_ids = {0, 1, 4},
      .filter = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenInclusive,
                                                    PqpColumn_(2, DataType::kString, false, "o_orderdate"),
                                                    Value_("1995-01-01"), Value_("1996-12-31")),
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
              PqpColumn_(1, DataType::kInt, false, "o_custkey"),
              Extract_(DatetimeComponent::kYear, PqpColumn_(2, DataType::kString, false, "o_orderdate")),
          },
      .partition_column = 0,
  });
  // Left: 0 l_orderkey, 1 l_suppkey, 2 volume; right: 3 o_orderkey, 4 o_custkey, 5 o_year
  // -> 0 l_suppkey, 1 volume, 2 o_custkey, 3 o_year, partitioned by custkey
  const auto join_orders = GenerateJoin({
      .pipeline_id = "pipeline-5",
      .successor_pipeline_id = "pipeline-7",
      .left_objects = join_part.output_objects,
      .right_objects = orders.output_objects,
      .left_columns = join_part.columns_to_read_in_successor,
      .right_columns = orders.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(2, DataType::kFloat, false, "volume"),
              PqpColumn_(4, DataType::kInt, false, "o_custkey"),
              PqpColumn_(5, DataType::kString, false, "o_year"),
          },
      .partition_column = 2,
  });
  // AMERICA customers -> 0 c_custkey, partitioned by custkey
  const auto customer =
      GenerateQ8Pipeline4(ListTableObjects("customer", FileFormat::kParquet), nation_objects,
                          ListTableObjects("region", FileFormat::kParquet), "pipeline-6", "pipeline-7");
  // Left: 0 l_suppkey, 1 volume, 2 o_custkey, 3 o_year; right: 4 c_custkey -> 0 l_suppkey, 1 volume, 2 o_year,
  // partitioned by suppkey for the default pipeline 9
  const auto join_customer = GenerateJoin({
      .pipeline_id = "pipeline-7",
      .successor_pipeline_id = "pipeline-9",
      .left_objects = join_orders.output_objects,
      .right_objects = customer.output_objects,
      .left_columns = join_orders.columns_to_read_in_successor,
      .right_columns = customer.columns_to_read_in_successor,
      .left_key = 2,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(1, DataType::kFloat, false, "volume"),
              PqpColumn_(3, DataType::kString, false, "o_year"),
          },
      .partition_column = 0,
  });
  // Pipelines 8-10 as in the default plan.
  const auto supplier_nation = GenerateQ8Pipeline8(ListTableObjects("supplier", FileFormat::kParquet), nation_objects);
  const auto join_supplier =
      GenerateQ8Pipeline9(join_customer.output_objects, supplier_nation.output_objects,
                          join_customer.columns_to_read_in_successor, supplier_nation.columns_to_read_in_successor);
  const auto final_pipeline =
      GenerateQ8Pipeline10(join_supplier.output_objects, join_supplier.columns_to_read_in_successor);
  SetAsPredecessorOf(part.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(lineitem.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(join_part.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(join_orders.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(customer.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(join_customer.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(supplier_nation.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(join_supplier.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      part.pqp_pipeline,
      lineitem.pqp_pipeline,
      join_part.pqp_pipeline,
      orders.pqp_pipeline,
      join_orders.pqp_pipeline,
      customer.pqp_pipeline,
      join_customer.pqp_pipeline,
      supplier_nation.pqp_pipeline,
      join_supplier.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

/**
 * Q8, left-deep shape with late reduction: lineitem x orders(1995-96) x customer(AMERICA) x part(ECONOMY ANODIZED
 * STEEL) x (supplier x nation). The selective part filter is applied last.
 */
std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ8OrdersFirst() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const auto nation_objects = ListTableObjects("nation", FileFormat::kParquet);
  // orders(1995-96) -> 0 o_orderkey, 1 o_custkey, 2 o_year, partitioned by orderkey
  const auto orders = GenerateScan({
      .pipeline_id = "pipeline-1",
      .successor_pipeline_id = "pipeline-3",
      .input_objects = ListTableObjects("orders", FileFormat::kParquet),
      .column_ids = {0, 1, 4},
      .filter = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenInclusive,
                                                    PqpColumn_(2, DataType::kString, false, "o_orderdate"),
                                                    Value_("1995-01-01"), Value_("1996-12-31")),
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
              PqpColumn_(1, DataType::kInt, false, "o_custkey"),
              Extract_(DatetimeComponent::kYear, PqpColumn_(2, DataType::kString, false, "o_orderdate")),
          },
      .partition_column = 0,
  });
  // lineitem -> 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 volume, partitioned by orderkey
  const auto lineitem = GenerateScan({
      .pipeline_id = "pipeline-2",
      .successor_pipeline_id = "pipeline-3",
      .input_objects = ListTableObjects("lineitem", FileFormat::kParquet),
      .column_ids = {0, 1, 2, 5, 6},
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
              PqpColumn_(1, DataType::kInt, false, "l_partkey"),
              PqpColumn_(2, DataType::kInt, false, "l_suppkey"),
              Mul_(PqpColumn_(3, DataType::kFloat, false, "l_extendedprice"),
                   Sub_(Value_(1), PqpColumn_(4, DataType::kFloat, false, "l_discount"))),
          },
      .partition_column = 0,
  });
  // Left: 0 l_orderkey, 1 l_partkey, 2 l_suppkey, 3 volume; right: 4 o_orderkey, 5 o_custkey, 6 o_year
  // -> 0 l_partkey, 1 l_suppkey, 2 volume, 3 o_custkey, 4 o_year, partitioned by custkey
  const auto join_orders = GenerateJoin({
      .pipeline_id = "pipeline-3",
      .successor_pipeline_id = "pipeline-5",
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
              PqpColumn_(3, DataType::kFloat, false, "volume"),
              PqpColumn_(5, DataType::kInt, false, "o_custkey"),
              PqpColumn_(6, DataType::kString, false, "o_year"),
          },
      .partition_column = 3,
  });
  // AMERICA customers -> 0 c_custkey, partitioned by custkey
  const auto customer =
      GenerateQ8Pipeline4(ListTableObjects("customer", FileFormat::kParquet), nation_objects,
                          ListTableObjects("region", FileFormat::kParquet), "pipeline-4", "pipeline-5");
  // Left: 0 l_partkey, 1 l_suppkey, 2 volume, 3 o_custkey, 4 o_year; right: 5 c_custkey
  // -> 0 l_partkey, 1 l_suppkey, 2 volume, 3 o_year, partitioned by partkey
  const auto join_customer = GenerateJoin({
      .pipeline_id = "pipeline-5",
      .successor_pipeline_id = "pipeline-7",
      .left_objects = join_orders.output_objects,
      .right_objects = customer.output_objects,
      .left_columns = join_orders.columns_to_read_in_successor,
      .right_columns = customer.columns_to_read_in_successor,
      .left_key = 3,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_partkey"),
              PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(2, DataType::kFloat, false, "volume"),
              PqpColumn_(4, DataType::kString, false, "o_year"),
          },
      .partition_column = 0,
  });
  // part(ECONOMY ANODIZED STEEL) -> 0 p_partkey, partitioned by partkey
  const auto part = GenerateScan({
      .pipeline_id = "pipeline-6",
      .successor_pipeline_id = "pipeline-7",
      .input_objects = ListTableObjects("part", FileFormat::kParquet),
      .column_ids = {0, 4},
      .filter = Equals_(PqpColumn_(1, DataType::kString, false, "p_type"), Value_("ECONOMY ANODIZED STEEL")),
      .projection = {PqpColumn_(0, DataType::kInt, false, "p_partkey")},
      .partition_column = 0,
  });
  // Left: 0 l_partkey, 1 l_suppkey, 2 volume, 3 o_year; right: 4 p_partkey -> 0 l_suppkey, 1 volume, 2 o_year,
  // partitioned by suppkey for the default pipeline 9
  const auto join_part = GenerateJoin({
      .pipeline_id = "pipeline-7",
      .successor_pipeline_id = "pipeline-9",
      .left_objects = join_customer.output_objects,
      .right_objects = part.output_objects,
      .left_columns = join_customer.columns_to_read_in_successor,
      .right_columns = part.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(2, DataType::kFloat, false, "volume"),
              PqpColumn_(3, DataType::kString, false, "o_year"),
          },
      .partition_column = 0,
  });
  // Pipelines 8-10 as in the default plan.
  const auto supplier_nation = GenerateQ8Pipeline8(ListTableObjects("supplier", FileFormat::kParquet), nation_objects);
  const auto join_supplier =
      GenerateQ8Pipeline9(join_part.output_objects, supplier_nation.output_objects,
                          join_part.columns_to_read_in_successor, supplier_nation.columns_to_read_in_successor);
  const auto final_pipeline =
      GenerateQ8Pipeline10(join_supplier.output_objects, join_supplier.columns_to_read_in_successor);
  SetAsPredecessorOf(orders.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(lineitem.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(join_orders.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(customer.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(join_customer.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(part.pqp_pipeline, join_part.pqp_pipeline);
  SetAsPredecessorOf(join_part.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(supplier_nation.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(join_supplier.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      orders.pqp_pipeline,
      lineitem.pqp_pipeline,
      join_orders.pqp_pipeline,
      customer.pqp_pipeline,
      join_customer.pqp_pipeline,
      part.pqp_pipeline,
      join_part.pqp_pipeline,
      supplier_nation.pqp_pipeline,
      join_supplier.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

#pragma clang diagnostic pop

}  // namespace skyrise
