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
 * TPC-H Q19 (discounted revenue):
 *   SELECT SUM(l_extendedprice * (1 - l_discount)) AS revenue FROM lineitem, part
 *   WHERE (p_partkey = l_partkey AND p_brand = 'Brand#12' AND p_container IN (SM CASE, SM BOX, SM PACK, SM PKG)
 *          AND l_quantity BETWEEN 1 AND 11 AND p_size BETWEEN 1 AND 5 AND l_shipmode IN (AIR, AIR REG)
 *          AND l_shipinstruct = 'DELIVER IN PERSON')
 *      OR (... Brand#23, MED BAG/BOX/PKG/PACK, quantity 10..20, size 1..10 ...)
 *      OR (... Brand#34, LG CASE/BOX/PACK/PKG, quantity 20..30, size 1..15 ...)
 *
 * The conjuncts common to all three disjuncts (l_shipmode, l_shipinstruct, and the unions of the quantity, size, and
 * brand ranges) are implied by the OR and pushed below the join into pipelines 1-2; pipeline 3 joins on partkey and
 * applies the exact three-way OR before summing. First plan to use a LogicalExpression as a filter predicate.
 */
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ19Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // lineitem columns: 1 l_partkey, 4 l_quantity, 5 l_extendedprice, 6 l_discount, 13 l_shipinstruct, 14 l_shipmode.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{1, 4, 5, 6, 13, 14});
  import_operator->SetIdentity(left_import_id);

  // After import: 0 l_partkey, 1 l_quantity, 2 l_extendedprice, 3 l_discount, 4 l_shipinstruct, 5 l_shipmode.
  const auto predicate1 = In_(PqpColumn_(5, DataType::kString, false, "l_shipmode"), List_("AIR", "AIR REG"));
  const auto filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  filter_operator1->SetLeftInput(import_operator);

  const auto predicate2 = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kEquals, PqpColumn_(4, DataType::kString, false, "l_shipinstruct"),
      Value_("DELIVER IN PERSON"));
  const auto filter_operator2 = std::make_shared<FilterOperatorProxy>(predicate2);
  filter_operator2->SetLeftInput(filter_operator1);

  // Union of the three quantity ranges.
  const auto predicate3 =
      std::make_shared<BetweenExpression>(PredicateCondition::kBetweenInclusive,
                                          PqpColumn_(1, DataType::kFloat, false, "l_quantity"), Value_(1), Value_(30));
  const auto filter_operator3 = std::make_shared<FilterOperatorProxy>(predicate3);
  filter_operator3->SetLeftInput(filter_operator2);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "l_partkey"),
      PqpColumn_(1, DataType::kFloat, false, "l_quantity"),
      PqpColumn_(2, DataType::kFloat, false, "l_extendedprice"),
      PqpColumn_(3, DataType::kFloat, false, "l_discount"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator3);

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
  return {.output_objects = output_objects, .pqp_pipeline = pipeline1, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ19Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // part columns (standard TPC-H column order): 0 p_partkey, 3 p_brand, 5 p_size, 6 p_container.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 3, 5, 6});
  import_operator->SetIdentity(left_import_id);

  // After import: 0 p_partkey, 1 p_brand, 2 p_size, 3 p_container. Union of the size ranges and of the brands.
  const auto predicate1 = std::make_shared<BetweenExpression>(
      PredicateCondition::kBetweenInclusive, PqpColumn_(2, DataType::kInt, false, "p_size"), Value_(1), Value_(15));
  const auto filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  filter_operator1->SetLeftInput(import_operator);

  const auto predicate2 =
      In_(PqpColumn_(1, DataType::kString, false, "p_brand"), List_("Brand#12", "Brand#23", "Brand#34"));
  const auto filter_operator2 = std::make_shared<FilterOperatorProxy>(predicate2);
  filter_operator2->SetLeftInput(filter_operator1);

  const auto export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kPartitionedHashJoin ||
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin) {
    const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
        std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
        /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
            JoinAlgorithm::kSortMergeJoin);
    partition_operator->SetLeftInput(filter_operator2);
    export_operator->SetLeftInput(partition_operator);
  } else {
    export_operator->SetLeftInput(filter_operator2);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline2 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ19Pipeline3(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (lineitem): 0 l_partkey, 1 l_quantity, 2 l_extendedprice, 3 l_discount. Right (part): 0 p_partkey,
  // 1 p_brand, 2 p_size, 3 p_container. The filtered part is the small side.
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

  // Join output: 0 l_partkey, 1 l_quantity, 2 l_extendedprice, 3 l_discount, 4 p_partkey, 5 p_brand, 6 p_size,
  // 7 p_container. Each disjunct: brand, container set, quantity range, and size range.
  const auto make_disjunct = [&](const std::string& brand, const std::string& container1, const std::string& container2,
                                 const std::string& container3, const std::string& container4, const int quantity_lower,
                                 const int quantity_upper, const int size_upper) {
    return And_(
        And_(Equals_(PqpColumn_(5, DataType::kString, false, "p_brand"), Value_(brand)),
             In_(PqpColumn_(7, DataType::kString, false, "p_container"),
                 List_(Value_(container1), Value_(container2), Value_(container3), Value_(container4)))),
        And_(BetweenInclusive_(PqpColumn_(1, DataType::kFloat, false, "l_quantity"), quantity_lower, quantity_upper),
             BetweenInclusive_(PqpColumn_(6, DataType::kInt, false, "p_size"), 1, size_upper)));
  };
  const auto disjunct1 = make_disjunct("Brand#12", "SM CASE", "SM BOX", "SM PACK", "SM PKG", 1, 11, 5);
  const auto disjunct2 = make_disjunct("Brand#23", "MED BAG", "MED BOX", "MED PKG", "MED PACK", 10, 20, 10);
  const auto disjunct3 = make_disjunct("Brand#34", "LG CASE", "LG BOX", "LG PACK", "LG PKG", 20, 30, 15);
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(Or_(Or_(disjunct1, disjunct2), disjunct3));
  filter_operator->SetLeftInput(join_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      Mul_(PqpColumn_(2, DataType::kFloat, false, "l_extendedprice"),
           Sub_(Value_(1), PqpColumn_(3, DataType::kFloat, false, "l_discount"))),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator);

  // Ungrouped per-worker partial sum; pipeline 4 combines them. SUM over float widens to double.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(0, DataType::kFloat, false, "revenue")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{}, aggregates);
  aggregate_operator->SetLeftInput(projection_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(aggregate_operator);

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
  return {.output_objects = output_objects, .pqp_pipeline = pipeline3, .columns_to_read_in_successor = {0}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ19Pipeline4(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Combine the per-worker partial sums (already double, see pipeline 3).
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(0, DataType::kDouble, false, "revenue")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{}, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  const auto alias_operator =
      std::make_shared<AliasOperatorProxy>(std::vector<ColumnId>{0}, std::vector<std::string>{"revenue"});
  alias_operator->SetLeftInput(aggregate_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-4";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  const auto pipeline4 =
      GeneratePipeline(pipeline_id, left_import_id, export_operator, FileFormat::kCsv, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline4, .columns_to_read_in_successor = {0}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ19() const {
  const auto pipeline1_data = GenerateQ19Pipeline1(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline2_data = GenerateQ19Pipeline2(ListTableObjects("part", FileFormat::kParquet));
  const auto pipeline3_data =
      GenerateQ19Pipeline3(pipeline1_data.output_objects, pipeline2_data.output_objects,
                           pipeline1_data.columns_to_read_in_successor, pipeline2_data.columns_to_read_in_successor);
  const auto pipeline4_data =
      GenerateQ19Pipeline4(pipeline3_data.output_objects, pipeline3_data.columns_to_read_in_successor);

  SetAsPredecessorOf(pipeline1_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline2_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline3_data.pqp_pipeline, pipeline4_data.pqp_pipeline);

  return FilterNonEmptyPipelines({
      pipeline1_data.pqp_pipeline,
      pipeline2_data.pqp_pipeline,
      pipeline3_data.pqp_pipeline,
      pipeline4_data.pqp_pipeline,
  });
}

}  // namespace skyrise
