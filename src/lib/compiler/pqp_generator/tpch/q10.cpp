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
 * TPC-H Q10 (returned item reporting):
 *   SELECT c_custkey, c_name, SUM(l_extendedprice * (1 - l_discount)) AS revenue, c_acctbal, n_name, c_address,
 *          c_phone, c_comment
 *   FROM customer, orders, lineitem, nation
 *   WHERE c_custkey = o_custkey AND l_orderkey = o_orderkey
 *     AND o_orderdate >= DATE '1993-10-01' AND o_orderdate < DATE '1993-10-01' + 3 MONTH
 *     AND l_returnflag = 'R' AND c_nationkey = n_nationkey
 *   GROUP BY c_custkey, c_name, c_acctbal, c_phone, n_name, c_address, c_comment
 *   ORDER BY revenue DESC LIMIT 20
 *
 * The plan materializes the wide customer columns late. Every group column is functionally dependent on c_custkey, so
 * the top 20 can be found from (custkey, revenue) alone, and c_name, c_address, c_phone, c_comment, c_acctbal, and
 * n_name are fetched for just those 20 customers at the end. Joining customer before the aggregation instead carries
 * the text columns through a join and a shuffle; at SF100 that needs more than 7 GB per customer worker.
 *
 * Pipelines 1-3 join the filtered lineitem and orders and pre-aggregate revenue per customer key, partitioned by
 * custkey. Pipeline 4 forms the exact per-customer revenue and keeps a local top 20; pipeline 5 merges those into the
 * global top 20 -- correct because any global top-20 row is in its worker's top 20. Pipeline 6 reads customer split by
 * file and joins it with the broadcast 20-row result and the broadcast nation, so each worker emits at most 20 rows.
 * Pipeline 7 sorts them. First plan to use the LimitOperator.
 */
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ10Pipeline1(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-1";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string left_import_id = "left_import";
  // lineitem columns: 0 l_orderkey, 5 l_extendedprice, 6 l_discount, 8 l_returnflag.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 5, 6, 8});
  import_operator->SetIdentity(left_import_id);

  // l_returnflag = 'R'
  const auto predicate = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kEquals, PqpColumn_(3, DataType::kString, false, "l_returnflag"), Value_("R"));
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(predicate);
  filter_operator->SetLeftInput(import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
      PqpColumn_(2, DataType::kFloat, false, "l_discount"),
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
  return {.output_objects = output_objects, .pqp_pipeline = pipeline1, .columns_to_read_in_successor = {0, 1, 2}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ10Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-3";

  const std::string o_orderdate_start = "1993-10-01";  // inclusive
  const std::string o_orderdate_end = "1994-01-01";    // exclusive

  const std::string left_import_id = "left_import";
  // orders columns: 0 o_orderkey, 1 o_custkey, 4 o_orderdate.
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 4});
  import_operator->SetIdentity(left_import_id);

  const auto predicate = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                             PqpColumn_(2, DataType::kString, false, "o_orderdate"),
                                                             Value_(o_orderdate_start), Value_(o_orderdate_end));
  const auto filter_operator = std::make_shared<FilterOperatorProxy>(predicate);
  filter_operator->SetLeftInput(import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
      PqpColumn_(1, DataType::kInt, false, "o_custkey"),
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
  const auto pipeline2 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ10Pipeline3(
    const std::vector<ObjectReference>& input_objects_left, const std::vector<ObjectReference>& input_objects_right,
    const std::vector<ColumnId>& left_column_indices, const std::vector<ColumnId>& right_column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-3";
  const std::string successor_pipeline_id = "pipeline-4";

  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, left_column_indices);
  import_operator_left->SetIdentity(left_import_id);

  const std::string right_import_id = "right_import";
  auto const import_operator_right =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, right_column_indices);
  import_operator_right->SetIdentity(right_import_id);

  // Left (returned lineitems): 0 l_orderkey, 1 l_extendedprice, 2 l_discount. Right (orders in the window):
  // 0 o_orderkey, 1 o_custkey. Join on orderkey.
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

  // Join output: 0 l_orderkey, 1 l_extendedprice, 2 l_discount, 3 o_orderkey, 4 o_custkey.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(4, DataType::kInt, false, "o_custkey"),
      Mul_(PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
           Sub_(Value_(1), PqpColumn_(2, DataType::kFloat, false, "l_discount"))),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  // Pre-aggregate revenue per customer key before the shuffle (partial: a customer's orders are spread across
  // workers). SUM over float widens to double.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(1, DataType::kFloat, false, "revenue")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0}, aggregates);
  aggregate_operator->SetLeftInput(projection_operator);

  // Output: 0 o_custkey, 1 revenue (partial). Partitioned by custkey so that pipeline 4 sees all partials of a
  // customer in one worker.
  const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
      /* sort_within_partition */ false);
  partition_operator->SetLeftInput(aggregate_operator);

  const auto export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(partition_operator);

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
  return {.output_objects = output_objects, .pqp_pipeline = pipeline3, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ10Pipeline4(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string pipeline_id = "pipeline-4";

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: 0 o_custkey, 1 revenue (partial), partitioned by custkey. Each customer lands in exactly one worker, so
  // the sum below is exact.
  const std::vector<std::shared_ptr<AbstractExpression>> aggregates = {
      Sum_(PqpColumn_(1, DataType::kDouble, false, "revenue")),
  };
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(std::vector<ColumnId>{0}, aggregates);
  aggregate_operator->SetLeftInput(import_operator);

  // Local top 20 by revenue; pipeline 5 merges the workers' top 20s.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(
      std::vector<SortColumnDefinition>{SortColumnDefinition(1, SortMode::kDescending)});
  sort_operator->SetLeftInput(aggregate_operator);

  const auto limit_operator = std::make_shared<LimitOperatorProxy>(Value_(int32_t{20}));
  limit_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(limit_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  const auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline4 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string input_id;
  input_id.append(pipeline_id).append("-").append(left_import_id);
  pqp_utils::PipelineInput const input(input_id, pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                                       input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({input}, worker_count);

  for (size_t i = 0; i < worker_count; ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline4->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline4, .columns_to_read_in_successor = {0, 1}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ10Pipeline5(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: the workers' local top 20s (0 o_custkey, 1 revenue). Customers are disjoint across workers, so no
  // re-aggregation: merge, sort, limit.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(
      std::vector<SortColumnDefinition>{SortColumnDefinition(1, SortMode::kDescending)});
  sort_operator->SetLeftInput(import_operator);

  const auto limit_operator = std::make_shared<LimitOperatorProxy>(Value_(int32_t{20}));
  limit_operator->SetLeftInput(sort_operator);

  // The 20-row result is read by every worker of pipeline 6.
  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, true);
  export_operator->SetLeftInput(limit_operator);

  const std::string pipeline_id = "pipeline-5";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline5 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline5, .columns_to_read_in_successor = {0, 1}};
}

// customer ⋈ top 20 ⋈ nation: customer is split by file; the 20-row result and the 25-row nation are broadcast.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ10Pipeline6(
    const std::vector<ObjectReference>& customer_input_objects,
    const std::vector<ObjectReference>& top_customers_input_objects,
    const std::vector<ColumnId>& top_customers_column_indices,
    const std::vector<ObjectReference>& nation_input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-6";

  const auto pipeline_6_join_algorithm = GetJoinAlgorithmForPipeline(pipeline_id);
  Assert(pipeline_6_join_algorithm == JoinAlgorithm::kPartitionedHashJoin,
         "Q10 pipeline-6 hardcodes kHashJoin with both small inputs broadcast; only the default kPartitionedHashJoin "
         "is supported. Got: " +
             std::string(magic_enum::enum_name(pipeline_6_join_algorithm)));

  const std::string customer_import_id = "left_import";
  // All eight customer columns: 0 c_custkey, 1 c_name, 2 c_address, 3 c_nationkey, 4 c_phone, 5 c_acctbal,
  // 6 c_mktsegment, 7 c_comment. c_mktsegment is not needed, but importing every column but one makes the Parquet
  // reader prefetch per-column byte ranges that do not cover what Arrow then reads on large files ("Gap between merged
  // ranges" in ObjectBuffer, observed at SF100). Requesting all columns takes the reader's whole-row-group path.
  const auto customer_import_operator = std::make_shared<ImportOperatorProxy>(
      std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2, 3, 4, 5, 6, 7});
  customer_import_operator->SetIdentity(customer_import_id);

  const std::string top_customers_import_id = "right_import";
  // Top customers: 0 o_custkey, 1 revenue.
  const auto top_customers_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, top_customers_column_indices);
  top_customers_import_operator->SetIdentity(top_customers_import_id);

  const std::string nation_import_id = "nation_import";
  // nation columns: 0 n_nationkey, 1 n_name.
  const auto nation_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  nation_import_operator->SetIdentity(nation_import_id);

  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary_predicates;

  // customer ⋈ top customers on custkey. At most 20 rows survive, so the text columns are never copied at scale.
  const auto custkey_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto custkey_join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, custkey_predicate, empty_secondary_predicates, OperatorType::kHashJoin);
  custkey_join_operator->SetLeftInput(customer_import_operator);
  custkey_join_operator->SetRightInput(top_customers_import_operator);

  // Join output: 0 c_custkey, 1 c_name, 2 c_address, 3 c_nationkey, 4 c_phone, 5 c_acctbal, 6 c_mktsegment,
  // 7 c_comment, 8 o_custkey, 9 revenue. Join with nation on nationkey.
  const auto nationkey_predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 3,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto nationkey_join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, nationkey_predicate, empty_secondary_predicates, OperatorType::kHashJoin);
  nationkey_join_operator->SetLeftInput(custkey_join_operator);
  nationkey_join_operator->SetRightInput(nation_import_operator);

  // Join output: columns 0-9 as above, 10 n_nationkey, 11 n_name. Project into the specification's output order.
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "c_custkey"),  PqpColumn_(1, DataType::kString, false, "c_name"),
      PqpColumn_(9, DataType::kDouble, false, "revenue"), PqpColumn_(5, DataType::kFloat, false, "c_acctbal"),
      PqpColumn_(11, DataType::kString, false, "n_name"), PqpColumn_(2, DataType::kString, false, "c_address"),
      PqpColumn_(4, DataType::kString, false, "c_phone"), PqpColumn_(7, DataType::kString, false, "c_comment"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(nationkey_join_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(projection_operator);

  const size_t worker_count = GetWorkerCount(pipeline_id);
  const auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline6 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string customer_input_id;
  customer_input_id.append(pipeline_id).append("-").append(customer_import_id);
  std::string top_customers_input_id;
  top_customers_input_id.append(pipeline_id).append("-").append(top_customers_import_id);
  std::string nation_input_id;
  nation_input_id.append(pipeline_id).append("-").append(nation_import_id);

  pqp_utils::PipelineInput const customer_input(
      customer_input_id, pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead, customer_input_objects);
  pqp_utils::PipelineInput const top_customers_input(
      top_customers_input_id, pqp_utils::PipelineInput::InputShareType::kBroadcastedRead, top_customers_input_objects);
  pqp_utils::PipelineInput const nation_input(
      nation_input_id, pqp_utils::PipelineInput::InputShareType::kBroadcastedRead, nation_input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({customer_input, top_customers_input, nation_input}, worker_count);

  for (size_t i = 0; i < worker_count; ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline6->AddFragmentDefinition(fragment);
  }
  return {
      .output_objects = output_objects,
      .pqp_pipeline = pipeline6,
      .columns_to_read_in_successor = {0, 1, 2, 3, 4, 5, 6, 7},
  };
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ10Pipeline7(
    const std::vector<ObjectReference>& input_objects, const std::vector<ColumnId>& column_indices) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  const std::string left_import_id = "left_import";
  const auto import_operator = std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, column_indices);
  import_operator->SetIdentity(left_import_id);

  // Input: the 20 result rows, spread over the workers of pipeline 6, already in the output column order: 0 c_custkey,
  // 1 c_name, 2 revenue, 3 c_acctbal, 4 n_name, 5 c_address, 6 c_phone, 7 c_comment.
  const auto sort_operator = std::make_shared<SortOperatorProxy>(
      std::vector<SortColumnDefinition>{SortColumnDefinition(2, SortMode::kDescending)});
  sort_operator->SetLeftInput(import_operator);

  const auto alias_operator =
      std::make_shared<AliasOperatorProxy>(std::vector<ColumnId>{0, 1, 2, 3, 4, 5, 6, 7}, std::vector<std::string>{
                                                                                              "c_custkey",
                                                                                              "c_name",
                                                                                              "revenue",
                                                                                              "c_acctbal",
                                                                                              "n_name",
                                                                                              "c_address",
                                                                                              "c_phone",
                                                                                              "c_comment",
                                                                                          });
  alias_operator->SetLeftInput(sort_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(alias_operator);

  const std::string pipeline_id = "pipeline-7";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, FileFormat::kCsv);
  const auto pipeline7 =
      GeneratePipeline(pipeline_id, left_import_id, export_operator, FileFormat::kCsv, input_objects, output_objects);
  return {
      .output_objects = output_objects,
      .pqp_pipeline = pipeline7,
      .columns_to_read_in_successor = {0, 1, 2, 3, 4, 5, 6, 7},
  };
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ10() const {
  const auto pipeline1_data = GenerateQ10Pipeline1(ListTableObjects("lineitem", FileFormat::kParquet));
  const auto pipeline2_data = GenerateQ10Pipeline2(ListTableObjects("orders", FileFormat::kParquet));
  const auto pipeline3_data =
      GenerateQ10Pipeline3(pipeline1_data.output_objects, pipeline2_data.output_objects,
                           pipeline1_data.columns_to_read_in_successor, pipeline2_data.columns_to_read_in_successor);
  const auto pipeline4_data =
      GenerateQ10Pipeline4(pipeline3_data.output_objects, pipeline3_data.columns_to_read_in_successor);
  const auto pipeline5_data =
      GenerateQ10Pipeline5(pipeline4_data.output_objects, pipeline4_data.columns_to_read_in_successor);
  const auto pipeline6_data = GenerateQ10Pipeline6(
      ListTableObjects("customer", FileFormat::kParquet), pipeline5_data.output_objects,
      pipeline5_data.columns_to_read_in_successor, ListTableObjects("nation", FileFormat::kParquet));
  const auto pipeline7_data =
      GenerateQ10Pipeline7(pipeline6_data.output_objects, pipeline6_data.columns_to_read_in_successor);

  SetAsPredecessorOf(pipeline1_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline2_data.pqp_pipeline, pipeline3_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline3_data.pqp_pipeline, pipeline4_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline4_data.pqp_pipeline, pipeline5_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline5_data.pqp_pipeline, pipeline6_data.pqp_pipeline);
  SetAsPredecessorOf(pipeline6_data.pqp_pipeline, pipeline7_data.pqp_pipeline);

  return FilterNonEmptyPipelines({
      pipeline1_data.pqp_pipeline,
      pipeline2_data.pqp_pipeline,
      pipeline3_data.pqp_pipeline,
      pipeline4_data.pqp_pipeline,
      pipeline5_data.pqp_pipeline,
      pipeline6_data.pqp_pipeline,
      pipeline7_data.pqp_pipeline,
  });
}

}  // namespace skyrise
