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

// Region scan + Nation Scan + Join + Supplier Scan + Join.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline1(
    const std::vector<ObjectReference>& region_input_objects, const std::vector<ObjectReference>& nation_input_objects,
    const std::vector<ObjectReference>& supplier_input_objects, const std::string& pipeline_id,
    const std::string& successor_pipeline_id) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string region_import_id = "left_import";

  const auto pipeline_1_join_algorithm = GetJoinAlgorithmForPipeline(pipeline_id);
  Assert(pipeline_1_join_algorithm == JoinAlgorithm::kPartitionedHashJoin,
         "Q5 pipeline-1 hardcodes kHashJoin for both joins; only the default kPartitionedHashJoin is supported. "
         "Got: " +
             std::string(magic_enum::enum_name(pipeline_1_join_algorithm)));

  // Column 0: regionkey. Column 1: name.
  const auto region_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  region_import_operator->SetIdentity(region_import_id);

  // Filter regions based on name.
  const auto predicate1 = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kEquals, PqpColumn_(1, DataType::kString, false, "r_name"), Value_("ASIA"));
  const auto region_filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  region_filter_operator1->SetLeftInput(region_import_operator);

  const std::string nation_import_id = "right_import";
  // Column 0: nationkey. Column 1: name. Column 2: regionkey.
  const auto nation_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2});
  nation_import_operator->SetIdentity(nation_import_id);

  // Join regions (left) with nations.
  std::vector<std::shared_ptr<JoinOperatorPredicate>> const empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 2,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, predicate,
                                                                 empty_secondary_predicates, OperatorType::kHashJoin);
  join_operator->SetLeftInput(region_filter_operator1);
  join_operator->SetRightInput(nation_import_operator);

  // Scan suppliers.
  const std::string supplier_import_id = "supplier_import";
  // Column 0: suppkey. Column 3: nationkey.
  const auto supplier_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 3});
  supplier_import_operator->SetIdentity(supplier_import_id);

  // Join nations (left) with suppliers.
  // Left: Column 0: regionkey. Column 1: r_name. Column 2: n_nationkey. Column 3: n_name. Column 4: n_regionkey.
  const auto predicate2 = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 2,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator2 = std::make_shared<JoinOperatorProxy>(JoinMode::kInner, predicate2,
                                                                  empty_secondary_predicates, OperatorType::kHashJoin);
  join_operator2->SetLeftInput(join_operator);
  join_operator2->SetRightInput(supplier_import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(3, DataType::kString, false, "n_name"),
      PqpColumn_(5, DataType::kInt, false, "s_suppkey"),
      PqpColumn_(6, DataType::kInt, false, "s_nationkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator2);

  std::shared_ptr<ExportOperatorProxy> const export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  switch (GetJoinAlgorithmForPipeline(successor_pipeline_id)) {
    case JoinAlgorithm::kPartitionedHashJoin:
    case JoinAlgorithm::kSortMergeJoin: {
      // Partition by suppkey.
      const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
          std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{1}, GetWorkerCount(successor_pipeline_id)),
          GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin);
      partition_operator->SetLeftInput(projection_operator);
      export_operator->SetLeftInput(partition_operator);
      break;
    }
    case JoinAlgorithm::kBroadcastHashJoin:
      export_operator->SetLeftInput(projection_operator);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  std::unordered_map<std::string, std::vector<ObjectReference>> worker_input_mappings;
  std::string region_input_id;
  std::string nation_input_id;
  std::string supplier_input_id;
  region_input_id.append(pipeline_id).append("-").append(region_import_id);
  nation_input_id.append(pipeline_id).append("-").append(nation_import_id);
  supplier_input_id.append(pipeline_id).append("-").append(supplier_import_id);
  for (const auto& region_input_object : region_input_objects) {
    worker_input_mappings[region_input_id].push_back(region_input_object);
  }
  for (const auto& nation_input_object : nation_input_objects) {
    worker_input_mappings[nation_input_id].push_back(nation_input_object);
  }
  for (const auto& supplier_input_object : supplier_input_objects) {
    worker_input_mappings[supplier_input_id].push_back(supplier_input_object);
  }
  auto pipeline1 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);
  const PipelineFragmentDefinition fragment(worker_input_mappings, output_objects[0], kIntermediateResultsExportFormat);
  pipeline1->AddFragmentDefinition(fragment);

  return {.output_objects = output_objects, .pqp_pipeline = pipeline1, .columns_to_read_in_successor = {0, 1, 2}};
}

// Scan and partition lineitems.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline2(
    const std::vector<ObjectReference>& input_objects) const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-2";
  const std::string successor_pipeline_id = "pipeline-3";
  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin) {
    return {
        .output_objects = input_objects,
        .pqp_pipeline = std::nullopt,
        .columns_to_read_in_successor = {0, 2, 5, 6},
    };
  }

  // Column 0: orderkey. Column 2: suppkey. Column 5: extendedprice. Column 6: discount.
  const std::string left_import_id = "left_import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 2, 5, 6});
  import_operator->SetIdentity(left_import_id);

  std::shared_ptr<ExportOperatorProxy> const export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  switch (GetJoinAlgorithmForPipeline(successor_pipeline_id)) {
    case JoinAlgorithm::kPartitionedHashJoin:
    case JoinAlgorithm::kSortMergeJoin: {
      // Partition by suppkey.
      const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
          std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{1}, GetWorkerCount(successor_pipeline_id)),
          GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin);
      partition_operator->SetLeftInput(import_operator);
      export_operator->SetLeftInput(partition_operator);
      break;
    }
    case JoinAlgorithm::kBroadcastHashJoin:
      Fail("Invalid join algorithm");
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline2 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline2, .columns_to_read_in_successor = {0, 1, 2, 3}};
}

// Join suppliers with lineitems.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline3(
    const std::vector<ObjectReference>& supplier_input_objects,
    const std::vector<ObjectReference>& lineitem_input_objects, const std::vector<ColumnId>& supplier_column_indices,
    const std::vector<ColumnId>& lineitem_column_indices) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-3";
  const std::string successor_pipeline_id = "pipeline-5";
  const std::string supplier_import_id = "left_import";

  // From pipeline 1. Column 0: n_name. Column 1: s_suppkey. Column 2: s_nationkey.
  const auto supplier_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, supplier_column_indices);
  supplier_import_operator->SetIdentity(supplier_import_id);

  const std::string lineitem_import_id = "right_import";
  // Column 0: orderkey. Column 1: suppkey. Column 2: extendedprice. Column 3: discount.
  const auto lineitem_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, lineitem_column_indices);
  lineitem_import_operator->SetIdentity(lineitem_import_id);

  // Join suppliers (left) with lineitems.
  std::vector<std::shared_ptr<JoinOperatorPredicate>> const empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 1,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, empty_secondary_predicates,
      GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin
                                                                                : OperatorType::kHashJoin);
  join_operator->SetLeftInput(supplier_import_operator);
  join_operator->SetRightInput(lineitem_import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kString, false, "n_name"),         PqpColumn_(3, DataType::kInt, false, "l_orderkey"),
      PqpColumn_(5, DataType::kFloat, false, "l_extendedprice"), PqpColumn_(6, DataType::kFloat, false, "l_discount"),
      PqpColumn_(2, DataType::kInt, false, "n_nationkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  std::shared_ptr<ExportOperatorProxy> const export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  switch (GetJoinAlgorithmForPipeline(successor_pipeline_id)) {
    case JoinAlgorithm::kPartitionedHashJoin:
    case JoinAlgorithm::kSortMergeJoin: {
      // Partition by orderkey.
      const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
          std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{1}, GetWorkerCount(successor_pipeline_id)),
          /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
              JoinAlgorithm::kSortMergeJoin);
      partition_operator->SetLeftInput(projection_operator);
      export_operator->SetLeftInput(partition_operator);
      break;
    }
    case JoinAlgorithm::kBroadcastHashJoin:
      export_operator->SetLeftInput(projection_operator);
      break;
  }

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline3 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string left_input_id;
  left_input_id.append(pipeline_id).append("-").append(supplier_import_id);
  std::string right_input_id;
  right_input_id.append(pipeline_id).append("-").append(lineitem_import_id);

  pqp_utils::PipelineInput const left_input =
      pqp_utils::PipelineInput(left_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kBroadcastedRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               supplier_input_objects);
  pqp_utils::PipelineInput const right_input =
      pqp_utils::PipelineInput(right_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               lineitem_input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({left_input, right_input}, GetWorkerCount(pipeline_id));

  for (size_t i = 0; i < GetWorkerCount(pipeline_id); ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline3->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline3, .columns_to_read_in_successor = {0, 1, 2, 3, 4}};
}

TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline4(
    const std::vector<ObjectReference>& input_objects) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-4";
  const std::string successor_pipeline_id = "pipeline-5";

  // orders. Column 0: orderkey. Column 1: custkey. Column 4: orderdate.
  const std::string left_import_id = "left_import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 4});
  import_operator->SetIdentity(left_import_id);

  const std::string l_orderdate_start = "1994-01-01";
  const int l_orderdate_start_year = std::stoi(l_orderdate_start.substr(0, 4));
  const std::string l_orderdate_end = std::to_string(l_orderdate_start_year + 1) + "-01-01";
  const auto predicate1 = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                              PqpColumn_(2, DataType::kString, false, "l_orderdate"),
                                                              Value_(l_orderdate_start), Value_(l_orderdate_end));
  const auto filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  filter_operator1->SetLeftInput(import_operator);

  // Keep only relevant columns
  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
      PqpColumn_(1, DataType::kInt, false, "o_custkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(filter_operator1);

  std::shared_ptr<ExportOperatorProxy> const export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  switch (GetJoinAlgorithmForPipeline(successor_pipeline_id)) {
    case JoinAlgorithm::kPartitionedHashJoin:
    case JoinAlgorithm::kSortMergeJoin: {
      // Partition by orderkey.
      const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
          std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
          /* sort_within_partition */ GetJoinAlgorithmForPipeline(successor_pipeline_id) ==
              JoinAlgorithm::kSortMergeJoin);
      partition_operator->SetLeftInput(projection_operator);
      export_operator->SetLeftInput(partition_operator);
      break;
    }
    case JoinAlgorithm::kBroadcastHashJoin:
      export_operator->SetLeftInput(projection_operator);
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline4 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline4, .columns_to_read_in_successor = {0, 1}};
}

// Join orders with lineitems.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline5(
    const std::vector<ObjectReference>& orders_input_objects,
    const std::vector<ObjectReference>& lineitem_input_objects) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-5";
  const std::string successor_pipeline_id = "pipeline-7";

  const std::string orders_import_id = "left_import";
  // From pipeline 1. Column 0: orderkey. Column 1: custkey.
  const auto orders_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  orders_import_operator->SetIdentity(orders_import_id);

  const std::string lineitem_import_id = "right_import";
  // Column 0: n_name. Column 1: l_orderkey. Column 2: l_extendedprice. Column 3: l_discount. Column 4: s_nationkey.
  const auto lineitem_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1, 2, 3, 4});
  lineitem_import_operator->SetIdentity(lineitem_import_id);

  // Join orders (left) with lineitems.
  std::vector<std::shared_ptr<JoinOperatorPredicate>> const empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, empty_secondary_predicates,
      GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin
                                                                                : OperatorType::kHashJoin);
  join_operator->SetLeftInput(orders_import_operator);
  join_operator->SetRightInput(lineitem_import_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(1, DataType::kInt, false, "o_custkey"),         PqpColumn_(2, DataType::kString, false, "n_name"),
      PqpColumn_(4, DataType::kFloat, false, "l_extendedprice"), PqpColumn_(5, DataType::kFloat, false, "l_discount"),
      PqpColumn_(6, DataType::kInt, false, "s_nationkey"),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(join_operator);

  std::shared_ptr<ExportOperatorProxy> const export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  switch (GetJoinAlgorithmForPipeline(successor_pipeline_id)) {
    case JoinAlgorithm::kPartitionedHashJoin:
    case JoinAlgorithm::kSortMergeJoin: {
      // Partition by custkey.
      const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
          std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
          GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kSortMergeJoin);
      partition_operator->SetLeftInput(projection_operator);
      export_operator->SetLeftInput(partition_operator);
      break;
    }
    case JoinAlgorithm::kBroadcastHashJoin:
      export_operator->SetLeftInput(projection_operator);
      break;
  }

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline5 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string orders_input_id;
  orders_input_id.append(pipeline_id).append("-").append(orders_import_id);
  std::string lineitem_input_id;
  lineitem_input_id.append(pipeline_id).append("-").append(lineitem_import_id);

  pqp_utils::PipelineInput const left_input =
      pqp_utils::PipelineInput(orders_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kBroadcastedRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               orders_input_objects);
  pqp_utils::PipelineInput const right_input =
      pqp_utils::PipelineInput(lineitem_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               lineitem_input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({left_input, right_input}, GetWorkerCount(pipeline_id));

  for (size_t i = 0; i < GetWorkerCount(pipeline_id); ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline5->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline5, .columns_to_read_in_successor = {0, 1, 2, 3, 4}};
}

// Scan and partition customers.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline6(
    const std::vector<ObjectReference>& input_objects) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-6";
  const std::string successor_pipeline_id = "pipeline-7";

  if (GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin) {
    return {.output_objects = input_objects, .pqp_pipeline = std::nullopt, .columns_to_read_in_successor = {0, 3}};
  }

  // customers. Column 0: custkey. Column 3: nationkey.
  const std::string left_import_id = "left_import";
  const auto import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 3});
  import_operator->SetIdentity(left_import_id);

  std::shared_ptr<ExportOperatorProxy> const export_operator = std::make_shared<ExportOperatorProxy>(
      ObjectReference("mock", "mock"), kIntermediateResultsExportFormat,
      GetJoinAlgorithmForPipeline(successor_pipeline_id) == JoinAlgorithm::kBroadcastHashJoin);
  switch (GetJoinAlgorithmForPipeline(successor_pipeline_id)) {
    case JoinAlgorithm::kPartitionedHashJoin:
    case JoinAlgorithm::kSortMergeJoin: {
      // Partition by custkey.
      const auto partition_operator = std::make_shared<PartitionOperatorProxy>(
          std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, GetWorkerCount(successor_pipeline_id)),
          false);
      partition_operator->SetLeftInput(import_operator);
      export_operator->SetLeftInput(partition_operator);
      break;
    }
    case JoinAlgorithm::kBroadcastHashJoin:
      Fail("Invalid join operator.");
  }

  const size_t worker_count = GetWorkerCount(pipeline_id);
  auto output_objects = GenerateOutputObjectIds(worker_count, pipeline_id, kIntermediateResultsExportFormat);
  const auto pipeline6 = GeneratePipeline(pipeline_id, left_import_id, export_operator,
                                          kIntermediateResultsExportFormat, input_objects, output_objects);
  return {.output_objects = output_objects, .pqp_pipeline = pipeline6, .columns_to_read_in_successor = {0, 1}};
}

// Join customers with lineitems.
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline7(
    const std::vector<ObjectReference>& customer_input_objects,
    const std::vector<ObjectReference>& lineitem_input_objects, const std::vector<ColumnId>& customer_column_indices,
    const std::vector<ColumnId>& lineitem_column_indices) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const std::string pipeline_id = "pipeline-7";
  const std::string customers_import_id = "left_import";
  // customers. Column 0: c_custkey. Column 1: nationkey.
  const auto customers_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, customer_column_indices);
  customers_import_operator->SetIdentity(customers_import_id);

  const std::string lineitem_import_id = "right_import";
  // Column 0: o_custkey. Column 1: n_name. Column 2: l_extendedprice. Column 3: l_discount. Column 4: s_nationkey.
  const auto lineitem_import_operator =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, lineitem_column_indices);
  lineitem_import_operator->SetIdentity(lineitem_import_id);

  // Join customers (left) with lineitems.
  std::vector<std::shared_ptr<JoinOperatorPredicate>> const empty_secondary_predicates;
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<JoinOperatorProxy>(
      JoinMode::kInner, predicate, empty_secondary_predicates,
      GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin
                                                                                : OperatorType::kHashJoin);
  join_operator->SetLeftInput(customers_import_operator);
  join_operator->SetRightInput(lineitem_import_operator);

  // Filter based on nationkey match.
  // Column 0: c_custkey. Column 1: c_nationkey. Column 2: o_custkey. Column 3: n_name. Column 4: l_extendedprice.
  // Column 5: l_discount. Column 6: s_nationkey.
  const auto predicate1 = std::make_shared<BinaryPredicateExpression>(
      PredicateCondition::kEquals, PqpColumn_(1, DataType::kInt, false, "c_nationkey"),
      PqpColumn_(6, DataType::kInt, false, "s_nationkey"));
  const auto nation_filter_operator1 = std::make_shared<FilterOperatorProxy>(predicate1);
  nation_filter_operator1->SetLeftInput(join_operator);

  const std::vector<std::shared_ptr<AbstractExpression>> expressions{
      PqpColumn_(3, DataType::kString, false, "n_name"),
      Mul_(PqpColumn_(4, DataType::kFloat, false, "l_extendedprice"),
           Sub_(Value_(1), PqpColumn_(5, DataType::kFloat, false, "l_discount"))),
  };
  const auto projection_operator = std::make_shared<ProjectionOperatorProxy>(expressions);
  projection_operator->SetLeftInput(nation_filter_operator1);

  std::vector<std::shared_ptr<AbstractExpression>> const aggregates = {
      Sum_(PqpColumn_(1, DataType::kFloat, false, "revenue")),
  };
  const std::vector<ColumnId> groupby_column_ids{0};
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(groupby_column_ids, aggregates);
  aggregate_operator->SetLeftInput(projection_operator);

  std::shared_ptr<ExportOperatorProxy> const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kIntermediateResultsExportFormat, false);
  export_operator->SetLeftInput(aggregate_operator);

  const auto output_objects =
      GenerateOutputObjectIds(GetWorkerCount(pipeline_id), pipeline_id, kIntermediateResultsExportFormat);

  auto pipeline7 = std::make_shared<PqpPipeline>(pipeline_id, export_operator);

  std::string customers_input_id;
  customers_input_id.append(pipeline_id).append("-").append(customers_import_id);
  std::string lineitem_input_id;
  lineitem_input_id.append(pipeline_id).append("-").append(lineitem_import_id);

  pqp_utils::PipelineInput const left_input =
      pqp_utils::PipelineInput(customers_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kBroadcastedRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               customer_input_objects);
  pqp_utils::PipelineInput const right_input =
      pqp_utils::PipelineInput(lineitem_input_id,
                               GetJoinAlgorithmForPipeline(pipeline_id) == JoinAlgorithm::kBroadcastHashJoin
                                   ? pqp_utils::PipelineInput::InputShareType::kPartitionedByFileRead
                                   : pqp_utils::PipelineInput::InputShareType::kPartitionedRead,
                               lineitem_input_objects);
  std::vector<std::unordered_map<std::string, std::vector<ObjectReference>>> fragment_to_inputs =
      pqp_utils::BuildPipelineFragmentsInputsMap({left_input, right_input}, GetWorkerCount(pipeline_id));

  for (size_t i = 0; i < GetWorkerCount(pipeline_id); ++i) {
    const PipelineFragmentDefinition fragment(fragment_to_inputs[i], output_objects[i], FileFormat::kParquet);
    pipeline7->AddFragmentDefinition(fragment);
  }
  return {.output_objects = output_objects, .pqp_pipeline = pipeline7, .columns_to_read_in_successor = {0, 1}};
}

// Merge final results of
TpchPqpGenerator::PipelineData TpchPqpGenerator::GenerateQ5Pipeline8(
    const std::vector<ObjectReference>& input_objects) const {
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)

  // Column 0: n_name. Column 1: revenue
  const std::string left_import_id = "left_import";
  auto const import_operator_left =
      std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{}, std::vector<ColumnId>{0, 1});
  import_operator_left->SetIdentity(left_import_id);

  std::vector<std::shared_ptr<AbstractExpression>> const aggregates = {
      Sum_(PqpColumn_(1, DataType::kDouble, false, "revenue")),
  };
  const std::vector<ColumnId> groupby_column_ids{0};
  const auto aggregate_operator = std::make_shared<AggregateOperatorProxy>(groupby_column_ids, aggregates);
  aggregate_operator->SetLeftInput(import_operator_left);

  // Order by revenue desc
  const auto sort_operator = std::make_shared<SortOperatorProxy>(
      std::vector<SortColumnDefinition>{SortColumnDefinition(1, SortMode::kDescending)});
  sort_operator->SetLeftInput(aggregate_operator);

  auto const export_operator =
      std::make_shared<ExportOperatorProxy>(ObjectReference("mock", "mock"), kFinalResultsExportFormat, false);
  export_operator->SetLeftInput(sort_operator);

  const std::string pipeline_id = "pipeline-8";
  auto output_objects = GenerateOutputObjectIds(1, pipeline_id, kFinalResultsExportFormat);
  const auto pipeline8 = GeneratePipeline(pipeline_id, left_import_id, export_operator, kFinalResultsExportFormat,
                                          input_objects, output_objects);

  return {.output_objects = output_objects, .pqp_pipeline = pipeline8, .columns_to_read_in_successor = {0, 1}};
}

std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ5() const {
  if (GetPlanShape() == "left_deep") {
    return GenerateQ5LeftDeep();
  }
  if (GetPlanShape() == "bushy") {
    return GenerateQ5Bushy();
  }
  Assert(GetPlanShape().empty(), "Unknown plan_shape '" + GetPlanShape() + "' for Q5 (left_deep, bushy).");
  const auto pipeline1 = GenerateQ5Pipeline1(
      ListTableObjects("region", FileFormat::kParquet), ListTableObjects("nation", FileFormat::kParquet),
      ListTableObjects("supplier", FileFormat::kParquet), "pipeline-1", "pipeline-3");

  const auto pipeline2 = GenerateQ5Pipeline2(ListTableObjects("lineitem", FileFormat::kParquet));

  // join lineitem with suppliers
  const auto pipeline3 =
      GenerateQ5Pipeline3(pipeline1.output_objects, pipeline2.output_objects, pipeline1.columns_to_read_in_successor,
                          pipeline2.columns_to_read_in_successor);

  // scan orders
  const auto pipeline4 = GenerateQ5Pipeline4(ListTableObjects("orders", FileFormat::kParquet));

  // join orders with lineitems
  const auto pipeline5 = GenerateQ5Pipeline5(pipeline4.output_objects, pipeline3.output_objects);

  // scan customers
  const auto pipeline6 = GenerateQ5Pipeline6(ListTableObjects("customer", FileFormat::kParquet));

  // join lineitems with customers
  const auto pipeline7 =
      GenerateQ5Pipeline7(pipeline6.output_objects, pipeline5.output_objects, pipeline6.columns_to_read_in_successor,
                          pipeline5.columns_to_read_in_successor);

  // final aggregation
  const auto pipeline8 = GenerateQ5Pipeline8(pipeline7.output_objects);

  SetAsPredecessorOf(pipeline1.pqp_pipeline, pipeline3.pqp_pipeline);
  SetAsPredecessorOf(pipeline2.pqp_pipeline, pipeline3.pqp_pipeline);

  SetAsPredecessorOf(pipeline4.pqp_pipeline, pipeline5.pqp_pipeline);
  SetAsPredecessorOf(pipeline3.pqp_pipeline, pipeline5.pqp_pipeline);

  SetAsPredecessorOf(pipeline5.pqp_pipeline, pipeline7.pqp_pipeline);
  SetAsPredecessorOf(pipeline6.pqp_pipeline, pipeline7.pqp_pipeline);

  SetAsPredecessorOf(pipeline7.pqp_pipeline, pipeline8.pqp_pipeline);

  return FilterNonEmptyPipelines({
      pipeline1.pqp_pipeline,
      pipeline2.pqp_pipeline,
      pipeline3.pqp_pipeline,
      pipeline4.pqp_pipeline,
      pipeline5.pqp_pipeline,
      pipeline6.pqp_pipeline,
      pipeline7.pqp_pipeline,
      pipeline8.pqp_pipeline,
  });
}

// The shape variants initialize only the fields of ScanSpec / JoinSpec they need; the others keep their defaults.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wmissing-designated-field-initializers"

/**
 * Q5, left-deep shape with late reduction: lineitem x orders(1994) x customer x (region(ASIA) x nation x supplier).
 * The region filter arrives with the last join, so the customer join sees every customer. Same result as the default.
 */
std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ5LeftDeep() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // region(ASIA) x nation x supplier (single worker) -> 0 n_name, 1 s_suppkey, 2 s_nationkey, partitioned by suppkey
  const auto supplier_nation = GenerateQ5Pipeline1(
      ListTableObjects("region", FileFormat::kParquet), ListTableObjects("nation", FileFormat::kParquet),
      ListTableObjects("supplier", FileFormat::kParquet), "pipeline-1", "pipeline-7");
  const auto lineitem = GenerateScan({
      .pipeline_id = "pipeline-2",
      .successor_pipeline_id = "pipeline-4",
      .input_objects = ListTableObjects("lineitem", FileFormat::kParquet),
      .column_ids = {0, 2, 5, 6},
      .partition_column = 0,
  });
  const auto orders = GenerateScan({
      .pipeline_id = "pipeline-3",
      .successor_pipeline_id = "pipeline-4",
      .input_objects = ListTableObjects("orders", FileFormat::kParquet),
      .column_ids = {0, 1, 4},
      .filter = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                    PqpColumn_(2, DataType::kString, false, "o_orderdate"),
                                                    Value_("1994-01-01"), Value_("1995-01-01")),
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
              PqpColumn_(1, DataType::kInt, false, "o_custkey"),
          },
      .partition_column = 0,
  });
  // Left: 0 l_orderkey, 1 l_suppkey, 2 l_extendedprice, 3 l_discount; right: 4 o_orderkey, 5 o_custkey
  // -> 0 l_suppkey, 1 l_extendedprice, 2 l_discount, 3 o_custkey, partitioned by custkey
  const auto join_orders = GenerateJoin({
      .pipeline_id = "pipeline-4",
      .successor_pipeline_id = "pipeline-6",
      .left_objects = lineitem.output_objects,
      .right_objects = orders.output_objects,
      .left_columns = lineitem.columns_to_read_in_successor,
      .right_columns = orders.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(1, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(2, DataType::kFloat, false, "l_extendedprice"),
              PqpColumn_(3, DataType::kFloat, false, "l_discount"),
              PqpColumn_(5, DataType::kInt, false, "o_custkey"),
          },
      .partition_column = 3,
  });
  const auto customer = GenerateScan({
      .pipeline_id = "pipeline-5",
      .successor_pipeline_id = "pipeline-6",
      .input_objects = ListTableObjects("customer", FileFormat::kParquet),
      .column_ids = {0, 3},
      .partition_column = 0,
  });
  // Left: 0 l_suppkey, 1 l_extendedprice, 2 l_discount, 3 o_custkey; right: 4 c_custkey, 5 c_nationkey
  // -> 0 l_suppkey, 1 l_extendedprice, 2 l_discount, 3 c_nationkey, partitioned by suppkey
  const auto join_customer = GenerateJoin({
      .pipeline_id = "pipeline-6",
      .successor_pipeline_id = "pipeline-7",
      .left_objects = join_orders.output_objects,
      .right_objects = customer.output_objects,
      .left_columns = join_orders.columns_to_read_in_successor,
      .right_columns = customer.columns_to_read_in_successor,
      .left_key = 3,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_suppkey"),
              PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
              PqpColumn_(2, DataType::kFloat, false, "l_discount"),
              PqpColumn_(5, DataType::kInt, false, "c_nationkey"),
          },
      .partition_column = 0,
  });
  // Left: 0 l_suppkey, 1 l_extendedprice, 2 l_discount, 3 c_nationkey; right: 4 n_name, 5 s_suppkey, 6 s_nationkey.
  // The customer and the supplier must be in the same nation -> (n_name, revenue), partial sums.
  const auto join_supplier = GenerateJoin({
      .pipeline_id = "pipeline-7",
      .successor_pipeline_id = "",
      .left_objects = join_customer.output_objects,
      .right_objects = supplier_nation.output_objects,
      .left_columns = join_customer.columns_to_read_in_successor,
      .right_columns = supplier_nation.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 1,
      .post_join_filter = std::make_shared<BinaryPredicateExpression>(
          PredicateCondition::kEquals, PqpColumn_(3, DataType::kInt, false, "c_nationkey"),
          PqpColumn_(6, DataType::kInt, false, "s_nationkey")),
      .projection =
          {
              PqpColumn_(4, DataType::kString, false, "n_name"),
              Mul_(PqpColumn_(1, DataType::kFloat, false, "l_extendedprice"),
                   Sub_(Value_(1), PqpColumn_(2, DataType::kFloat, false, "l_discount"))),
          },
      .group_by = {0},
      .aggregates = {Sum_(PqpColumn_(1, DataType::kFloat, false, "revenue"))},
  });
  const auto final_pipeline = GenerateQ5Pipeline8(join_supplier.output_objects);
  SetAsPredecessorOf(lineitem.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, join_orders.pqp_pipeline);
  SetAsPredecessorOf(join_orders.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(customer.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(join_customer.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(supplier_nation.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(join_supplier.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      supplier_nation.pqp_pipeline,
      lineitem.pqp_pipeline,
      orders.pqp_pipeline,
      join_orders.pqp_pipeline,
      customer.pqp_pipeline,
      join_customer.pqp_pipeline,
      join_supplier.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

/**
 * Q5, bushy shape: (lineitem x (region(ASIA) x nation x supplier)) joined with (orders(1994) x customer) on orderkey.
 * Both branches shrink their input before the final join. Same result as the default plan.
 */
std::vector<std::shared_ptr<PqpPipeline>> TpchPqpGenerator::GenerateQ5Bushy() const {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  // Branch A: lineitem x ASIA suppliers on suppkey.
  const auto supplier_nation = GenerateQ5Pipeline1(
      ListTableObjects("region", FileFormat::kParquet), ListTableObjects("nation", FileFormat::kParquet),
      ListTableObjects("supplier", FileFormat::kParquet), "pipeline-1", "pipeline-3");
  const auto lineitem = GenerateScan({
      .pipeline_id = "pipeline-2",
      .successor_pipeline_id = "pipeline-3",
      .input_objects = ListTableObjects("lineitem", FileFormat::kParquet),
      .column_ids = {0, 2, 5, 6},
      .partition_column = 1,
  });
  // Left: 0 l_orderkey, 1 l_suppkey, 2 l_extendedprice, 3 l_discount; right: 4 n_name, 5 s_suppkey, 6 s_nationkey
  // -> 0 l_orderkey, 1 n_name, 2 l_extendedprice, 3 l_discount, 4 s_nationkey, partitioned by orderkey
  const auto join_supplier = GenerateJoin({
      .pipeline_id = "pipeline-3",
      .successor_pipeline_id = "pipeline-7",
      .left_objects = lineitem.output_objects,
      .right_objects = supplier_nation.output_objects,
      .left_columns = lineitem.columns_to_read_in_successor,
      .right_columns = supplier_nation.columns_to_read_in_successor,
      .left_key = 1,
      .right_key = 1,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "l_orderkey"),
              PqpColumn_(4, DataType::kString, false, "n_name"),
              PqpColumn_(2, DataType::kFloat, false, "l_extendedprice"),
              PqpColumn_(3, DataType::kFloat, false, "l_discount"),
              PqpColumn_(6, DataType::kInt, false, "s_nationkey"),
          },
      .partition_column = 0,
  });
  // Branch B: orders(1994) x customer on custkey.
  const auto orders = GenerateScan({
      .pipeline_id = "pipeline-4",
      .successor_pipeline_id = "pipeline-6",
      .input_objects = ListTableObjects("orders", FileFormat::kParquet),
      .column_ids = {0, 1, 4},
      .filter = std::make_shared<BetweenExpression>(PredicateCondition::kBetweenUpperExclusive,
                                                    PqpColumn_(2, DataType::kString, false, "o_orderdate"),
                                                    Value_("1994-01-01"), Value_("1995-01-01")),
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
              PqpColumn_(1, DataType::kInt, false, "o_custkey"),
          },
      .partition_column = 1,
  });
  const auto customer = GenerateScan({
      .pipeline_id = "pipeline-5",
      .successor_pipeline_id = "pipeline-6",
      .input_objects = ListTableObjects("customer", FileFormat::kParquet),
      .column_ids = {0, 3},
      .partition_column = 0,
  });
  // Left: 0 o_orderkey, 1 o_custkey; right: 2 c_custkey, 3 c_nationkey -> 0 o_orderkey, 1 c_nationkey
  const auto join_customer = GenerateJoin({
      .pipeline_id = "pipeline-6",
      .successor_pipeline_id = "pipeline-7",
      .left_objects = orders.output_objects,
      .right_objects = customer.output_objects,
      .left_columns = orders.columns_to_read_in_successor,
      .right_columns = customer.columns_to_read_in_successor,
      .left_key = 1,
      .right_key = 0,
      .projection =
          {
              PqpColumn_(0, DataType::kInt, false, "o_orderkey"),
              PqpColumn_(3, DataType::kInt, false, "c_nationkey"),
          },
      .partition_column = 0,
  });
  // Branch A x branch B on orderkey. Left: 0 l_orderkey, 1 n_name, 2 l_extendedprice, 3 l_discount, 4 s_nationkey;
  // right: 5 o_orderkey, 6 c_nationkey -> (n_name, revenue), partial sums.
  const auto join_final = GenerateJoin({
      .pipeline_id = "pipeline-7",
      .successor_pipeline_id = "",
      .left_objects = join_supplier.output_objects,
      .right_objects = join_customer.output_objects,
      .left_columns = join_supplier.columns_to_read_in_successor,
      .right_columns = join_customer.columns_to_read_in_successor,
      .left_key = 0,
      .right_key = 0,
      .post_join_filter = std::make_shared<BinaryPredicateExpression>(
          PredicateCondition::kEquals, PqpColumn_(6, DataType::kInt, false, "c_nationkey"),
          PqpColumn_(4, DataType::kInt, false, "s_nationkey")),
      .projection =
          {
              PqpColumn_(1, DataType::kString, false, "n_name"),
              Mul_(PqpColumn_(2, DataType::kFloat, false, "l_extendedprice"),
                   Sub_(Value_(1), PqpColumn_(3, DataType::kFloat, false, "l_discount"))),
          },
      .group_by = {0},
      .aggregates = {Sum_(PqpColumn_(1, DataType::kFloat, false, "revenue"))},
  });
  const auto final_pipeline = GenerateQ5Pipeline8(join_final.output_objects);
  SetAsPredecessorOf(supplier_nation.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(lineitem.pqp_pipeline, join_supplier.pqp_pipeline);
  SetAsPredecessorOf(orders.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(customer.pqp_pipeline, join_customer.pqp_pipeline);
  SetAsPredecessorOf(join_supplier.pqp_pipeline, join_final.pqp_pipeline);
  SetAsPredecessorOf(join_customer.pqp_pipeline, join_final.pqp_pipeline);
  SetAsPredecessorOf(join_final.pqp_pipeline, final_pipeline.pqp_pipeline);
  return FilterNonEmptyPipelines({
      supplier_nation.pqp_pipeline,
      lineitem.pqp_pipeline,
      join_supplier.pqp_pipeline,
      orders.pqp_pipeline,
      customer.pqp_pipeline,
      join_customer.pqp_pipeline,
      join_final.pqp_pipeline,
      final_pipeline.pqp_pipeline,
  });
}

#pragma clang diagnostic pop

}  // namespace skyrise
