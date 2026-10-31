#include "compiler/physical_query_plan/pqp_serialization.hpp"

#include <set>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "compiler/physical_query_plan/operator_proxy/abstract_operator_proxy.hpp"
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
#include "compiler/physical_query_plan/operator_proxy/union_operator_proxy.hpp"
#include "expression/expression_functional.hpp"
#include "expression/pqp_column_expression.hpp"
#include "operator/join_operator_predicate.hpp"
#include "operator/partitioning_function.hpp"
#include "types.hpp"

namespace skyrise {

using namespace skyrise::expression_functional;  // NOLINT(google-build-using-namespace)

class PqpSerializationTest : public ::testing::Test {
 protected:
  const std::vector<ObjectReference> source_objects_ = {
      ObjectReference("import_bucket", "a.orc"),
      ObjectReference("import_bucket", "b.orc"),
      ObjectReference("import_bucket", "c.orc"),
  };
  const std::vector<ColumnId> column_ids_ = {ColumnId{1}, ColumnId{3}};
  const ObjectReference target_object_{"test_bucket", "target_key"};
};

TEST_F(PqpSerializationTest, SingleOperatorProxy) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const std::string comment = "This is a test comment";
  import_proxy->SetComment(comment);

  const std::string serialized_proxy = SerializePqp(import_proxy);
  const auto deserialized_proxy = DeserializePqp(serialized_proxy);

  const auto deserialized_import_proxy = std::dynamic_pointer_cast<ImportOperatorProxy>(deserialized_proxy);
  ASSERT_TRUE(deserialized_import_proxy);
  EXPECT_EQ(deserialized_import_proxy->InputNodeCount(), 0);
  EXPECT_EQ(deserialized_import_proxy->Comment(), comment);

  EXPECT_EQ(serialized_proxy, SerializePqp(deserialized_proxy));
}

TEST_F(PqpSerializationTest, LinearOperatorChain) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto filter_proxy = FilterOperatorProxy::Make(
      GreaterThanEquals_(PqpColumn_(ColumnId{0}, DataType::kLong, false, "a"), 100), import_proxy);
  const auto export_proxy = ExportOperatorProxy::Make(target_object_, FileFormat::kOrc, false, filter_proxy);

  const std::string serialized_proxy = SerializePqp(export_proxy);
  const auto deserialized_proxy = DeserializePqp(serialized_proxy);

  const auto deserialized_export_proxy = std::dynamic_pointer_cast<ExportOperatorProxy>(deserialized_proxy);
  ASSERT_TRUE(deserialized_export_proxy);
  ASSERT_EQ(deserialized_export_proxy->InputNodeCount(), 1);

  const auto deserialized_filter_proxy =
      std::dynamic_pointer_cast<FilterOperatorProxy>(deserialized_export_proxy->LeftInput());
  ASSERT_TRUE(deserialized_filter_proxy);
  ASSERT_EQ(deserialized_filter_proxy->InputNodeCount(), 1);

  const auto deserialized_import_proxy =
      std::dynamic_pointer_cast<ImportOperatorProxy>(deserialized_filter_proxy->LeftInput());
  ASSERT_TRUE(deserialized_import_proxy);
  ASSERT_EQ(deserialized_import_proxy->InputNodeCount(), 0);

  EXPECT_EQ(serialized_proxy, SerializePqp(deserialized_proxy));
}

TEST_F(PqpSerializationTest, OperatorTree) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto filter_proxy_1 =
      FilterOperatorProxy::Make(LessThanEquals_(PqpColumn_(ColumnId{1}, DataType::kLong, false, "a"), 0), import_proxy);
  const auto filter_proxy_2 = FilterOperatorProxy::Make(
      GreaterThanEquals_(PqpColumn_(ColumnId{0}, DataType::kLong, false, "a"), 100), import_proxy);
  const auto union_all_proxy = UnionOperatorProxy::Make(SetOperationMode::kAll, filter_proxy_1, filter_proxy_2);

  const std::string serialized_proxy = SerializePqp(union_all_proxy);
  const auto deserialized_proxy = DeserializePqp(serialized_proxy);

  const auto deserialized_union_all_proxy = std::dynamic_pointer_cast<UnionOperatorProxy>(deserialized_proxy);
  ASSERT_TRUE(deserialized_union_all_proxy);
  ASSERT_EQ(deserialized_union_all_proxy->InputNodeCount(), 2);

  const auto deserialized_filter_proxy_1 = deserialized_union_all_proxy->LeftInput();
  ASSERT_TRUE(deserialized_filter_proxy_1);
  ASSERT_EQ(deserialized_filter_proxy_1->InputNodeCount(), 1);

  const auto deserialized_filter_proxy_2 = deserialized_union_all_proxy->RightInput();
  ASSERT_TRUE(deserialized_filter_proxy_2);
  ASSERT_EQ(deserialized_filter_proxy_2->InputNodeCount(), 1);

  EXPECT_NE(deserialized_filter_proxy_1, deserialized_filter_proxy_2);
  EXPECT_EQ(deserialized_filter_proxy_1->LeftInput(), deserialized_filter_proxy_2->LeftInput());

  const auto deserialized_import_proxy =
      std::dynamic_pointer_cast<ImportOperatorProxy>(deserialized_filter_proxy_1->LeftInput());
  ASSERT_TRUE(deserialized_import_proxy);
  EXPECT_EQ(deserialized_import_proxy->InputNodeCount(), 0);

  EXPECT_EQ(serialized_proxy, SerializePqp(deserialized_union_all_proxy));
}

TEST_F(PqpSerializationTest, CyclicGraph) {
  // In practise, we always have directed acyclic graphs. Therefore, this example is theoretical and solely for testing.
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto filter_proxy = FilterOperatorProxy::Make(
      GreaterThanEquals_(PqpColumn_(ColumnId{0}, DataType::kLong, false, "a"), 100), import_proxy);
  const auto export_proxy = ExportOperatorProxy::Make(target_object_, FileFormat::kOrc, false, filter_proxy);
  import_proxy->SetLeftInput(export_proxy);

  const std::string serialized_proxy = SerializePqp(export_proxy);
  const auto deserialized_proxy = DeserializePqp(serialized_proxy);

  EXPECT_EQ(deserialized_proxy->LeftInput()->LeftInput()->LeftInput(), deserialized_proxy);
}

// Plan 7: Round-trip serialization across all non-trivial OperatorTypes.
// Each test verifies that SerializePqp -> DeserializePqp -> SerializePqp is
// idempotent and that the deserialized node has the correct concrete type.

TEST_F(PqpSerializationTest, RoundTripAggregateProxy) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const std::vector<ColumnId> group_by = {ColumnId{0}};
  const auto b_col = PqpColumn_(ColumnId{1}, DataType::kLong, false, "b");
  const auto aggregate_proxy = AggregateOperatorProxy::Make(group_by, ExpressionVector_(Sum_(b_col)), import_proxy);

  const std::string serialized = SerializePqp(aggregate_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<AggregateOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

TEST_F(PqpSerializationTest, RoundTripAliasProxy) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto alias_proxy =
      AliasOperatorProxy::Make(std::vector<ColumnId>{ColumnId{0}}, std::vector<std::string>{"alias_a"}, import_proxy);

  const std::string serialized = SerializePqp(alias_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<AliasOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

TEST_F(PqpSerializationTest, RoundTripHashJoinProxy) {
  const auto import_left = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto import_right = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary;
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, predicate, empty_secondary, OperatorType::kHashJoin,
                                                  import_left, import_right);
  join_proxy->SetImplementation(OperatorType::kHashJoin);

  const std::string serialized = SerializePqp(join_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<JoinOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

TEST_F(PqpSerializationTest, RoundTripSortMergeJoinProxy) {
  const auto import_left = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto import_right = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const std::vector<std::shared_ptr<JoinOperatorPredicate>> empty_secondary;
  const auto join_proxy = JoinOperatorProxy::Make(JoinMode::kInner, predicate, empty_secondary,
                                                  OperatorType::kSortMergeJoin, import_left, import_right);
  join_proxy->SetImplementation(OperatorType::kSortMergeJoin);

  const std::string serialized = SerializePqp(join_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<JoinOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

TEST_F(PqpSerializationTest, RoundTripLimitProxy) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto limit_proxy = LimitOperatorProxy::Make(Value_(10), import_proxy);

  const std::string serialized = SerializePqp(limit_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<LimitOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

TEST_F(PqpSerializationTest, RoundTripPartitionProxy) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto partitioning_function =
      std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{ColumnId{0}}, /*partition_count=*/4);
  const auto partition_proxy = PartitionOperatorProxy::Make(partitioning_function, false, import_proxy);

  const std::string serialized = SerializePqp(partition_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<PartitionOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

TEST_F(PqpSerializationTest, RoundTripProjectionProxy) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const auto col_expr = PqpColumn_(ColumnId{0}, DataType::kLong, false, "a");
  const auto projection_proxy = ProjectionOperatorProxy::Make(ExpressionVector_(col_expr), import_proxy);

  const std::string serialized = SerializePqp(projection_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<ProjectionOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

TEST_F(PqpSerializationTest, RoundTripSortProxy) {
  const auto import_proxy = ImportOperatorProxy::Make(source_objects_, column_ids_);
  const std::vector<SortColumnDefinition> sort_defs = {SortColumnDefinition(ColumnId{0}, SortMode::kAscending)};
  const auto sort_proxy = SortOperatorProxy::Make(sort_defs, import_proxy);

  const std::string serialized = SerializePqp(sort_proxy);
  const auto deserialized = DeserializePqp(serialized);
  ASSERT_TRUE(std::dynamic_pointer_cast<SortOperatorProxy>(deserialized));
  EXPECT_EQ(serialized, SerializePqp(deserialized));
}

}  // namespace skyrise
