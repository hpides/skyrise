#include "operator/abstract_operator.hpp"

#include <chrono>

#include <gtest/gtest.h>

#include "expression/expression_functional.hpp"
#include "expression/value_expression.hpp"
#include "operator/aggregate_hash_operator.hpp"
#include "operator/execution_context.hpp"
#include "operator/filter_operator.hpp"
#include "operator/hash_join_operator.hpp"
#include "operator/join_operator_predicate.hpp"
#include "operator/limit_operator.hpp"
#include "operator/table_wrapper.hpp"
#include "scheduler/worker/fragment_scheduler.hpp"
#include "storage/table/chunk.hpp"
#include "storage/table/table.hpp"
#include "storage/table/value_segment.hpp"

namespace skyrise {

class AbstractOperatorTest : public ::testing::Test {
 protected:
  // Build a single-chunk table with 'row_count' int rows.
  static std::shared_ptr<Table> MakeIntTable(int row_count) {
    std::vector<int> values;
    values.reserve(row_count);
    for (int i = 0; i < row_count; ++i) {
      values.push_back(i);
    }
    const auto segment = std::make_shared<ValueSegment<int>>(std::move(values));
    std::vector<std::shared_ptr<Chunk>> chunks = {std::make_shared<Chunk>(Segments({segment}))};
    const TableColumnDefinitions definitions = {TableColumnDefinition("v", DataType::kInt, false)};
    return std::make_shared<Table>(definitions, std::move(chunks));
  }

  static std::shared_ptr<AbstractExpression> Literal(int64_t n) { return std::make_shared<ValueExpression>(n); }
};

// 1. Unary operator: RightInput() must be nullptr.
TEST_F(AbstractOperatorTest, RightInputReturnsNullForUnaryOperator) {
  const auto table = MakeIntTable(5);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto op = std::make_shared<LimitOperator>(wrapper, Literal(10));

  EXPECT_EQ(op->RightInput(), nullptr);
  EXPECT_NE(op->LeftInput(), nullptr);
}

// 2. Description defaults to Name() when not overridden.
TEST_F(AbstractOperatorTest, DescriptionDefaultsToName) {
  const auto table = MakeIntTable(5);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  // TableWrapper does not override Description(), so it falls back to Name().
  EXPECT_EQ(wrapper->Description(DescriptionMode::kSingleLine), wrapper->Name());
}

// 3. GetAllSubOperators post-order for unary chain: [wrapper, limit].
TEST_F(AbstractOperatorTest, GetAllSubOperatorsPostOrderUnary) {
  const auto table = MakeIntTable(3);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto limit = std::make_shared<LimitOperator>(wrapper, Literal(2));

  const auto sub_ops = limit->GetAllSubOperators();
  ASSERT_EQ(sub_ops.size(), 2u);
  // Post-order: inputs before the operator itself.
  EXPECT_EQ(sub_ops[0], wrapper);
  EXPECT_EQ(sub_ops[1], limit);
}

// 4. GetAllSubOperators post-order for binary tree: [left_wrapper, right_wrapper, join].
TEST_F(AbstractOperatorTest, GetAllSubOperatorsPostOrderBinary) {
  const auto left_table = MakeIntTable(4);
  const auto right_table = MakeIntTable(4);
  const auto wrapper_left = std::make_shared<TableWrapper>(left_table);
  const auto wrapper_right = std::make_shared<TableWrapper>(right_table);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });

  const auto join_op = std::make_shared<HashJoinOperator>(wrapper_left, wrapper_right, predicate, JoinMode::kInner);

  const auto sub_ops = join_op->GetAllSubOperators();
  ASSERT_EQ(sub_ops.size(), 3u);
  // Post-order: left subtree, right subtree, root.
  EXPECT_EQ(sub_ops[0], wrapper_left);
  EXPECT_EQ(sub_ops[1], wrapper_right);
  EXPECT_EQ(sub_ops[2], join_op);
}

// 5. Execute() populates per-operator performance data for a unary operator.
TEST_F(AbstractOperatorTest, PerformanceDataPopulatedForUnaryOperator) {
  const auto table = MakeIntTable(5);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto limit = std::make_shared<LimitOperator>(wrapper, Literal(2));

  wrapper->Execute();
  limit->Execute();

  const auto& performance_data = limit->GetPerformanceData();
  EXPECT_EQ(performance_data.input_row_count_left, 5u);   // wrapper output
  EXPECT_EQ(performance_data.input_row_count_right, 0u);  // unary: no right input
  EXPECT_EQ(performance_data.output_row_count, 2u);       // limited to 2 rows
  EXPECT_GE(performance_data.walltime.count(), 0);        // wall-clock captured
  EXPECT_GT(performance_data.input_bytes_left, 0u);
  EXPECT_EQ(performance_data.input_bytes_right, 0u);  // unary: no right input
  EXPECT_GT(performance_data.output_bytes, 0u);
}

// 6. Execute() records both input cardinalities for a binary operator.
TEST_F(AbstractOperatorTest, PerformanceDataPopulatedForBinaryOperator) {
  const auto left_table = MakeIntTable(4);
  const auto right_table = MakeIntTable(4);
  const auto wrapper_left = std::make_shared<TableWrapper>(left_table);
  const auto wrapper_right = std::make_shared<TableWrapper>(right_table);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_op = std::make_shared<HashJoinOperator>(wrapper_left, wrapper_right, predicate, JoinMode::kInner);

  wrapper_left->Execute();
  wrapper_right->Execute();
  join_op->Execute();

  const auto& performance_data = join_op->GetPerformanceData();
  EXPECT_EQ(performance_data.input_row_count_left, 4u);
  EXPECT_EQ(performance_data.input_row_count_right, 4u);
  // Both tables hold {0,1,2,3}; the inner join on equal keys yields 4 matched rows.
  EXPECT_EQ(performance_data.output_row_count, 4u);
  EXPECT_GT(performance_data.input_bytes_left, 0u);
  EXPECT_GT(performance_data.input_bytes_right, 0u);
  EXPECT_GT(performance_data.output_bytes, 0u);
  // The input-side figures are taken from the producers' own output statistics rather than recomputed, so they must
  // match exactly.
  EXPECT_EQ(performance_data.input_bytes_left, wrapper_left->GetPerformanceData().output_bytes);
  EXPECT_EQ(performance_data.input_bytes_right, wrapper_right->GetPerformanceData().output_bytes);
  EXPECT_EQ(performance_data.input_row_count_left, wrapper_left->GetPerformanceData().output_row_count);
  EXPECT_EQ(performance_data.input_row_count_right, wrapper_right->GetPerformanceData().output_row_count);
}

// 7. OperatorPerformanceData::ToJson emits all fields.
TEST_F(AbstractOperatorTest, OperatorPerformanceDataToJson) {
  OperatorPerformanceData performance_data;
  performance_data.walltime = std::chrono::nanoseconds{1234};
  performance_data.input_row_count_left = 10;
  performance_data.input_row_count_right = 20;
  performance_data.output_row_count = 5;
  performance_data.input_bytes_left = 100;
  performance_data.input_bytes_right = 200;
  performance_data.output_bytes = 50;

  // Bind the JsonValue to a named variable: JsonView is a non-owning view, so viewing a temporary would dangle.
  const auto json = performance_data.ToJson();
  const auto view = json.View();
  EXPECT_EQ(view.GetInt64("walltime_ns"), 1234);
  EXPECT_EQ(view.GetInt64("input_row_count_left"), 10);
  EXPECT_EQ(view.GetInt64("input_row_count_right"), 20);
  EXPECT_EQ(view.GetInt64("output_row_count"), 5);
  EXPECT_EQ(view.GetInt64("input_bytes_left"), 100);
  EXPECT_EQ(view.GetInt64("input_bytes_right"), 200);
  EXPECT_EQ(view.GetInt64("output_bytes"), 50);
}

// Regression: a filter whose predicate reads a nullable column that a join materialized without a NULL vector
// (no value was NULL) used to dereference the segment's absent null vector and fail with bad_alloc. Mirrors TPC-H
// Q17: (partkey, quantity, price) ⋈ (partkey, avg) on partkey, then quantity < 0.2 * avg, then SUM(price).
TEST_F(AbstractOperatorTest, FilterOnNullableJoinColumnWithoutNullVector) {
  // NOLINTNEXTLINE(google-build-using-namespace)
  using namespace expression_functional;  // NOLINT(google-build-using-namespace)
  const auto context = std::make_shared<OperatorExecutionContext>(nullptr, nullptr,
                                                                  [] { return std::make_shared<FragmentScheduler>(); });

  TableColumnDefinitions left_columns;
  left_columns.emplace_back("l_partkey", DataType::kInt, false);
  left_columns.emplace_back("l_quantity", DataType::kFloat, false);
  left_columns.emplace_back("l_extendedprice", DataType::kFloat, false);
  const auto left = std::make_shared<Table>(left_columns);
  std::vector<int32_t> keys;
  std::vector<float> quantities;
  std::vector<float> prices;
  for (int i = 0; i < 1000; ++i) {
    keys.push_back(i % 20);
    quantities.push_back(static_cast<float>(1 + (i % 50)));
    prices.push_back(10.0f);
  }
  left->AppendChunk(Segments{
      std::make_shared<ValueSegment<int32_t>>(std::move(keys)),
      std::make_shared<ValueSegment<float>>(std::move(quantities)),
      std::make_shared<ValueSegment<float>>(std::move(prices)),
  });

  // The averages column is declared nullable, as an aggregate's output is, but its segment carries no NULL vector.
  TableColumnDefinitions right_columns;
  right_columns.emplace_back("l_partkey", DataType::kInt, false);
  right_columns.emplace_back("avg_qty", DataType::kDouble, true);
  const auto right = std::make_shared<Table>(right_columns);
  std::vector<int32_t> right_keys;
  right_keys.reserve(20);
  for (int i = 0; i < 20; ++i) {
    right_keys.push_back(i);
  }
  right->AppendChunk(Segments{
      std::make_shared<ValueSegment<int32_t>>(std::move(right_keys)),
      std::make_shared<ValueSegment<double>>(std::vector<double>(20, 25.5)),
  });

  const auto wrapper_left = std::make_shared<TableWrapper>(left);
  const auto wrapper_right = std::make_shared<TableWrapper>(right);
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<HashJoinOperator>(wrapper_left, wrapper_right, predicate, JoinMode::kInner);
  const auto filter = std::make_shared<FilterOperator>(
      join, LessThan_(PqpColumn_(1, DataType::kFloat, false, "l_quantity"),
                      Mul_(Value_(0.2), PqpColumn_(4, DataType::kDouble, true, "avg_qty"))));
  const auto aggregate =
      std::make_shared<AggregateHashOperator>(filter,
                                              std::vector<std::shared_ptr<AggregateExpression>>{
                                                  Sum_(PqpColumn_(2, DataType::kFloat, false, "l_extendedprice")),
                                              },
                                              std::vector<ColumnId>{});

  wrapper_left->Execute(context);
  wrapper_right->Execute(context);
  join->Execute(context);
  ASSERT_EQ(join->GetOutput()->RowCount(), 1000u);
  filter->Execute(context);
  // 0.2 * 25.5 = 5.1: quantities 1..5 qualify, i.e. 5 of every 50 rows.
  EXPECT_EQ(filter->GetOutput()->RowCount(), 100u);
  aggregate->Execute(context);
  ASSERT_EQ(aggregate->GetOutput()->RowCount(), 1u);
  EXPECT_DOUBLE_EQ(std::get<double>((*aggregate->GetOutput()->GetChunk(0)->GetSegment(0))[0]), 1000.0);
}

}  // namespace skyrise
