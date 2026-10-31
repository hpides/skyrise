#include "operator/limit_operator.hpp"

#include <gtest/gtest.h>

#include "expression/value_expression.hpp"
#include "operator/table_wrapper.hpp"
#include "storage/table/chunk.hpp"
#include "storage/table/table.hpp"
#include "storage/table/value_segment.hpp"

namespace skyrise {

class LimitOperatorTest : public ::testing::Test {
 protected:
  // Build a single-chunk table with 'row_count' int rows valued 0..row_count-1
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

// 1. limit > row count: all rows kept
TEST_F(LimitOperatorTest, KeepAllRowsWhenLimitGreaterThanRowCount) {
  const auto table = MakeIntTable(5);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto op = std::make_shared<LimitOperator>(wrapper, Literal(10));

  wrapper->Execute();
  op->Execute();

  ASSERT_NE(op->GetOutput(), nullptr);
  EXPECT_EQ(op->GetOutput()->RowCount(), 5u);
  EXPECT_EQ(op->GetOutput()->GetColumnCount(), 1u);
}

// 2. limit < row count: output trimmed to limit
TEST_F(LimitOperatorTest, TrimToLimitWhenLessThanRowCount) {
  const auto table = MakeIntTable(10);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto op = std::make_shared<LimitOperator>(wrapper, Literal(3));

  wrapper->Execute();
  op->Execute();

  ASSERT_NE(op->GetOutput(), nullptr);
  EXPECT_EQ(op->GetOutput()->RowCount(), 3u);
}

// 3. limit == 0: empty output, schema preserved
TEST_F(LimitOperatorTest, ZeroLimitProducesEmptyTable) {
  const auto table = MakeIntTable(5);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto op = std::make_shared<LimitOperator>(wrapper, Literal(0));

  wrapper->Execute();
  op->Execute();

  ASSERT_NE(op->GetOutput(), nullptr);
  EXPECT_EQ(op->GetOutput()->RowCount(), 0u);
  EXPECT_EQ(op->GetOutput()->GetColumnCount(), 1u);
}

// 4. negative limit fires Assert
TEST_F(LimitOperatorTest, NegativeLimitAsserts) {
  const auto table = MakeIntTable(5);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto op = std::make_shared<LimitOperator>(wrapper, Literal(-1));

  wrapper->Execute();
  EXPECT_THROW(op->Execute(), std::exception);
}

// 5. Regression: a 32-bit (kInt) row-count literal must not crash. TPC-H Q3 builds its LIMIT with
// Value_(int32_t{10}); the operator previously hard-requested int64_t from the ExpressionEvaluator, which matches the
// AllTypeVariant alternative exactly, so a kInt literal aborted ("Cannot evaluate ValueExpression to requested type
// Result.") — a SIGSEGV in release builds. LimitOperator now evaluates at the literal's own integer width.
TEST_F(LimitOperatorTest, Int32RowCountLiteralIsAccepted) {
  const auto table = MakeIntTable(10);
  const auto wrapper = std::make_shared<TableWrapper>(table);
  const auto op = std::make_shared<LimitOperator>(wrapper, std::make_shared<ValueExpression>(int32_t{3}));

  wrapper->Execute();
  op->Execute();

  ASSERT_NE(op->GetOutput(), nullptr);
  EXPECT_EQ(op->GetOutput()->RowCount(), 3u);
}

}  // namespace skyrise
