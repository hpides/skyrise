#include "operator/sorted_merge_join_operator.hpp"

#include <array>

#include <gtest/gtest.h>

#include "operator/alias_operator.hpp"
#include "operator/join_operator_predicate.hpp"
#include "operator/table_wrapper.hpp"
#include "storage/table/chunk.hpp"
#include "storage/table/table.hpp"
#include "storage/table/value_segment.hpp"

namespace skyrise {

/**
 * Fixture:
 *   table_left_  : int "a" [1,2,3,4], string "b" ["p","q","r","s"]
 *   table_right_ : int "d" [2,3,4,5], string "c" ["x","y","z","w"]
 *
 * Both join columns sorted ascending within the single chunk.
 * Inner join on a==d yields 3 matches: 2,3,4.
 * Left-only dangling: row with a=1.
 * Right-only dangling: row with d=5.
 */
class SortedMergeJoinOperatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // ---- left table ----
    std::vector<int> left_int = {1, 2, 3, 4};
    std::vector<std::string> left_str = {"p", "q", "r", "s"};

    const auto seg_int_left = std::make_shared<ValueSegment<int>>(std::move(left_int));
    const auto seg_str_left = std::make_shared<ValueSegment<std::string>>(std::move(left_str));

    std::vector<std::shared_ptr<Chunk>> chunk_left = {std::make_shared<Chunk>(Segments({seg_int_left, seg_str_left}))};

    const TableColumnDefinitions defs_left = {
        TableColumnDefinition("a", DataType::kInt, false),
        TableColumnDefinition("b", DataType::kString, false),
    };
    table_left_ = std::make_shared<Table>(defs_left, std::move(chunk_left));

    // ---- right table ----
    std::vector<int> right_int = {2, 3, 4, 5};
    std::vector<std::string> right_str = {"x", "y", "z", "w"};

    const auto seg_int_right = std::make_shared<ValueSegment<int>>(std::move(right_int));
    const auto seg_str_right = std::make_shared<ValueSegment<std::string>>(std::move(right_str));

    std::vector<std::shared_ptr<Chunk>> chunk_right = {
        std::make_shared<Chunk>(Segments({seg_int_right, seg_str_right})),
    };

    const TableColumnDefinitions defs_right = {
        TableColumnDefinition("d", DataType::kInt, false),
        TableColumnDefinition("c", DataType::kString, false),
    };
    table_right_ = std::make_shared<Table>(defs_right, std::move(chunk_right));
  }

  // Helper: run the join and return the result table
  std::shared_ptr<const Table> RunJoin(JoinMode mode) {
    const auto wrapper_left = std::make_shared<TableWrapper>(table_left_);
    const auto wrapper_right = std::make_shared<TableWrapper>(table_right_);

    const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
        .column_id_left = 0,
        .column_id_right = 0,
        .predicate_condition = PredicateCondition::kEquals,
    });

    const auto join_op = std::make_shared<SortedMergeJoinOperator>(wrapper_left, wrapper_right, predicate, mode);

    wrapper_left->Execute();
    wrapper_right->Execute();
    join_op->Execute();

    return join_op->GetOutput();
  }

  std::shared_ptr<Table> table_left_;
  std::shared_ptr<Table> table_right_;
};

// 1. Inner join: 3 matching rows (a/d in {2,3,4}), 4 columns
TEST_F(SortedMergeJoinOperatorTest, InnerJoin) {
  const auto result = RunJoin(JoinMode::kInner);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->GetColumnCount(), 4u);
  EXPECT_EQ(result->RowCount(), 3u);

  // Spot-check: column 0 (a) values should be {2,3,4}
  const auto& chunk = result->GetChunk(0);
  const auto int_seg = std::dynamic_pointer_cast<ValueSegment<int>>(chunk->GetSegment(0));
  ASSERT_NE(int_seg, nullptr);
  const auto& vals = int_seg->Values();
  EXPECT_EQ(vals.size(), 3u);
  for (const int v : vals) {
    EXPECT_TRUE(v == 2 || v == 3 || v == 4);
  }
}

TEST_F(SortedMergeJoinOperatorTest, ReleasesInputsAndCanExecuteAgain) {
  const auto left_source = std::make_shared<TableWrapper>(table_left_);
  const auto right_source = std::make_shared<TableWrapper>(table_right_);
  const auto left =
      std::make_shared<AliasOperator>(left_source, std::vector<ColumnId>{0, 1}, std::vector<std::string>{"a", "b"});
  const auto right =
      std::make_shared<AliasOperator>(right_source, std::vector<ColumnId>{0, 1}, std::vector<std::string>{"d", "c"});
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<SortedMergeJoinOperator>(left, right, predicate, JoinMode::kInner);
  left_source->Execute();
  right_source->Execute();

  for (size_t execution = 0; execution < 2; ++execution) {
    left->Execute();
    right->Execute();
    const std::weak_ptr<const Table> left_table = left->GetOutput();
    const std::weak_ptr<const Table> right_table = right->GetOutput();
    join->Execute();
    ASSERT_NE(join->GetOutput(), nullptr);
    EXPECT_EQ(join->GetOutput()->RowCount(), 3);
    left->ClearOutput();
    right->ClearOutput();
    EXPECT_TRUE(left_table.expired());
    EXPECT_TRUE(right_table.expired());
  }
}

// 2. Left outer join: 3 matched + 1 left-dangling (a=1) = 4 rows
TEST_F(SortedMergeJoinOperatorTest, LeftOuterJoin) {
  const auto result = RunJoin(JoinMode::kLeftOuter);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->GetColumnCount(), 4u);
  EXPECT_EQ(result->RowCount(), 4u);
}

// 3. Right outer join: 3 matched + 1 right-dangling (d=5) = 4 rows
TEST_F(SortedMergeJoinOperatorTest, RightOuterJoin) {
  const auto result = RunJoin(JoinMode::kRightOuter);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->GetColumnCount(), 4u);
  EXPECT_EQ(result->RowCount(), 4u);
}

// 4. Full outer join: 3 matched + 1 left-dangling + 1 right-dangling = 5 rows
TEST_F(SortedMergeJoinOperatorTest, FullOuterJoin) {
  const auto result = RunJoin(JoinMode::kFullOuter);

  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->GetColumnCount(), 4u);
  EXPECT_EQ(result->RowCount(), 5u);
}

TEST_F(SortedMergeJoinOperatorTest, NameReturnsCorrectStringPerJoinMode) {
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });

  struct JoinModeTestCase {
    JoinMode mode;
    std::string expected_name;
  };
  const std::array cases = {
      JoinModeTestCase{.mode = JoinMode::kInner, .expected_name = "InnerSortedMergeJoin"},
      JoinModeTestCase{.mode = JoinMode::kLeftOuter, .expected_name = "LeftOuterSortedMergeJoin"},
      JoinModeTestCase{.mode = JoinMode::kRightOuter, .expected_name = "RightOuterSortedMergeJoin"},
      JoinModeTestCase{.mode = JoinMode::kFullOuter, .expected_name = "FullOuterSortedMergeJoin"},
  };

  for (const auto& [mode, expected] : cases) {
    const auto wrapper_left = std::make_shared<TableWrapper>(table_left_);
    const auto wrapper_right = std::make_shared<TableWrapper>(table_right_);
    const auto op = std::make_shared<SortedMergeJoinOperator>(wrapper_left, wrapper_right, predicate, mode);
    EXPECT_EQ(op->Name(), expected) << "Failed for mode: " << static_cast<int>(mode);
  }
}

TEST_F(SortedMergeJoinOperatorTest, InnerJoinHandlesDuplicateLeftKeys) {
  // left int column = {1, 2, 2, 3}, right int column = {2, 3}
  // Inner join on column 0 should yield 3 rows: (2,2), (2,2), (3,3).
  std::vector<int> left_int = {1, 2, 2, 3};
  const auto seg_left = std::make_shared<ValueSegment<int>>(std::move(left_int));
  std::vector<std::shared_ptr<Chunk>> chunks_left = {std::make_shared<Chunk>(Segments({seg_left}))};
  const TableColumnDefinitions defs_left = {TableColumnDefinition("a", DataType::kInt, false)};
  const auto tbl_left = std::make_shared<Table>(defs_left, std::move(chunks_left));

  std::vector<int> right_int = {2, 3};
  const auto seg_right = std::make_shared<ValueSegment<int>>(std::move(right_int));
  std::vector<std::shared_ptr<Chunk>> chunks_right = {std::make_shared<Chunk>(Segments({seg_right}))};
  const TableColumnDefinitions defs_right = {TableColumnDefinition("b", DataType::kInt, false)};
  const auto tbl_right = std::make_shared<Table>(defs_right, std::move(chunks_right));

  const auto wrapper_left = std::make_shared<TableWrapper>(tbl_left);
  const auto wrapper_right = std::make_shared<TableWrapper>(tbl_right);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });

  const auto join_op =
      std::make_shared<SortedMergeJoinOperator>(wrapper_left, wrapper_right, predicate, JoinMode::kInner);

  wrapper_left->Execute();
  wrapper_right->Execute();
  join_op->Execute();

  const auto result = join_op->GetOutput();
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->RowCount(), 3u);

  // Verify join-column values are {2, 2, 3} in the output (column 0 = left side).
  const auto& chunk = result->GetChunk(0);
  const auto int_seg = std::dynamic_pointer_cast<ValueSegment<int>>(chunk->GetSegment(0));
  ASSERT_NE(int_seg, nullptr);
  const auto& vals = int_seg->Values();
  ASSERT_EQ(vals.size(), 3u);
  EXPECT_EQ(vals[0], 2);
  EXPECT_EQ(vals[1], 2);
  EXPECT_EQ(vals[2], 3);
}

TEST_F(SortedMergeJoinOperatorTest, RejectsUnsupportedJoinModesAtConstruction) {
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const std::array unsupported_modes = {
      JoinMode::kSemi,
      JoinMode::kAntiNullAsFalse,
      JoinMode::kAntiNullAsTrue,
      JoinMode::kCross,
  };

  for (const auto mode : unsupported_modes) {
    EXPECT_THROW(
        std::make_shared<SortedMergeJoinOperator>(std::make_shared<TableWrapper>(table_left_),
                                                  std::make_shared<TableWrapper>(table_right_), predicate, mode),
        std::logic_error)
        << "Failed for mode: " << static_cast<int>(mode);
  }
}

}  // namespace skyrise
