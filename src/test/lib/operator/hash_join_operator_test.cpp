#include "operator/hash_join_operator.hpp"

#include <optional>

#include <gtest/gtest.h>

#include "operator/alias_operator.hpp"
#include "operator/table_wrapper.hpp"
#include "storage/table/chunk.hpp"
#include "storage/table/table.hpp"
#include "storage/table/value_segment.hpp"

namespace skyrise {
namespace {

std::shared_ptr<Table> MakeSingleColumnIntTable(std::vector<std::vector<int>> value_chunks) {
  std::vector<std::shared_ptr<Chunk>> chunks;
  chunks.reserve(value_chunks.size());
  for (auto& values : value_chunks) {
    chunks.emplace_back(std::make_shared<Chunk>(Segments{std::make_shared<ValueSegment<int>>(std::move(values))}));
  }

  return std::make_shared<Table>(TableColumnDefinitions{TableColumnDefinition("value", DataType::kInt, false)},
                                 std::move(chunks));
}

std::shared_ptr<Table> MakeSingleNullableColumnIntTable(
    const std::vector<std::vector<std::optional<int>>>& value_chunks) {
  std::vector<std::shared_ptr<Chunk>> chunks;
  chunks.reserve(value_chunks.size());
  for (const auto& nullable_values : value_chunks) {
    std::vector<int> values;
    std::vector<bool> null_values;
    values.reserve(nullable_values.size());
    null_values.reserve(nullable_values.size());
    for (const auto& value : nullable_values) {
      values.emplace_back(value.value_or(0));
      null_values.emplace_back(!value.has_value());
    }

    chunks.emplace_back(std::make_shared<Chunk>(Segments{
        std::make_shared<ValueSegment<int>>(std::move(values), std::move(null_values)),
    }));
  }

  return std::make_shared<Table>(TableColumnDefinitions{TableColumnDefinition("value", DataType::kInt, true)},
                                 std::move(chunks));
}

std::shared_ptr<const Table> ExecuteSingleColumnJoin(const std::shared_ptr<Table>& left_table,
                                                     const std::shared_ptr<Table>& right_table,
                                                     const JoinMode join_mode) {
  const auto left_wrapper = std::make_shared<TableWrapper>(left_table);
  const auto right_wrapper = std::make_shared<TableWrapper>(right_table);
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 0,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<HashJoinOperator>(left_wrapper, right_wrapper, predicate, join_mode);

  left_wrapper->Execute();
  right_wrapper->Execute();
  join->Execute();
  return join->GetOutput();
}

std::vector<std::optional<int>> ReadSingleIntColumn(const std::shared_ptr<const Table>& table) {
  std::vector<std::optional<int>> values;
  values.reserve(table->RowCount());
  for (ChunkId chunk_id = 0; chunk_id < table->ChunkCount(); ++chunk_id) {
    const auto chunk = table->GetChunk(chunk_id);
    const auto segment = std::dynamic_pointer_cast<ValueSegment<int>>(chunk->GetSegment(0));
    for (ChunkOffset chunk_offset = 0; chunk_offset < chunk->Size(); ++chunk_offset) {
      if (segment->IsNull(chunk_offset)) {
        values.emplace_back(std::nullopt);
      } else {
        values.emplace_back(segment->Values()[chunk_offset]);
      }
    }
  }
  return values;
}

}  // namespace

class HashJoinOperatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::vector<int> values_int_left = {0, 1, 2, 3, 4, 5};
    std::vector<std::string> values_string_left = {"a", "b", "c", "d", "e", "f"};

    const auto value_segment_int_left = std::make_shared<ValueSegment<int>>(std::move(values_int_left));
    const auto value_segment_string_left = std::make_shared<ValueSegment<std::string>>(std::move(values_string_left));

    std::vector<std::shared_ptr<Chunk>> chunk_left = {
        std::make_shared<Chunk>(Segments({value_segment_int_left, value_segment_string_left})),
    };

    const TableColumnDefinitions definitions_left = {
        TableColumnDefinition("a", DataType::kInt, false),
        TableColumnDefinition("b", DataType::kString, false),
    };
    table_left_ = std::make_shared<Table>(definitions_left, std::move(chunk_left));

    std::vector<std::string> values_string_right = {"g", "h", "i", "j", "k", "l", "m", "n", "o"};
    std::vector<int> values_int_right = {9, 0, 8, 1, 7, 3, 6, 4, 5};

    const auto value_segment_string_right = std::make_shared<ValueSegment<std::string>>(std::move(values_string_right));
    const auto value_segment_int_right = std::make_shared<ValueSegment<int>>(std::move(values_int_right));

    std::vector<std::shared_ptr<Chunk>> chunk_right = {
        std::make_shared<Chunk>(Segments({value_segment_string_right, value_segment_int_right})),
    };

    const TableColumnDefinitions definitions_right = {
        TableColumnDefinition("c", DataType::kString, false),
        TableColumnDefinition("d", DataType::kInt, false),
    };
    table_right_ = std::make_shared<Table>(definitions_right, std::move(chunk_right));
  }

  std::shared_ptr<Table> table_left_;
  std::shared_ptr<Table> table_right_;
};

TEST_F(HashJoinOperatorTest, InnerJoin) {
  const auto table_wrapper_left = std::make_shared<TableWrapper>(table_left_);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator =
      std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate, JoinMode::kInner);

  EXPECT_EQ(join_operator->Name(), "InnerHashJoin");

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto result = join_operator->GetOutput();

  EXPECT_EQ(result->ChunkCount(), 1);
  EXPECT_EQ(result->GetColumnCount(), 4);
  EXPECT_EQ(result->RowCount(), 5);
}

TEST_F(HashJoinOperatorTest, ReleasesInputsAndCanExecuteAgain) {
  const auto left_source = std::make_shared<TableWrapper>(table_left_);
  const auto right_source = std::make_shared<TableWrapper>(table_right_);
  const auto left =
      std::make_shared<AliasOperator>(left_source, std::vector<ColumnId>{0, 1}, std::vector<std::string>{"a", "b"});
  const auto right =
      std::make_shared<AliasOperator>(right_source, std::vector<ColumnId>{0, 1}, std::vector<std::string>{"c", "d"});
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join = std::make_shared<HashJoinOperator>(left, right, predicate, JoinMode::kInner);
  left_source->Execute();
  right_source->Execute();

  for (size_t execution = 0; execution < 2; ++execution) {
    left->Execute();
    right->Execute();
    const std::weak_ptr<const Table> left_table = left->GetOutput();
    const std::weak_ptr<const Table> right_table = right->GetOutput();
    join->Execute();
    ASSERT_NE(join->GetOutput(), nullptr);
    EXPECT_EQ(join->GetOutput()->RowCount(), 5);
    left->ClearOutput();
    right->ClearOutput();
    EXPECT_TRUE(left_table.expired());
    EXPECT_TRUE(right_table.expired());
  }
}

TEST_F(HashJoinOperatorTest, LeftOuterJoin) {
  const auto table_wrapper_left = std::make_shared<TableWrapper>(table_left_);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator =
      std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate, JoinMode::kLeftOuter);

  EXPECT_EQ(join_operator->Name(), "LeftOuterHashJoin");

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto result = join_operator->GetOutput();

  EXPECT_EQ(result->ChunkCount(), 2);
  EXPECT_EQ(result->GetColumnCount(), 4);
  EXPECT_EQ(result->RowCount(), 6);

  for (ChunkId i = 0; i < result->ChunkCount(); ++i) {
    const auto& abstract_segment_left = result->GetChunk(i)->GetSegment(0);
    const auto& values_int_left = std::dynamic_pointer_cast<ValueSegment<int>>(abstract_segment_left)->Values();
    const auto& typed_segment_right = std::dynamic_pointer_cast<ValueSegment<int>>(result->GetChunk(i)->GetSegment(3));

    for (ChunkOffset j = 0; j < result->GetChunk(i)->Size(); ++j) {
      EXPECT_EQ(typed_segment_right->IsNull(j), values_int_left[j] == 2);
    }
  }
}

TEST_F(HashJoinOperatorTest, RightOuterJoin) {
  const auto table_wrapper_left = std::make_shared<TableWrapper>(table_left_);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator =
      std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate, JoinMode::kRightOuter);

  EXPECT_EQ(join_operator->Name(), "RightOuterHashJoin");

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto result = join_operator->GetOutput();

  EXPECT_EQ(result->ChunkCount(), 2);
  EXPECT_EQ(result->GetColumnCount(), 4);
  EXPECT_EQ(result->RowCount(), 9);
}

TEST_F(HashJoinOperatorTest, FullOuterJoin) {
  const auto table_wrapper_left = std::make_shared<TableWrapper>(table_left_);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator =
      std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate, JoinMode::kFullOuter);

  EXPECT_EQ(join_operator->Name(), "FullOuterHashJoin");

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto result = join_operator->GetOutput();

  EXPECT_EQ(result->ChunkCount(), 3);
  EXPECT_EQ(result->GetColumnCount(), 4);
  EXPECT_EQ(result->RowCount(), 10);
}

// The other tests have table_left_ smaller than
// table_right_, so the side-switch branch in HashJoinOperator::FillPositionLists
// (taken when LeftInputTable()->RowCount() > RightInputTable()->RowCount() &&
// join_mode_ == kInner) is never exercised. This test inverts the size relation
// to force the swap.
TEST_F(HashJoinOperatorTest, InnerJoinLeftLargerThanRight) {
  // Build a left table with MORE rows than table_right_ (9 rows) so the
  // size-driven side-switch fires. The shape of left columns matches the
  // existing fixture (int "a", string "b"); the shape of right columns matches
  // the existing fixture (string "c", int "d").
  std::vector<int> values_int_left = {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};
  std::vector<std::string> values_string_left = {"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"};

  const auto value_segment_int_left = std::make_shared<ValueSegment<int>>(std::move(values_int_left));
  const auto value_segment_string_left = std::make_shared<ValueSegment<std::string>>(std::move(values_string_left));

  std::vector<std::shared_ptr<Chunk>> chunk_left = {
      std::make_shared<Chunk>(Segments({value_segment_int_left, value_segment_string_left})),
  };

  const TableColumnDefinitions definitions_left = {
      TableColumnDefinition("a", DataType::kInt, false),
      TableColumnDefinition("b", DataType::kString, false),
  };
  const auto large_table_left = std::make_shared<Table>(definitions_left, std::move(chunk_left));

  const auto table_wrapper_left = std::make_shared<TableWrapper>(large_table_left);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  // Predicate: large_table_left.column_id_left = 0 (the int column "a") joined to
  // table_right_.column_id_right = 1 (the int column "d").
  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });

  const auto join_operator =
      std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate, JoinMode::kInner);

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto output = join_operator->GetOutput();
  ASSERT_TRUE(output != nullptr);

  // Output schema should be [a (int), b (string), c (string), d (int)] regardless
  // of which side became build vs probe — this is the core invariant the side-switch
  // must preserve.
  ASSERT_EQ(output->GetColumnCount(), 4);
  EXPECT_EQ(output->ColumnDefinitions()[0].name, "a");
  EXPECT_EQ(output->ColumnDefinitions()[1].name, "b");
  EXPECT_EQ(output->ColumnDefinitions()[2].name, "c");
  EXPECT_EQ(output->ColumnDefinitions()[3].name, "d");

  // table_right_ has int values {9,0,8,1,7,3,6,4,5}; large_table_left has int
  // values {0..11}. Common values are {0,1,3,4,5,6,7,8,9} — 9 matched rows.
  EXPECT_EQ(output->RowCount(), 9u);
}

// Semi/anti join fixtures below share this match relation:
//   left "a"  = {0, 1, 2, 3, 4, 5}, "b" = {"a","b","c","d","e","f"}
//   right "d" = {9, 0, 8, 1, 7, 3, 6, 4, 5}
// Join on a == d. Every left row has a match EXCEPT a=2 (b="c").

TEST_F(HashJoinOperatorTest, SemiJoin) {
  const auto table_wrapper_left = std::make_shared<TableWrapper>(table_left_);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator =
      std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate, JoinMode::kSemi);

  EXPECT_EQ(join_operator->Name(), "SemiHashJoin");

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto result = join_operator->GetOutput();

  // Semi join emits only the left columns [a, b], one chunk, one row per matched left row (deduplicated).
  ASSERT_EQ(result->GetColumnCount(), 2u);
  EXPECT_EQ(result->ColumnDefinitions()[0].name, "a");
  EXPECT_EQ(result->ColumnDefinitions()[1].name, "b");
  EXPECT_EQ(result->ChunkCount(), 1u);
  ASSERT_EQ(result->RowCount(), 5u);

  const auto& a_values = std::dynamic_pointer_cast<ValueSegment<int>>(result->GetChunk(0)->GetSegment(0))->Values();
  const auto& b_values =
      std::dynamic_pointer_cast<ValueSegment<std::string>>(result->GetChunk(0)->GetSegment(1))->Values();
  EXPECT_EQ(a_values, (std::vector<int>{0, 1, 3, 4, 5}));
  EXPECT_EQ(b_values, (std::vector<std::string>{"a", "b", "d", "e", "f"}));
}

TEST_F(HashJoinOperatorTest, AntiNullAsFalseJoin) {
  const auto table_wrapper_left = std::make_shared<TableWrapper>(table_left_);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator = std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate,
                                                                JoinMode::kAntiNullAsFalse);

  EXPECT_EQ(join_operator->Name(), "AntiNullAsFalseHashJoin");

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto result = join_operator->GetOutput();

  // Anti join emits only the left columns for left rows with no match: a=2 (b="c").
  ASSERT_EQ(result->GetColumnCount(), 2u);
  EXPECT_EQ(result->ChunkCount(), 1u);
  ASSERT_EQ(result->RowCount(), 1u);

  const auto& a_values = std::dynamic_pointer_cast<ValueSegment<int>>(result->GetChunk(0)->GetSegment(0))->Values();
  const auto& b_values =
      std::dynamic_pointer_cast<ValueSegment<std::string>>(result->GetChunk(0)->GetSegment(1))->Values();
  EXPECT_EQ(a_values, (std::vector<int>{2}));
  EXPECT_EQ(b_values, (std::vector<std::string>{"c"}));
}

TEST_F(HashJoinOperatorTest, AntiNullAsTrueMatchesAntiNullAsFalseForNonNullableKeys) {
  // With non-nullable join columns, the two anti modes are equivalent: they differ only in how NULL join keys are
  // treated, and none can occur here.
  const auto table_wrapper_left = std::make_shared<TableWrapper>(table_left_);
  const auto table_wrapper_right = std::make_shared<TableWrapper>(table_right_);

  const auto predicate = std::make_shared<JoinOperatorPredicate>(JoinOperatorPredicate{
      .column_id_left = 0,
      .column_id_right = 1,
      .predicate_condition = PredicateCondition::kEquals,
  });
  const auto join_operator =
      std::make_shared<HashJoinOperator>(table_wrapper_left, table_wrapper_right, predicate, JoinMode::kAntiNullAsTrue);

  EXPECT_EQ(join_operator->Name(), "AntiNullAsTrueHashJoin");

  table_wrapper_left->Execute();
  table_wrapper_right->Execute();
  join_operator->Execute();

  const auto result = join_operator->GetOutput();

  ASSERT_EQ(result->GetColumnCount(), 2u);
  ASSERT_EQ(result->RowCount(), 1u);
  const auto& a_values = std::dynamic_pointer_cast<ValueSegment<int>>(result->GetChunk(0)->GetSegment(0))->Values();
  EXPECT_EQ(a_values, (std::vector<int>{2}));
}

TEST_F(HashJoinOperatorTest, SemiAndAntiJoinsHandleDuplicatesMultipleChunksAndLargeLeftInput) {
  const auto left_table = MakeSingleColumnIntTable({{1, 1, 2}, {3, 4}, {1, 5}});
  const auto right_table = MakeSingleColumnIntTable({{1, 1}, {3}});

  const auto semi_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kSemi);
  EXPECT_EQ(ReadSingleIntColumn(semi_result), (std::vector<std::optional<int>>{1, 1, 3, 1}));

  const auto anti_false_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kAntiNullAsFalse);
  EXPECT_EQ(ReadSingleIntColumn(anti_false_result), (std::vector<std::optional<int>>{2, 4, 5}));

  const auto anti_true_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kAntiNullAsTrue);
  EXPECT_EQ(ReadSingleIntColumn(anti_true_result), (std::vector<std::optional<int>>{2, 4, 5}));
}

TEST_F(HashJoinOperatorTest, SemiAndAntiJoinsHandleEmptyLeftInput) {
  const auto left_table = MakeSingleColumnIntTable({});
  const auto right_table = MakeSingleColumnIntTable({{1, 2}});

  for (const auto join_mode : {JoinMode::kSemi, JoinMode::kAntiNullAsFalse, JoinMode::kAntiNullAsTrue}) {
    SCOPED_TRACE(join_mode);
    EXPECT_EQ(ExecuteSingleColumnJoin(left_table, right_table, join_mode)->RowCount(), 0u);
  }
}

TEST_F(HashJoinOperatorTest, AntiJoinsHandleEmptyRightInput) {
  const auto left_table = MakeSingleNullableColumnIntTable({{1, std::nullopt, 2}});
  const auto right_table = MakeSingleNullableColumnIntTable({});

  const auto semi_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kSemi);
  EXPECT_EQ(semi_result->RowCount(), 0u);

  const auto expected = std::vector<std::optional<int>>{1, std::nullopt, 2};
  const auto anti_false_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kAntiNullAsFalse);
  EXPECT_EQ(ReadSingleIntColumn(anti_false_result), expected);

  const auto anti_true_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kAntiNullAsTrue);
  EXPECT_EQ(ReadSingleIntColumn(anti_true_result), expected);
}

TEST_F(HashJoinOperatorTest, SemiAndAntiJoinsHandleAllAndNoMatches) {
  const auto left_table = MakeSingleColumnIntTable({{1, 2, 3}});
  const auto all_matching_right_table = MakeSingleColumnIntTable({{3, 1, 2}});
  const auto no_matching_right_table = MakeSingleColumnIntTable({{4, 5}});

  EXPECT_EQ(ReadSingleIntColumn(ExecuteSingleColumnJoin(left_table, all_matching_right_table, JoinMode::kSemi)),
            (std::vector<std::optional<int>>{1, 2, 3}));
  EXPECT_EQ(ExecuteSingleColumnJoin(left_table, all_matching_right_table, JoinMode::kAntiNullAsFalse)->RowCount(), 0u);
  EXPECT_EQ(ExecuteSingleColumnJoin(left_table, all_matching_right_table, JoinMode::kAntiNullAsTrue)->RowCount(), 0u);

  EXPECT_EQ(ExecuteSingleColumnJoin(left_table, no_matching_right_table, JoinMode::kSemi)->RowCount(), 0u);
  EXPECT_EQ(
      ReadSingleIntColumn(ExecuteSingleColumnJoin(left_table, no_matching_right_table, JoinMode::kAntiNullAsFalse)),
      (std::vector<std::optional<int>>{1, 2, 3}));
  EXPECT_EQ(
      ReadSingleIntColumn(ExecuteSingleColumnJoin(left_table, no_matching_right_table, JoinMode::kAntiNullAsTrue)),
      (std::vector<std::optional<int>>{1, 2, 3}));
}

TEST_F(HashJoinOperatorTest, SemiAndAntiNullAsFalseImplementNullableKeySemantics) {
  const auto left_table = MakeSingleNullableColumnIntTable({{1, std::nullopt}, {2, 3}});
  const auto right_table = MakeSingleNullableColumnIntTable({{2, std::nullopt}, {4}});

  const auto semi_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kSemi);
  EXPECT_EQ(ReadSingleIntColumn(semi_result), (std::vector<std::optional<int>>{2}));

  const auto anti_result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kAntiNullAsFalse);
  EXPECT_EQ(ReadSingleIntColumn(anti_result), (std::vector<std::optional<int>>{1, std::nullopt, 3}));
}

TEST_F(HashJoinOperatorTest, SemiAndAntiJoinsPreserveNullableNonKeyPayload) {
  const auto left_table = std::make_shared<Table>(
      TableColumnDefinitions{
          TableColumnDefinition("key", DataType::kInt, false),
          TableColumnDefinition("payload", DataType::kString, true),
      },
      std::vector<std::shared_ptr<Chunk>>{
          std::make_shared<Chunk>(Segments{
              std::make_shared<ValueSegment<int>>(std::vector<int>{1, 2, 3}),
              std::make_shared<ValueSegment<std::string>>(std::vector<std::string>{"a", "", "c"},
                                                          std::vector<bool>{false, true, false}),
          }),
      });
  const auto right_table = MakeSingleColumnIntTable({{2}});

  const auto result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kSemi);
  ASSERT_EQ(result->RowCount(), 1u);
  ASSERT_TRUE(result->ColumnIsNullable(1));
  const auto payload_segment = std::dynamic_pointer_cast<ValueSegment<std::string>>(result->GetChunk(0)->GetSegment(1));
  ASSERT_NE(payload_segment, nullptr);
  ASSERT_TRUE(payload_segment->IsNullable());
  EXPECT_TRUE(payload_segment->IsNull(0));

  const auto anti_right_table = MakeSingleColumnIntTable({{1, 3}});
  const auto anti_result = ExecuteSingleColumnJoin(left_table, anti_right_table, JoinMode::kAntiNullAsFalse);
  ASSERT_EQ(anti_result->RowCount(), 1u);
  ASSERT_TRUE(anti_result->ColumnIsNullable(1));
  const auto anti_payload_segment =
      std::dynamic_pointer_cast<ValueSegment<std::string>>(anti_result->GetChunk(0)->GetSegment(1));
  ASSERT_NE(anti_payload_segment, nullptr);
  ASSERT_TRUE(anti_payload_segment->IsNullable());
  EXPECT_TRUE(anti_payload_segment->IsNull(0));
}

TEST_F(HashJoinOperatorTest, AntiNullAsTrueSuppressesEveryRowIfRightInputContainsNull) {
  const auto left_table = MakeSingleNullableColumnIntTable({{1, std::nullopt}, {2, 3}});
  const auto right_table = MakeSingleNullableColumnIntTable({{2, std::nullopt}});

  const auto result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kAntiNullAsTrue);
  EXPECT_EQ(result->RowCount(), 0u);
}

TEST_F(HashJoinOperatorTest, AntiNullAsTrueSuppressesLeftNullForNonEmptyRightInput) {
  const auto left_table = MakeSingleNullableColumnIntTable({{1, std::nullopt}, {2, 3}});
  const auto right_table = MakeSingleNullableColumnIntTable({{2, 4}});

  const auto result = ExecuteSingleColumnJoin(left_table, right_table, JoinMode::kAntiNullAsTrue);
  EXPECT_EQ(ReadSingleIntColumn(result), (std::vector<std::optional<int>>{1, 3}));
}

}  // namespace skyrise
