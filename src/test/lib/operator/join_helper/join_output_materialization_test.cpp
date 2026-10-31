#include "operator/join_helper/join_output_materialization.hpp"

#include <gtest/gtest.h>

#include "operator/abstract_join_operator.hpp"
#include "storage/table/chunk.hpp"
#include "storage/table/table.hpp"
#include "storage/table/value_segment.hpp"

namespace skyrise {

namespace {

// Build a single-chunk table with one int column "x" containing the given values.
std::shared_ptr<const Table> MakeIntTable(const std::string& column_name, std::vector<int> values) {
  const auto value_segment = std::make_shared<ValueSegment<int>>(std::move(values));
  std::vector<std::shared_ptr<Chunk>> chunks = {std::make_shared<Chunk>(Segments({value_segment}))};
  const TableColumnDefinitions definitions = {TableColumnDefinition(column_name, DataType::kInt, false)};
  return std::make_shared<Table>(definitions, std::move(chunks));
}

// The second chunk deliberately uses a non-nullable physical segment for a nullable table column. Materialization
// needs to preserve the table schema while consulting each segment's actual nullability before accessing its mask.
std::shared_ptr<const Table> MakeMultiChunkTableWithNullablePayload() {
  const TableColumnDefinitions definitions = {
      TableColumnDefinition("id", DataType::kInt, false),
      TableColumnDefinition("payload", DataType::kInt, true),
  };

  std::vector<std::shared_ptr<Chunk>> chunks;
  chunks.emplace_back(std::make_shared<Chunk>(Segments{
      std::make_shared<ValueSegment<int>>(std::vector<int>{1, 2}),
      std::make_shared<ValueSegment<int>>(std::vector<int>{10, 0}, std::vector<bool>{false, true}),
  }));
  chunks.emplace_back(std::make_shared<Chunk>(Segments{
      std::make_shared<ValueSegment<int>>(std::vector<int>{3, 4}),
      std::make_shared<ValueSegment<int>>(std::vector<int>{30, 40}),
  }));

  return std::make_shared<Table>(definitions, std::move(chunks));
}

}  // namespace

TEST(JoinOutputMaterializationTest, ComputeResultRowCountEmptyPositionListsReturnsZero) {
  const PositionLists empty;
  EXPECT_EQ(ComputeResultRowCount(empty), 0u);
}

TEST(JoinOutputMaterializationTest, ComputeResultRowCountSingleChunkSumsInnerVector) {
  PositionLists pl;
  pl.emplace_back();  // chunk 0
  pl[0].emplace_back(RowId{.chunk_id = 0, .chunk_offset = 0}, 0);
  pl[0].emplace_back(RowId{.chunk_id = 0, .chunk_offset = 1}, 1);
  pl[0].emplace_back(RowId{.chunk_id = 0, .chunk_offset = 2}, 2);
  EXPECT_EQ(ComputeResultRowCount(pl), 3u);
}

TEST(JoinOutputMaterializationTest, ComputeResultRowCountMultiChunkSumsAcrossChunks) {
  PositionLists pl(3);
  pl[0].emplace_back(RowId{.chunk_id = 0, .chunk_offset = 0}, 0);
  pl[1].emplace_back(RowId{.chunk_id = 0, .chunk_offset = 1}, 0);
  pl[1].emplace_back(RowId{.chunk_id = 1, .chunk_offset = 0}, 1);
  // pl[2] empty — exercises the zero-rows-in-a-chunk path
  EXPECT_EQ(ComputeResultRowCount(pl), 3u);
}

TEST(JoinOutputMaterializationTest, DetermineOutputChunkCountMapsModesCorrectly) {
  EXPECT_EQ(DetermineOutputChunkCount(JoinMode::kInner), 1);
  EXPECT_EQ(DetermineOutputChunkCount(JoinMode::kLeftOuter), 2);
  EXPECT_EQ(DetermineOutputChunkCount(JoinMode::kRightOuter), 2);
  EXPECT_EQ(DetermineOutputChunkCount(JoinMode::kFullOuter), 3);
  EXPECT_EQ(DetermineOutputChunkCount(JoinMode::kSemi), 1);
  EXPECT_EQ(DetermineOutputChunkCount(JoinMode::kAntiNullAsFalse), 1);
  EXPECT_EQ(DetermineOutputChunkCount(JoinMode::kAntiNullAsTrue), 1);
}

TEST(JoinOutputMaterializationTest, MaterializePositionListMatchesSideSwitchOffEmitsAFirstThenB) {
  // table_A has one row [10], table_B has one row [20]; one match.
  auto const table_a = MakeIntTable("a", {10});
  auto const table_b = MakeIntTable("b", {20});
  PositionLists pl(1);
  pl[0].emplace_back(RowId{.chunk_id = 0, .chunk_offset = 0}, 0);

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  MaterializePositionListMatches(table_a, table_b, /*table_A_matches_left=*/true, pl,
                                 /*result_column_count=*/2, /*result_row_count=*/1, output_chunks);

  ASSERT_EQ(output_chunks.size(), 1u);
  ASSERT_EQ(output_chunks[0]->GetColumnCount(), 2);
  // Column 0 should come from A (value 10), column 1 from B (value 20).
  const auto col0 = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(0));
  const auto col1 = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(1));
  ASSERT_TRUE(col0 && col1);
  EXPECT_EQ(col0->Values()[0], 10);
  EXPECT_EQ(col1->Values()[0], 20);
}

// Regression fence: when side-switch is on (table_A is the *right* input),
// the output schema must still be [left columns | right columns] — the helper
// must emit B's columns first.
TEST(JoinOutputMaterializationTest, MaterializePositionListMatchesSideSwitchOnEmitsBFirstThenA) {
  // Logical: left=[20] (small), right=[10] (so A=right=[10], B=left=[20]).
  auto const table_a = MakeIntTable("a_was_right", {10});
  auto const table_b = MakeIntTable("b_was_left", {20});
  PositionLists pl(1);
  pl[0].emplace_back(RowId{.chunk_id = 0, .chunk_offset = 0}, 0);

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  MaterializePositionListMatches(table_a, table_b, /*table_A_matches_left=*/false, pl, 2, 1, output_chunks);

  ASSERT_EQ(output_chunks.size(), 1u);
  ASSERT_EQ(output_chunks[0]->GetColumnCount(), 2);
  // With side-switch on, B is the logical left, so column 0 comes from B (value 20),
  // and column 1 comes from A (value 10).
  const auto col0 = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(0));
  const auto col1 = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(1));
  ASSERT_TRUE(col0 && col1);
  EXPECT_EQ(col0->Values()[0], 20);
  EXPECT_EQ(col1->Values()[0], 10);
}

// Regression fence: dangling rows from the LEFT logical table when
// table_A_matches_left is false. The dangling bitmap is sized against
// table_B (which is the logical left), so iterating table_A would be wrong —
// this test exercises that path.
TEST(JoinOutputMaterializationTest, MaterializeDanglingTuplesOfLeftTableSideSwitchRoutesToTableB) {
  // logical left=[10,20] with [10] matched and [20] dangling
  // logical right=[10]
  // After side-switch: table_A=[10] (smaller, becomes build), table_B=[10,20].
  auto const table_a = MakeIntTable("a", {10});
  auto const table_b = MakeIntTable("b", {10, 20});

  // table_A has 1 row, all matched -> empty bitmap entry
  const std::vector<std::vector<bool>> dangling_table_a = {{false}};
  const size_t dangling_table_a_count = 0;

  // table_B has 1 chunk; offset 1 (value 20) is dangling.
  const std::vector<std::vector<ChunkOffset>> dangling_table_b_offsets = {{1}};
  const size_t dangling_table_b_count = 1;

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  MaterializeDanglingTuplesOfLeftTable(table_a, table_b, /*table_A_matches_left=*/false, dangling_table_a,
                                       dangling_table_a_count, dangling_table_b_offsets, dangling_table_b_count,
                                       /*result_column_count=*/2, output_chunks);

  // Output: one chunk with one row [20, NULL] (logical-left value, NULL for right).
  ASSERT_EQ(output_chunks.size(), 1u);
  const auto col_left = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(0));
  ASSERT_TRUE(col_left);
  ASSERT_EQ(col_left->Values().size(), 1u);
  EXPECT_EQ(col_left->Values()[0], 20);
  // NULL-fill assertion: the right side of a dangling-left row must be NULL.
  const auto col_right = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(1));
  ASSERT_TRUE(col_right);
  ASSERT_EQ(col_right->Values().size(), 1u);
  ASSERT_TRUE(col_right->IsNullable());
  EXPECT_TRUE(col_right->NullValues()[0]);
}

// Regression fence: the dangling_tuples_table_B_offsets vector is sized
// against table_B. When iterating, we must use table_B->ChunkCount(), not
// some other table.
TEST(JoinOutputMaterializationTest, MaterializeDanglingTuplesOfRightTableIteratesTableBChunkCount) {
  auto const table_a = MakeIntTable("a", {1, 2, 3});  // 3 rows in table A
  auto const table_b = MakeIntTable("b", {99});       // 1 row in table B
  // 1 dangling row in table_B at offset 0
  const std::vector<std::vector<bool>> dangling_table_a = {{false, false, false}};
  const size_t dangling_table_a_count = 0;
  const std::vector<std::vector<ChunkOffset>> dangling_table_b_offsets = {{0}};
  const size_t dangling_table_b_count = 1;

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  MaterializeDanglingTuplesOfRightTable(table_a, table_b, /*table_A_matches_left=*/true, dangling_table_a,
                                        dangling_table_a_count, dangling_table_b_offsets, dangling_table_b_count,
                                        /*result_column_count=*/2, output_chunks);

  ASSERT_EQ(output_chunks.size(), 1u);
  // Left columns are NULL-filled, right column has value 99.
  const auto col_left = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(0));
  ASSERT_TRUE(col_left);
  ASSERT_EQ(col_left->Values().size(), 1u);
  // NULL-fill assertion: the left side of a dangling-right row must be NULL.
  ASSERT_TRUE(col_left->IsNullable());
  EXPECT_TRUE(col_left->NullValues()[0]);
  const auto col_right = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(1));
  ASSERT_TRUE(col_right);
  ASSERT_EQ(col_right->Values().size(), 1u);
  EXPECT_EQ(col_right->Values()[0], 99);
}

TEST(JoinOutputMaterializationTest, MaterializeSemiJoinPreservesNullableSchemaAcrossChunks) {
  const auto left_table = MakeMultiChunkTableWithNullablePayload();
  // Semi emits rows 1 and 4. Neither payload is NULL, but the physical output segment must remain nullable because the
  // output table retains the input schema.
  const std::vector<std::vector<bool>> selected_left_bitmap = {{true, false}, {false, true}};

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  MaterializeSemiOrAntiJoinOutput(left_table, selected_left_bitmap, /*result_row_count=*/2, output_chunks);

  ASSERT_EQ(output_chunks.size(), 1u);
  ASSERT_EQ(output_chunks[0]->GetColumnCount(), 2);
  const auto id_segment = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(0));
  const auto payload_segment = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(1));
  ASSERT_TRUE(id_segment);
  ASSERT_TRUE(payload_segment);
  EXPECT_FALSE(id_segment->IsNullable());
  EXPECT_EQ(id_segment->Values(), (std::vector<int>{1, 4}));
  ASSERT_TRUE(payload_segment->IsNullable());
  EXPECT_EQ(payload_segment->Values(), (std::vector<int>{10, 40}));
  EXPECT_EQ(payload_segment->NullValues(), (std::vector<bool>{false, false}));
}

TEST(JoinOutputMaterializationTest, MaterializeAntiJoinPreservesNullValuesAcrossChunks) {
  const auto left_table = MakeMultiChunkTableWithNullablePayload();
  // Anti emits rows 2 and 3. This verifies both a selected NULL and a selected value from a physically non-nullable
  // segment of a nullable table column.
  const std::vector<std::vector<bool>> selected_left_bitmap = {{false, true}, {true, false}};

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  MaterializeSemiOrAntiJoinOutput(left_table, selected_left_bitmap, /*result_row_count=*/2, output_chunks);

  ASSERT_EQ(output_chunks.size(), 1u);
  const auto id_segment = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(0));
  const auto payload_segment = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(1));
  ASSERT_TRUE(id_segment);
  ASSERT_TRUE(payload_segment);
  EXPECT_EQ(id_segment->Values(), (std::vector<int>{2, 3}));
  ASSERT_TRUE(payload_segment->IsNullable());
  EXPECT_EQ(payload_segment->Values(), (std::vector<int>{0, 30}));
  EXPECT_EQ(payload_segment->NullValues(), (std::vector<bool>{true, false}));
  EXPECT_TRUE(payload_segment->IsNull(0));
  EXPECT_FALSE(payload_segment->IsNull(1));
}

TEST(JoinOutputMaterializationTest, MaterializeSemiJoinWithoutMatchesPreservesEmptySegmentNullability) {
  const auto left_table = MakeMultiChunkTableWithNullablePayload();
  const std::vector<std::vector<bool>> selected_left_bitmap = {{false, false}, {false, false}};

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  MaterializeSemiOrAntiJoinOutput(left_table, selected_left_bitmap, /*result_row_count=*/0, output_chunks);

  ASSERT_EQ(output_chunks.size(), 1u);
  ASSERT_EQ(output_chunks[0]->Size(), 0);
  const auto id_segment = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(0));
  const auto payload_segment = std::dynamic_pointer_cast<ValueSegment<int>>(output_chunks[0]->GetSegment(1));
  ASSERT_TRUE(id_segment);
  ASSERT_TRUE(payload_segment);
  EXPECT_FALSE(id_segment->IsNullable());
  ASSERT_TRUE(payload_segment->IsNullable());
  EXPECT_TRUE(payload_segment->NullValues().empty());
}

}  // namespace skyrise
