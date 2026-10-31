#include "operator/partition_operator.hpp"

#include <gtest/gtest.h>

#include "operator/table_wrapper.hpp"
#include "storage/table/chunk.hpp"
#include "storage/table/table.hpp"
#include "storage/table/value_segment.hpp"

namespace skyrise {

class PartitionOperatorTest : public ::testing::Test {
 protected:
  void SetUp() override {
    std::vector<int> values_int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    std::vector<double> values_double{10, 11, 12, 13, 14, 15, 16, 17, 18, 19};
    std::vector<std::string> values_string{"0", "1", "2", "3", "4", "5", "6", "7,", "8", "9"};

    const auto value_segment_int = std::make_shared<ValueSegment<int>>(std::move(values_int));
    const auto value_segment_double = std::make_shared<ValueSegment<double>>(std::move(values_double));
    const auto value_segment_string = std::make_shared<ValueSegment<std::string>>(std::move(values_string));

    std::vector<std::shared_ptr<Chunk>> chunks{
        std::make_shared<Chunk>(Segments({value_segment_int, value_segment_double, value_segment_string})),
    };

    const TableColumnDefinitions definitions = {
        TableColumnDefinition("a", DataType::kInt, false),
        TableColumnDefinition("b", DataType::kDouble, false),
        TableColumnDefinition("c", DataType::kString, false),
    };
    table_ = std::make_shared<Table>(definitions, std::move(chunks));
  }

  std::shared_ptr<Table> table_;
};

TEST_F(PartitionOperatorTest, HashPartitioning) {
  const auto table_wrapper = std::make_shared<TableWrapper>(table_);

  const auto partitioning_function = std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0, 2}, 4);
  const auto partition = std::make_shared<PartitionOperator>(table_wrapper, partitioning_function, false);

  EXPECT_EQ(partition->Name(), "Partition");

  table_wrapper->Execute();
  partition->Execute();

  const auto result = partition->GetOutput();

  EXPECT_EQ(result->ChunkCount(), 4);
  EXPECT_EQ(result->GetColumnCount(), 3);
  EXPECT_EQ(result->RowCount(), 10);
}

// sort_within_partition=true — each output partition must be sorted by the
// partition key column (column 0, the int column "a").
TEST_F(PartitionOperatorTest, HashPartitioningSortWithinPartition) {
  const auto table_wrapper = std::make_shared<TableWrapper>(table_);

  const auto partitioning_function = std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, 4);
  const auto partition = std::make_shared<PartitionOperator>(table_wrapper, partitioning_function, true);

  table_wrapper->Execute();
  partition->Execute();

  const auto result = partition->GetOutput();

  // Same structural expectations as the unsorted variant
  EXPECT_EQ(result->ChunkCount(), 4);
  EXPECT_EQ(result->GetColumnCount(), 3);
  EXPECT_EQ(result->RowCount(), 10);

  // Each partition (chunk) must be monotonically non-decreasing in column 0
  for (ChunkId chunk_id = 0; chunk_id < result->ChunkCount(); ++chunk_id) {
    const auto chunk = result->GetChunk(chunk_id);
    const auto int_seg = std::dynamic_pointer_cast<ValueSegment<int>>(chunk->GetSegment(0));
    ASSERT_NE(int_seg, nullptr);
    const auto& values = int_seg->Values();
    for (size_t i = 1; i < values.size(); ++i) {
      EXPECT_LE(values[i - 1], values[i]) << "Partition " << chunk_id << " not sorted at offset " << i;
    }
  }
}

TEST_F(PartitionOperatorTest, SortingSparsePartitionsPreservesEmptyPartitionSchemas) {
  const auto input = std::make_shared<TableWrapper>(table_);
  const auto partition = std::make_shared<PartitionOperator>(
      input, std::make_shared<HashPartitioningFunction>(std::set<ColumnId>{0}, 16), true);
  input->Execute();
  partition->Execute();
  const auto output = partition->GetOutput();
  ASSERT_EQ(output->ChunkCount(), 16);
  EXPECT_EQ(output->RowCount(), table_->RowCount());
  EXPECT_EQ(output->ColumnDefinitions(), table_->ColumnDefinitions());
  size_t empty_partitions = 0;
  std::set<int32_t> keys;
  for (ChunkId chunk_id = 0; chunk_id < output->ChunkCount(); ++chunk_id) {
    const auto chunk = output->GetChunk(chunk_id);
    ASSERT_EQ(chunk->GetColumnCount(), table_->GetColumnCount());
    for (ColumnId column = 0; column < chunk->GetColumnCount(); ++column) {
      EXPECT_EQ(chunk->GetSegment(column)->GetDataType(), table_->ColumnDataType(column));
      EXPECT_EQ(chunk->GetSegment(column)->Size(), chunk->Size());
    }
    empty_partitions += chunk->Size() == 0 ? 1 : 0;
    const auto values = std::static_pointer_cast<ValueSegment<int32_t>>(chunk->GetSegment(0));
    EXPECT_TRUE(std::is_sorted(values->Values().begin(), values->Values().end()));
    keys.insert(values->Values().begin(), values->Values().end());
  }
  EXPECT_GT(empty_partitions, 0);
  EXPECT_EQ(keys, (std::set<int32_t>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
}

}  // namespace skyrise
