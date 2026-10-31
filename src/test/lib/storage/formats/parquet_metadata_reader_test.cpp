#include "storage/formats/parquet_metadata_reader.hpp"

#include <gtest/gtest.h>

#include "storage/backend/mock_storage.hpp"
#include "storage/backend/test_storage.hpp"

namespace skyrise {

// Forward-declare free functions defined in parquet_metadata_reader.cpp.
// They have external linkage so the declarations are valid.
void MergeOverlappingRanges(std::vector<std::pair<size_t, size_t>>& ranges);

class ParquetMetadataReaderTest : public ::testing::Test {
 protected:
  void SetUp() override { test_storage_ = std::make_shared<TestStorage>(); }

  std::shared_ptr<TestStorage> test_storage_;
};

TEST_F(ParquetMetadataReaderTest, CalculatePageOffsets) {
  const ParquetFormatReaderOptions options;

  const std::shared_ptr<ObjectReader> object_reader =
      test_storage_->OpenForReading("parquet/partitioned_int_string.parquet");
  const auto object_size = object_reader->GetStatus().GetSize();

  EXPECT_NO_THROW(ParquetFormatMetadataReader::CalculatePageOffsets(object_reader, object_size, options));

  const size_t small_footer_length = 10;
  EXPECT_NO_THROW(
      ParquetFormatMetadataReader::CalculatePageOffsets(object_reader, object_size, options, small_footer_length));

  const size_t too_small_footer_length = 7;
  EXPECT_THROW(
      ParquetFormatMetadataReader::CalculatePageOffsets(object_reader, object_size, options, too_small_footer_length),
      std::logic_error);
}

// Exercise the per-column range computation and MergeOverlappingRanges indirectly through
// CalculatePageOffsets with projection pushdown (include_columns set).
// This ensures the range computation and merge code paths are covered.
TEST_F(ParquetMetadataReaderTest, CalculatePageOffsetsWithColumnProjection) {
  // Use the partitioned parquet file which has two row groups (two chunks).
  const std::shared_ptr<ObjectReader> object_reader =
      test_storage_->OpenForReading("parquet/partitioned_int_string.parquet");
  const auto object_size = object_reader->GetStatus().GetSize();

  ParquetFormatReaderOptions options_with_columns;
  options_with_columns.include_columns = std::vector<ColumnId>{0};  // project first column only

  // Should not throw even when projecting a subset of columns
  std::shared_ptr<ObjectBuffer> result;
  EXPECT_NO_THROW(
      result = ParquetFormatMetadataReader::CalculatePageOffsets(object_reader, object_size, options_with_columns));
  ASSERT_NE(result, nullptr);
}

// CalculatePageOffsets with all columns: every column chunk of the requested row groups gets a range, merged into
// one range per row group when the chunks are contiguous.
TEST_F(ParquetMetadataReaderTest, CalculatePageOffsetsAllColumns) {
  const std::shared_ptr<ObjectReader> object_reader =
      test_storage_->OpenForReading("parquet/partitioned_int_string.parquet");
  const auto object_size = object_reader->GetStatus().GetSize();

  ParquetFormatReaderOptions options_all_cols;
  options_all_cols.include_columns = std::vector<ColumnId>{0, 1};

  std::shared_ptr<ObjectBuffer> result;
  EXPECT_NO_THROW(result =
                      ParquetFormatMetadataReader::CalculatePageOffsets(object_reader, object_size, options_all_cols));
  ASSERT_NE(result, nullptr);
}

// Direct unit tests for MergeOverlappingRanges.

TEST(MergeOverlappingRangesTest, MergesOverlappingRanges) {
  // [0,20) overlaps [10,30): their union is [0,30).
  std::vector<std::pair<size_t, size_t>> ranges = {{0, 20}, {10, 30}};
  MergeOverlappingRanges(ranges);
  ASSERT_EQ(ranges.size(), 1u);
  EXPECT_EQ(ranges[0], std::make_pair(size_t{0}, size_t{30}));
}

TEST(MergeOverlappingRangesTest, KeepsContainedRangeBytes) {
  // A range inside another (a column requested out of file order, after its neighbors were merged) must not
  // truncate the enclosing range: the bytes after it are still needed.
  std::vector<std::pair<size_t, size_t>> ranges = {{0, 100}, {40, 60}};
  MergeOverlappingRanges(ranges);
  ASSERT_EQ(ranges.size(), 1u);
  EXPECT_EQ(ranges[0], std::make_pair(size_t{0}, size_t{100}));
}

TEST(MergeOverlappingRangesTest, MergesAdjacentAndKeepsDisjointRanges) {
  // [0,20) and [20,50) are adjacent and become one request; [60,70) stays separate; empty ranges are dropped.
  std::vector<std::pair<size_t, size_t>> ranges = {{0, 20}, {20, 50}, {55, 55}, {60, 70}};
  MergeOverlappingRanges(ranges);
  ASSERT_EQ(ranges.size(), 2u);
  EXPECT_EQ(ranges[0], std::make_pair(size_t{0}, size_t{50}));
  EXPECT_EQ(ranges[1], std::make_pair(size_t{60}, size_t{70}));
}

TEST(MergeOverlappingRangesTest, SingleRangeUnchanged) {
  std::vector<std::pair<size_t, size_t>> ranges = {{5, 15}};
  MergeOverlappingRanges(ranges);
  ASSERT_EQ(ranges.size(), 1u);
  EXPECT_EQ(ranges[0], std::make_pair(size_t{5}, size_t{15}));
}

TEST(MergeOverlappingRangesTest, EmptyVectorUnchanged) {
  std::vector<std::pair<size_t, size_t>> ranges;
  MergeOverlappingRanges(ranges);
  EXPECT_TRUE(ranges.empty());
}

// Plan 5: CalculatePageOffsets with explicit row_group_ids (subset path).
TEST_F(ParquetMetadataReaderTest, CalculatePageOffsetsRowGroupSubset) {
  const std::shared_ptr<ObjectReader> object_reader =
      test_storage_->OpenForReading("parquet/partitioned_int_string.parquet");
  const auto object_size = object_reader->GetStatus().GetSize();

  ParquetFormatReaderOptions options;
  options.row_group_ids = std::vector<int32_t>{0};  // only row group 0

  std::shared_ptr<ObjectBuffer> result;
  EXPECT_NO_THROW(result = ParquetFormatMetadataReader::CalculatePageOffsets(object_reader, object_size, options));
  ASSERT_NE(result, nullptr);
}

}  // namespace skyrise
