#include "storage/formats/parquet_writer.hpp"

#include <array>
#include <memory>
#include <sstream>
#include <string>

#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/io/memory.h>
#include <arrow/table.h>
#include <parquet/api/reader.h>
#include <parquet/arrow/reader.h>
#include <parquet/file_reader.h>

#include "format_test_base.hpp"
#include "storage/table/value_segment.hpp"

namespace skyrise {

class ParquetFormatWriterTest : public FormatterTest {};

TEST_F(ParquetFormatWriterTest, FormatChunkAsParquet) {
  static const std::string kParquetMagicNumber = "PAR1";

  std::stringstream output;
  std::shared_ptr<std::stringstream> output_ptr(&output, [](auto /*unused*/) {});

  ParquetFormatWriter::Configuration formatter_config;
  formatter_config.compression = parquet::Compression::UNCOMPRESSED;
  ParquetFormatWriter formatter{formatter_config};

  formatter.SetOutputHandler([&output_ptr](const char* data, size_t size) { output_ptr->write(data, size); });

  formatter.Initialize(schema_);
  formatter.ProcessChunk(chunk_);
  formatter.Finalize();

  const std::string& output_str = output.str();
  ASSERT_GE(output_str.size(), 7);
  EXPECT_EQ(output_str.substr(0, 4), kParquetMagicNumber);
  EXPECT_EQ(output_str.substr(output_str.size() - 4, 4), kParquetMagicNumber);
  EXPECT_NE(output_str.find(kStringExample1), std::string::npos);
  EXPECT_NE(output_str.find(kStringExample2), std::string::npos);
  EXPECT_NE(output_str.find(kStringExample3), std::string::npos);
  EXPECT_NE(output_str.find(kColumn1Name), std::string::npos);
  EXPECT_NE(output_str.find(kColumn2Name), std::string::npos);
}

// consolidate_row_groups=true merges multiple chunks into exactly one row group
TEST_F(ParquetFormatWriterTest, ConsolidateRowGroupsCombinesMultipleChunksIntoOne) {
  std::string output_bytes;

  ParquetFormatWriter::Configuration config;
  config.compression = parquet::Compression::UNCOMPRESSED;
  config.consolidate_row_groups = true;
  ParquetFormatWriter writer{config};

  writer.SetOutputHandler([&output_bytes](const char* data, size_t size) { output_bytes.append(data, size); });

  writer.Initialize(schema_);
  // Feed 3 separate chunks — with consolidation, all go into one row group
  writer.ProcessChunk(chunk_);
  writer.ProcessChunk(chunk_);
  writer.ProcessChunk(chunk_);
  writer.Finalize();

  // Read the Parquet bytes back using parquet-cpp to count row groups
  const auto arrow_buf = arrow::Buffer::FromString(output_bytes);
  const auto arrow_reader = std::make_shared<arrow::io::BufferReader>(arrow_buf);

  std::unique_ptr<parquet::ParquetFileReader> pq_reader = parquet::ParquetFileReader::Open(arrow_reader);
  ASSERT_NE(pq_reader, nullptr);

  const parquet::FileMetaData* metadata = pq_reader->metadata().get();
  ASSERT_NE(metadata, nullptr);

  // Key assertion: 3 chunks → 1 row group (consolidated)
  EXPECT_EQ(metadata->num_row_groups(), 1);
  // Total rows = 3 chunks * 3 rows each = 9
  EXPECT_EQ(metadata->num_rows(), 9);
}

// The consolidation threshold is a configurable instance field, so it actually trips mid-stream instead of
// buffering the whole table until Finalize (which, at the old 128 GiB static threshold, could OOM a 10 GB Lambda). A
// tiny threshold makes each chunk exceed it immediately, flushing one row group per chunk.
TEST_F(ParquetFormatWriterTest, ConsolidationThresholdIsConfigurableAndFlushesMidStream) {
  std::string output_bytes;

  ParquetFormatWriter::Configuration config;
  config.compression = parquet::Compression::UNCOMPRESSED;
  config.consolidate_row_groups = true;
  config.row_group_size_threshold_bytes = 1;  // any non-empty chunk exceeds this, forcing a flush per chunk
  ParquetFormatWriter writer{config};

  writer.SetOutputHandler([&output_bytes](const char* data, size_t size) { output_bytes.append(data, size); });

  writer.Initialize(schema_);
  writer.ProcessChunk(chunk_);
  writer.ProcessChunk(chunk_);
  writer.ProcessChunk(chunk_);
  writer.Finalize();

  const auto arrow_buf = arrow::Buffer::FromString(output_bytes);
  const auto arrow_reader = std::make_shared<arrow::io::BufferReader>(arrow_buf);
  std::unique_ptr<parquet::ParquetFileReader> pq_reader = parquet::ParquetFileReader::Open(arrow_reader);
  ASSERT_NE(pq_reader, nullptr);
  const parquet::FileMetaData* metadata = pq_reader->metadata().get();
  ASSERT_NE(metadata, nullptr);

  // With a 1-byte threshold, each of the 3 chunks flushes as its own row group instead of being buffered until
  // Finalize.
  EXPECT_EQ(metadata->num_row_groups(), 3);
  EXPECT_EQ(metadata->num_rows(), 9);
}

TEST_F(ParquetFormatWriterTest, WritesNullableColumns) {
  // Build a two-column schema: nullable int32 and nullable double.
  // Write segments with NULLs to exercise the null-bitmap lambda at
  // parquet_writer.cpp GenericCopySegmentToParquetColumn line 75.
  TableColumnDefinitions nullable_schema;
  nullable_schema.emplace_back("int_col", DataType::kInt, /*nullable=*/true);
  nullable_schema.emplace_back("dbl_col", DataType::kDouble, /*nullable=*/true);

  // Build nullable int segment: {1, NULL, 3}
  std::vector<int32_t> int_values = {1, 0, 3};
  std::vector<bool> int_nulls = {false, true, false};
  const auto int_seg = std::make_shared<ValueSegment<int32_t>>(std::move(int_values), std::move(int_nulls));

  // Build nullable double segment: {NULL, 2.5, NULL}
  std::vector<double> dbl_values = {0.0, 2.5, 0.0};
  std::vector<bool> dbl_nulls = {true, false, true};
  const auto dbl_seg = std::make_shared<ValueSegment<double>>(std::move(dbl_values), std::move(dbl_nulls));

  const auto nullable_chunk = std::make_shared<Chunk>(Segments({int_seg, dbl_seg}));

  std::string output_bytes;
  ParquetFormatWriter::Configuration config;
  config.compression = parquet::Compression::UNCOMPRESSED;
  ParquetFormatWriter writer{config};
  writer.SetOutputHandler([&output_bytes](const char* data, size_t size) { output_bytes.append(data, size); });

  writer.Initialize(nullable_schema);
  writer.ProcessChunk(nullable_chunk);
  writer.Finalize();

  // Verify the output is valid Parquet with 1 row group and 3 rows.
  const auto arrow_buf = arrow::Buffer::FromString(output_bytes);
  const auto arrow_reader = std::make_shared<arrow::io::BufferReader>(arrow_buf);
  std::unique_ptr<parquet::ParquetFileReader> pq_reader = parquet::ParquetFileReader::Open(arrow_reader);
  ASSERT_NE(pq_reader, nullptr);
  const parquet::FileMetaData* metadata = pq_reader->metadata().get();
  ASSERT_NE(metadata, nullptr);
  EXPECT_EQ(metadata->num_row_groups(), 1);
  EXPECT_EQ(metadata->num_rows(), 3);

  // Read independently through Arrow so a matching reader bug cannot hide shifted values after NULLs.
  auto reader = parquet::arrow::OpenFile(arrow_reader, arrow::default_memory_pool()).ValueOrDie();
  std::shared_ptr<arrow::Table> actual;
  ASSERT_TRUE(reader->ReadTable(&actual).ok());
  const auto integers = std::static_pointer_cast<arrow::Int32Array>(actual->column(0)->chunk(0));
  EXPECT_EQ(integers->Value(0), 1);
  EXPECT_TRUE(integers->IsNull(1));
  EXPECT_EQ(integers->Value(2), 3);
  const auto doubles = std::static_pointer_cast<arrow::DoubleArray>(actual->column(1)->chunk(0));
  EXPECT_TRUE(doubles->IsNull(0));
  EXPECT_EQ(doubles->Value(1), 2.5);
  EXPECT_TRUE(doubles->IsNull(2));
}

// Regression: a column declared nullable whose segment carries no NULL vector (as produced by the PartitionOperator on
// an aggregate's output) used to be written without definition levels, which crashed inside Parquet.
TEST_F(ParquetFormatWriterTest, WritesNullableColumnsFromNonNullableSegments) {
  TableColumnDefinitions nullable_schema;
  nullable_schema.emplace_back("int_col", DataType::kInt, /*nullable=*/true);
  nullable_schema.emplace_back("dbl_col", DataType::kDouble, /*nullable=*/true);

  const auto int_seg = std::make_shared<ValueSegment<int32_t>>(std::vector<int32_t>{1, 2, 3});
  const auto dbl_seg = std::make_shared<ValueSegment<double>>(std::vector<double>{0.5, 1.5, 2.5});
  ASSERT_FALSE(int_seg->IsNullable());
  ASSERT_FALSE(dbl_seg->IsNullable());
  const auto chunk = std::make_shared<Chunk>(Segments({int_seg, dbl_seg}));

  std::string output_bytes;
  ParquetFormatWriter::Configuration config;
  config.compression = parquet::Compression::UNCOMPRESSED;
  ParquetFormatWriter writer{config};
  writer.SetOutputHandler([&output_bytes](const char* data, size_t size) { output_bytes.append(data, size); });

  writer.Initialize(nullable_schema);
  writer.ProcessChunk(chunk);
  writer.Finalize();

  const auto arrow_buf = arrow::Buffer::FromString(output_bytes);
  const auto arrow_reader = std::make_shared<arrow::io::BufferReader>(arrow_buf);
  std::unique_ptr<parquet::ParquetFileReader> pq_reader = parquet::ParquetFileReader::Open(arrow_reader);
  ASSERT_NE(pq_reader, nullptr);
  ASSERT_EQ(pq_reader->metadata()->num_rows(), 3);

  // Every value is present: the double column reads back in full with definition level 1.
  const auto column_reader = pq_reader->RowGroup(0)->Column(1);
  auto* double_reader = dynamic_cast<parquet::DoubleReader*>(column_reader.get());
  ASSERT_NE(double_reader, nullptr);
  std::array<double, 3> values{};
  std::array<int16_t, 3> definition_levels{};
  int64_t values_read = 0;
  const int64_t levels_read =
      double_reader->ReadBatch(3, definition_levels.data(), nullptr, values.data(), &values_read);
  EXPECT_EQ(levels_read, 3);
  EXPECT_EQ(values_read, 3);
  EXPECT_EQ(definition_levels, (std::array<int16_t, 3>{1, 1, 1}));
  EXPECT_EQ(values, (std::array<double, 3>{0.5, 1.5, 2.5}));
}

}  // namespace skyrise
