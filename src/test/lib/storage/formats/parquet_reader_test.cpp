#include "storage/formats/parquet_reader.hpp"

#include <cstring>
#include <map>

#include <arrow/array/builder_binary.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/io/memory.h>
#include <arrow/record_batch.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <gtest/gtest.h>
#include <parquet/arrow/writer.h>

#include "storage/backend/mock_storage.hpp"
#include "storage/backend/test_storage.hpp"
#include "storage/io_handle/byte_buffer.hpp"
#include "storage/io_handle/object_buffer.hpp"
#include "storage/table/value_segment.hpp"
#include "testing/load_table.hpp"

namespace skyrise {

class ParquetFormatReaderTest : public ::testing::Test {
 protected:
  void SetUp() override { test_storage_ = std::make_shared<TestStorage>(); }

  std::shared_ptr<TestStorage> test_storage_;
};

TEST_F(ParquetFormatReaderTest, ArrowPredicatePushdown) {
  ParquetFormatReaderOptions parquet_options;
  parquet_options.arrow_expression = arrow::compute::less(arrow::compute::field_ref("a"), arrow::compute::literal(5));

  auto const parquet_reader =
      BuildFormatReader<ParquetFormatReader>(test_storage_, "parquet/partitioned_int_string.parquet", parquet_options);

  const auto chunk = parquet_reader->Next();
  EXPECT_EQ(5, chunk->GetSegment(static_cast<ColumnId>(0))->Size());
}

TEST_F(ParquetFormatReaderTest, ProjectionPushdown) {
  const auto parquet_options = ParquetFormatReaderOptions{};

  // Test without projection
  auto const parquet_reader =
      BuildFormatReader<ParquetFormatReader>(test_storage_, "parquet/partitioned_int_string.parquet", parquet_options);

  const auto chunk = parquet_reader->Next();
  EXPECT_EQ(2, chunk->GetColumnCount());

  // Test with projection
  auto parquet_options_projection = ParquetFormatReaderOptions{};
  parquet_options_projection.include_columns = std::vector<ColumnId>{0};
  auto const parquet_reader_projection = BuildFormatReader<ParquetFormatReader>(
      test_storage_, "parquet/partitioned_int_string.parquet", parquet_options_projection);

  const auto chunk_projection = parquet_reader_projection->Next();
  EXPECT_EQ(1, chunk_projection->GetColumnCount());
}

TEST_F(ParquetFormatReaderTest, ReadAllPartitions) {
  const ParquetFormatReaderOptions parquet_options;

  auto const parquet_reader =
      BuildFormatReader<ParquetFormatReader>(test_storage_, "parquet/partitioned_int_string.parquet", parquet_options);

  const auto chunk = parquet_reader->Next();
  EXPECT_EQ(5, chunk->GetSegment(static_cast<ColumnId>(0))->Size());
  EXPECT_TRUE(parquet_reader->HasNext());
}

TEST_F(ParquetFormatReaderTest, ReadFirstPartition) {
  ParquetFormatReaderOptions parquet_options;
  parquet_options.row_group_ids = {0};

  auto const parquet_reader =
      BuildFormatReader<ParquetFormatReader>(test_storage_, "parquet/partitioned_int_string.parquet", parquet_options);

  const auto chunk = parquet_reader->Next();
  EXPECT_EQ(5, chunk->GetSegment(static_cast<ColumnId>(0))->Size());
  EXPECT_EQ(0,
            std::static_pointer_cast<ValueSegment<int>>(chunk->GetSegment(static_cast<ColumnId>(0)))->GetTypedValue(0));
  EXPECT_FALSE(parquet_reader->HasNext());
}

TEST_F(ParquetFormatReaderTest, ReadLastPartition) {
  ParquetFormatReaderOptions parquet_options;
  parquet_options.row_group_ids = {1};

  auto const parquet_reader =
      BuildFormatReader<ParquetFormatReader>(test_storage_, "parquet/partitioned_int_string.parquet", parquet_options);

  const auto chunk = parquet_reader->Next();
  EXPECT_EQ(5, chunk->GetSegment(static_cast<ColumnId>(0))->Size());
  EXPECT_EQ(5,
            std::static_pointer_cast<ValueSegment<int>>(chunk->GetSegment(static_cast<ColumnId>(0)))->GetTypedValue(0));
  EXPECT_FALSE(parquet_reader->HasNext());
}

TEST_F(ParquetFormatReaderTest, ReadInvalidPartition) {
  ParquetFormatReaderOptions parquet_options;
  parquet_options.row_group_ids = {1};
  const std::string expected_error_message =
      "Index error: ParquetFileFragment references row group 1 but <Buffer> only has 1 row groups";

  auto const parquet_reader =
      BuildFormatReader<ParquetFormatReader>(test_storage_, "parquet/with_types.parquet", parquet_options);

  EXPECT_TRUE(parquet_reader->HasError());
  const std::string error_message = parquet_reader->GetError().GetMessage();
  // TODO(tobodner): Move Assert into skyrise namespace and use ::testing::HasSubstr() from gmock/gmock-matchers.h
  EXPECT_TRUE(0 == error_message.compare(error_message.length() - expected_error_message.length(),
                                         expected_error_message.length(), expected_error_message));
}

// Plan 4: ParquetInputProxy direct API tests.

TEST_F(ParquetFormatReaderTest, ParquetInputProxyTellAndSeek) {
  // Build a minimal ObjectBuffer backed by a small in-memory ByteBuffer.
  constexpr size_t kDataSize = 64;
  auto const byte_buf = std::make_shared<ByteBuffer>(kDataSize);
  // Fill with recognizable pattern so reads produce deterministic bytes.
  std::memset(byte_buf->Data(), 0xAB, kDataSize);

  auto const object_buffer = std::make_shared<ObjectBuffer>();
  object_buffer->AddBuffer({{0, kDataSize}, byte_buf});

  ParquetInputProxy proxy(object_buffer, kDataSize);

  // Initial position must be 0.
  const auto tell_result = proxy.Tell();
  ASSERT_TRUE(tell_result.ok());
  EXPECT_EQ(*tell_result, 0);

  // Seek to position 5 and verify.
  const auto seek_status = proxy.Seek(5);
  ASSERT_TRUE(seek_status.ok());
  const auto tell_after_seek = proxy.Tell();
  ASSERT_TRUE(tell_after_seek.ok());
  EXPECT_EQ(*tell_after_seek, 5);

  // closed() must return false (proxy is always open).
  EXPECT_FALSE(proxy.closed());

  // GetSize() must equal the object size we passed.
  const auto size_result = proxy.GetSize();
  ASSERT_TRUE(size_result.ok());
  EXPECT_EQ(*size_result, static_cast<int64_t>(kDataSize));

  // Close() should throw because it calls Fail() internally.
  // Discard the returned Status to avoid [[nodiscard]] warning.
  EXPECT_THROW(static_cast<void>(proxy.Close()), std::exception);
}

TEST_F(ParquetFormatReaderTest, ParquetInputProxyReadIntoBuffer) {
  constexpr size_t kDataSize = 32;
  auto const byte_buf = std::make_shared<ByteBuffer>(kDataSize);
  std::memset(byte_buf->Data(), 0x55, kDataSize);

  auto const object_buffer = std::make_shared<ObjectBuffer>();
  object_buffer->AddBuffer({{0, kDataSize}, byte_buf});

  ParquetInputProxy proxy(object_buffer, kDataSize);

  // Read-into-buffer (two-arg overload): read 8 bytes starting at offset 0.
  constexpr int64_t kReadBytes = 8;
  std::vector<uint8_t> out_buf(kReadBytes, 0);
  const auto read_result = proxy.Read(kReadBytes, out_buf.data());
  ASSERT_TRUE(read_result.ok());
  EXPECT_EQ(*read_result, kReadBytes);
  for (int i = 0; i < kReadBytes; ++i) {
    EXPECT_EQ(out_buf[i], 0x55u);
  }
}

// Helper: write an Arrow table to an in-memory Parquet byte-string.
namespace {
std::string WriteArrowTableToParquetBytes(const std::shared_ptr<arrow::Table>& table) {
  std::string bytes;
  auto const sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
  EXPECT_TRUE(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), sink,
                                         /*chunk_size=*/1024, parquet::default_writer_properties(),
                                         parquet::ArrowWriterProperties::Builder().store_schema()->build())
                  .ok());
  const auto buf = sink->Finish().ValueOrDie();
  bytes.assign(reinterpret_cast<const char*>(buf->data()), buf->size());
  return bytes;
}
}  // namespace

TEST_F(ParquetFormatReaderTest, PreservesNullsAcrossSupportedTypes) {
  std::vector<std::shared_ptr<arrow::Array>> arrays;
  std::vector<std::shared_ptr<arrow::Field>> fields;
  std::vector<AllTypeVariant> non_null_values;
  std::vector<std::vector<bool>> column_nulls;
  const std::vector<std::vector<bool>> null_patterns = {
      {true, false, true, false, false, true},
      std::vector<bool>(6, true),
      std::vector<bool>(6, false),
  };
  const auto add_column = [&](auto& builder, const auto& value, const AllTypeVariant& expected) {
    for (const auto& nulls : null_patterns) {
      for (const bool is_null : nulls) {
        ASSERT_TRUE((is_null ? builder.AppendNull() : builder.Append(value)).ok());
      }
      auto array = builder.Finish().ValueOrDie();
      fields.push_back(arrow::field("column_" + std::to_string(fields.size()), array->type(), true));
      arrays.push_back(std::move(array));
      non_null_values.push_back(expected);
      column_nulls.push_back(nulls);
    }
  };

  arrow::Int32Builder ints;
  arrow::Int64Builder longs;
  arrow::FloatBuilder floats;
  arrow::DoubleBuilder doubles;
  arrow::BooleanBuilder booleans;
  arrow::StringBuilder strings;
  arrow::LargeStringBuilder large_strings;
  arrow::BinaryBuilder binary;
  arrow::FixedSizeBinaryBuilder fixed_binary(arrow::fixed_size_binary(4));
  arrow::Date32Builder dates;
  arrow::TimestampBuilder timestamps(arrow::timestamp(arrow::TimeUnit::MICRO), arrow::default_memory_pool());
  add_column(ints, int32_t{42}, int32_t{42});
  add_column(longs, int64_t{12345678900}, int64_t{12345678900});
  add_column(floats, 1.5f, 1.5f);
  add_column(doubles, 2.5, 2.5);
  add_column(booleans, true, int32_t{1});
  add_column(strings, std::string("hello"), std::string("hello"));
  add_column(large_strings, std::string("large"), std::string("large"));
  add_column(binary, std::string("a\0bc", 4), std::string("a\0bc", 4));
  add_column(fixed_binary, std::string("a\0bc", 4), std::string("a\0bc", 4));
  add_column(dates, int32_t{1}, int64_t{1});
  add_column(timestamps, int64_t{1234567000}, int64_t{1234567000});

  const auto table = arrow::Table::Make(arrow::schema(fields), arrays);
  const auto bytes = WriteArrowTableToParquetBytes(table);
  const auto buffer = std::make_shared<ByteBuffer>();
  buffer->Resize(bytes.size());
  std::memcpy(buffer->Data(), bytes.data(), bytes.size());
  const auto object = std::make_shared<ObjectBuffer>();
  object->AddBuffer({{0, bytes.size()}, buffer});

  for (const bool dates_as_strings : {false, true}) {
    ParquetFormatReaderOptions options;
    options.parse_dates_as_string = dates_as_strings;
    ParquetFormatReader reader(object, bytes.size(), options);
    ASSERT_FALSE(reader.HasError()) << reader.GetError().GetMessage();
    size_t row_offset = 0;
    while (reader.HasNext()) {
      const auto chunk = reader.Next();
      ASSERT_EQ(chunk->GetColumnCount(), fields.size());
      for (ColumnId column = 0; column < fields.size(); ++column) {
        const auto segment = chunk->GetSegment(column);
        for (ChunkOffset row = 0; row < chunk->Size(); ++row) {
          SCOPED_TRACE("column=" + std::to_string(column) + " row=" + std::to_string(row_offset + row));
          auto expected = non_null_values[column];
          if (dates_as_strings && fields[column]->type()->id() == arrow::Type::DATE32) {
            expected = std::string("1970-01-02");
          }
          if (column_nulls[column][row_offset + row]) {
            EXPECT_TRUE(VariantIsNull((*segment)[row]));
          } else {
            EXPECT_EQ((*segment)[row], expected);
          }
        }
      }
      row_offset += chunk->Size();
    }
    EXPECT_EQ(row_offset, 6u);
  }
}

TEST_F(ParquetFormatReaderTest, ReadsLargeStringColumn) {
  // Build a single-column Arrow table with large_utf8 (LARGE_STRING) type and
  // read it back via ParquetFormatReader to exercise the
  // ArrowColumnToTypedSegment<std::string, LargeStringArray> specialisation.
  arrow::LargeStringBuilder builder;
  ASSERT_TRUE(builder.Append("hello").ok());
  ASSERT_TRUE(builder.Append("world").ok());
  ASSERT_TRUE(builder.Append("skyrise").ok());
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());

  const auto schema = arrow::schema({arrow::field("text", arrow::large_utf8())});
  const auto table = arrow::Table::Make(schema, {array});

  const std::string bytes = WriteArrowTableToParquetBytes(table);
  const size_t byte_size = bytes.size();

  auto const byte_buf = std::make_shared<ByteBuffer>();
  byte_buf->Resize(byte_size);
  std::memcpy(byte_buf->Data(), bytes.data(), byte_size);
  auto const object_buffer = std::make_shared<ObjectBuffer>();
  object_buffer->AddBuffer({{0, byte_size}, byte_buf});

  ParquetFormatReader reader(object_buffer, byte_size);
  ASSERT_FALSE(reader.HasError());
  ASSERT_TRUE(reader.HasNext());

  const auto chunk = reader.Next();
  ASSERT_NE(chunk, nullptr);
  EXPECT_EQ(chunk->GetColumnCount(), 1u);

  const auto segment = std::static_pointer_cast<ValueSegment<std::string>>(chunk->GetSegment(static_cast<ColumnId>(0)));
  ASSERT_EQ(segment->Size(), 3u);
  EXPECT_EQ(segment->GetTypedValue(0), "hello");
  EXPECT_EQ(segment->GetTypedValue(1), "world");
  EXPECT_EQ(segment->GetTypedValue(2), "skyrise");
}

TEST_F(ParquetFormatReaderTest, ReadsFixedSizeBinaryColumn) {
  // Build a single-column Arrow table with fixed_size_binary(4) type and read
  // it back via ParquetFormatReader to exercise
  // ArrowFixedSizeBinaryColumnToStringSegment.
  constexpr int kByteWidth = 4;
  arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(kByteWidth));
  ASSERT_TRUE(builder.Append("abcd").ok());
  ASSERT_TRUE(builder.Append("efgh").ok());
  ASSERT_TRUE(builder.Append("ijkl").ok());
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());

  const auto schema = arrow::schema({arrow::field("blob", arrow::fixed_size_binary(kByteWidth))});
  const auto table = arrow::Table::Make(schema, {array});

  const std::string bytes = WriteArrowTableToParquetBytes(table);
  const size_t byte_size = bytes.size();

  auto const byte_buf = std::make_shared<ByteBuffer>();
  byte_buf->Resize(byte_size);
  std::memcpy(byte_buf->Data(), bytes.data(), byte_size);
  auto const object_buffer = std::make_shared<ObjectBuffer>();
  object_buffer->AddBuffer({{0, byte_size}, byte_buf});

  ParquetFormatReader reader(object_buffer, byte_size);
  ASSERT_FALSE(reader.HasError());
  ASSERT_TRUE(reader.HasNext());

  const auto chunk = reader.Next();
  ASSERT_NE(chunk, nullptr);
  EXPECT_EQ(chunk->GetColumnCount(), 1u);

  const auto segment = std::static_pointer_cast<ValueSegment<std::string>>(chunk->GetSegment(static_cast<ColumnId>(0)));
  ASSERT_EQ(segment->Size(), 3u);
  EXPECT_EQ(segment->GetTypedValue(0), "abcd");
  EXPECT_EQ(segment->GetTypedValue(1), "efgh");
  EXPECT_EQ(segment->GetTypedValue(2), "ijkl");
}

TEST_F(ParquetFormatReaderTest, ReadsInt64Column) {
  // Build a single-column Arrow table with int64 type and read it back via
  // ParquetFormatReader to exercise ArrowColumnToTypedSegment<int64_t, Int64Array>.
  arrow::Int64Builder builder;
  ASSERT_TRUE(builder.Append(100LL).ok());
  ASSERT_TRUE(builder.Append(200LL).ok());
  ASSERT_TRUE(builder.Append(300LL).ok());
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());

  const auto schema = arrow::schema({arrow::field("val", arrow::int64())});
  const auto table = arrow::Table::Make(schema, {array});

  const std::string bytes = WriteArrowTableToParquetBytes(table);
  const size_t byte_size = bytes.size();

  auto const byte_buf = std::make_shared<ByteBuffer>();
  byte_buf->Resize(byte_size);
  std::memcpy(byte_buf->Data(), bytes.data(), byte_size);
  auto const object_buffer = std::make_shared<ObjectBuffer>();
  object_buffer->AddBuffer({{0, byte_size}, byte_buf});

  ParquetFormatReader reader(object_buffer, byte_size);
  ASSERT_FALSE(reader.HasError());
  ASSERT_TRUE(reader.HasNext());

  const auto chunk = reader.Next();
  ASSERT_NE(chunk, nullptr);
  EXPECT_EQ(chunk->GetColumnCount(), 1u);

  const auto segment = std::static_pointer_cast<ValueSegment<int64_t>>(chunk->GetSegment(static_cast<ColumnId>(0)));
  ASSERT_EQ(segment->Size(), 3u);
  EXPECT_EQ(segment->GetTypedValue(0).value(), 100LL);
  EXPECT_EQ(segment->GetTypedValue(1).value(), 200LL);
  EXPECT_EQ(segment->GetTypedValue(2).value(), 300LL);
}

TEST_F(ParquetFormatReaderTest, ReadsDoubleColumn) {
  // Build a single-column Arrow table with double type and read it back via
  // ParquetFormatReader to exercise ArrowColumnToTypedSegment<double, DoubleArray>.
  arrow::DoubleBuilder builder;
  ASSERT_TRUE(builder.Append(1.5).ok());
  ASSERT_TRUE(builder.Append(2.5).ok());
  ASSERT_TRUE(builder.Append(3.5).ok());
  std::shared_ptr<arrow::Array> array;
  ASSERT_TRUE(builder.Finish(&array).ok());

  const auto schema = arrow::schema({arrow::field("val", arrow::float64())});
  const auto table = arrow::Table::Make(schema, {array});

  const std::string bytes = WriteArrowTableToParquetBytes(table);
  const size_t byte_size = bytes.size();

  auto const byte_buf = std::make_shared<ByteBuffer>();
  byte_buf->Resize(byte_size);
  std::memcpy(byte_buf->Data(), bytes.data(), byte_size);
  auto const object_buffer = std::make_shared<ObjectBuffer>();
  object_buffer->AddBuffer({{0, byte_size}, byte_buf});

  ParquetFormatReader reader(object_buffer, byte_size);
  ASSERT_FALSE(reader.HasError());
  ASSERT_TRUE(reader.HasNext());

  const auto chunk = reader.Next();
  ASSERT_NE(chunk, nullptr);
  EXPECT_EQ(chunk->GetColumnCount(), 1u);

  const auto segment = std::static_pointer_cast<ValueSegment<double>>(chunk->GetSegment(static_cast<ColumnId>(0)));
  ASSERT_EQ(segment->Size(), 3u);
  EXPECT_DOUBLE_EQ(segment->GetTypedValue(0).value(), 1.5);
  EXPECT_DOUBLE_EQ(segment->GetTypedValue(1).value(), 2.5);
  EXPECT_DOUBLE_EQ(segment->GetTypedValue(2).value(), 3.5);
}

}  // namespace skyrise
