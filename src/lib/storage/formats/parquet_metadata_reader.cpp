#include "parquet_metadata_reader.hpp"

#include <algorithm>
#include <cstdint>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>

#include <arrow/compute/expression.h>
#include <parquet/arrow/schema.h>

#include "configuration.hpp"
#include "constants.hpp"
#include "utils/assert.hpp"
#include "utils/unit_conversion.hpp"

namespace skyrise {

std::shared_ptr<ObjectBuffer> ParquetFormatMetadataReader::CalculatePageOffsets(
    const std::shared_ptr<ObjectReader>& object_reader, const size_t object_size, const Configuration& configuration,
    const size_t footer_length) {
  if (configuration.file_metadata) {
    return CalculatePageOffsetsFromMetadata(configuration.file_metadata, object_size, configuration);
  }
  size_t footer_request_size = std::min(object_size, static_cast<size_t>(footer_length));
  Assert(footer_request_size >= 8, "Footer request size needs to be at least 8 bytes.");
  auto footer_buffer = std::make_shared<ByteBuffer>(footer_request_size);
  auto read_error = object_reader->ReadTail(footer_request_size, footer_buffer.get());
  Assert(!read_error.IsError(), read_error.GetMessage());

  // The file metadata size is 4 bytes at position -8 to -4 of the footer tail.
  Assert(footer_buffer->Size() == footer_request_size, "Truncated Parquet footer.");
  uint32_t footer_size = 0;
  for (size_t i = 0; i < kParquetFooterMetadataSizeBytes; ++i) {
    footer_size |= static_cast<uint32_t>(static_cast<unsigned char>(
                       footer_buffer->Data()[footer_request_size - kParquetFooterMetadataOffsetBytes + i]))
                   << (8 * i);
  }

  Assert(static_cast<size_t>(footer_size) + kParquetFooterMetadataOffsetBytes <= object_size,
         "Parquet footer size out of range; file may be malformed or truncated.");

  if (footer_size > footer_request_size - kParquetFooterMetadataOffsetBytes) {
    // Reread footer with adapted file metadata size.
    footer_request_size = footer_size + kParquetFooterMetadataOffsetBytes;
    footer_buffer = std::make_shared<ByteBuffer>(footer_request_size);
    read_error = object_reader->ReadTail(footer_request_size, footer_buffer.get());
    Assert(!read_error.IsError(), read_error.GetMessage());
  }

  Assert(footer_buffer->Size() == footer_request_size &&
             std::string_view(footer_buffer->CharData() + footer_request_size - 4, 4) == "PAR1",
         "Invalid Parquet footer.");
  auto metadata_size = footer_size;
  const auto metadata = parquet::FileMetaData::Make(
      footer_buffer->Data() + footer_request_size - kParquetFooterMetadataOffsetBytes - footer_size, &metadata_size);
  auto result = CalculatePageOffsetsFromMetadata(metadata, object_size, configuration);
  result->AddBuffer({{object_size - footer_request_size, object_size}, footer_buffer});
  return result;
}

/**
 * Merges overlapping and adjacent ranges of a vector sorted by start offset into their union, so that every byte is
 * requested once and no range is truncated. Ranges overlap when columns are requested out of file order: a column
 * chunk that lies between two chunks already merged into one range would otherwise be registered twice.
 */
void MergeOverlappingRanges(std::vector<std::pair<size_t, size_t>>& ranges) {
  std::vector<std::pair<size_t, size_t>> merged;
  for (const auto& range : ranges) {
    if (range.first >= range.second) {
      continue;
    }
    if (!merged.empty() && range.first <= merged.back().second) {
      merged.back().second = std::max(merged.back().second, range.second);
    } else {
      merged.push_back(range);
    }
  }
  ranges = std::move(merged);
}

std::shared_ptr<ObjectBuffer> ParquetFormatMetadataReader::CalculatePageOffsetsFromMetadata(
    const std::shared_ptr<parquet::FileMetaData>& metadata, const size_t object_size,
    const Configuration& configuration) {
  std::vector<std::pair<size_t, size_t>> ranges;
  std::vector<int> columns;
  if (configuration.include_columns.has_value()) {
    columns.assign(configuration.include_columns->begin(), configuration.include_columns->end());
  } else {
    // No projection means the scanner reads every column, rather than just the footer.
    columns.resize(metadata->num_columns());
    std::iota(columns.begin(), columns.end(), 0);
  }
  if (configuration.arrow_expression.has_value()) {
    std::shared_ptr<arrow::Schema> schema;
    const auto schema_status = parquet::arrow::FromParquetSchema(metadata->schema(), &schema);
    Assert(schema_status.ok(), schema_status.ToString());
    for (const auto& field : arrow::compute::FieldsInExpression(*configuration.arrow_expression)) {
      auto const field_path = field.FindOne(*schema);
      Assert(field_path.ok(), field_path.status().ToString());
      const auto& indices = field_path.ValueOrDie().indices();
      Assert(indices.size() == 1, "Nested Parquet predicate fields are not supported.");
      columns.push_back(indices.front());
    }
  }
  std::sort(columns.begin(), columns.end());
  columns.erase(std::unique(columns.begin(), columns.end()), columns.end());

  // Fetch each column needed by the projection or predicate in the requested nonempty row groups.
  auto row_groups = configuration.row_group_ids.value_or(std::vector<int32_t>{});
  if (!configuration.row_group_ids.has_value()) {
    row_groups.resize(metadata->num_row_groups());
    std::iota(row_groups.begin(), row_groups.end(), 0);
  }
  for (const auto row_group : row_groups) {
    Assert(row_group >= 0 && row_group < metadata->num_row_groups(), "Invalid Parquet row-group index.");
    if (metadata->RowGroup(row_group)->num_rows() == 0) {
      continue;
    }
    for (const int column : columns) {
      Assert(column >= 0 && column < metadata->num_columns(), "Invalid Parquet column index.");
      ComputeByteRange(metadata.get(), object_size, row_group, column, ranges);
    }
  }
  std::sort(ranges.begin(), ranges.end());
  MergeOverlappingRanges(ranges);

  const auto object_buffer = std::make_shared<ObjectBuffer>();
  for (auto const range : ranges) {
    const auto byte_buffer = std::make_shared<ByteBuffer>(range.second - range.first);
    object_buffer->AddBuffer({range, byte_buffer});
  }

  return object_buffer;
}

void ParquetFormatMetadataReader::ComputeByteRange(parquet::FileMetaData* file_metadata, int64_t source_size,
                                                   int row_group_index, int column_index,
                                                   std::vector<std::pair<size_t, size_t>>& ranges) {
  // Adapted from https://github.com/apache/arrow/blob/master/cpp/src/parquet/file_reader.cc
  auto row_group_metadata = file_metadata->RowGroup(row_group_index);
  auto column_metadata = row_group_metadata->ColumnChunk(column_index);

  int64_t column_start = column_metadata->data_page_offset();
  // The chunk starts at its dictionary page when it has one. A column chunk of an empty row group (a partition that
  // received no rows) consists of a dictionary page only and reports data_page_offset 0, so the dictionary page
  // offset is the only valid start in that case.
  if (column_metadata->has_dictionary_page() && column_metadata->dictionary_page_offset() > 0 &&
      (column_start <= 0 || column_start > column_metadata->dictionary_page_offset())) {
    column_start = column_metadata->dictionary_page_offset();
  }

  int64_t column_length = column_metadata->total_compressed_size();
  if (column_start < 0 || column_length < 0) {
    throw std::logic_error("Invalid column metadata (corrupt file?)");
  }
  if (column_start > source_size || column_length > source_size - column_start) {
    throw std::logic_error("Invalid column metadata (corrupt file?)");
  }

  const int64_t column_end = column_start + column_length;

  // PARQUET-816 workaround for old files created by older parquet-mr
  const parquet::ApplicationVersion& version = file_metadata->writer_version();
  if (version.VersionLt(parquet::ApplicationVersion::PARQUET_816_FIXED_VERSION())) {
    const int64_t bytes_remaining = source_size - column_end;
    const int64_t padding = std::min<int64_t>(kMaxDictionaryHeaderSize, bytes_remaining);
    column_length += padding;
  }

  // TODO(tobodner): Consider more edge cases here when building the byte ranges.
  size_t start = column_start;
  const size_t end = column_start + column_length;

  if (ranges.empty()) {
    ranges.emplace_back(start, end);
    return;
  }
  if (start - ranges.back().second > kReadRequestPaddingSizeBytes ||
      ranges.back().second - ranges.back().first >= kS3ReadRequestSizeBytes) {
    ranges.emplace_back(start, end);
  } else {
    start = ranges.back().first;
    ranges.back() = {start, end};
  }
}

}  // namespace skyrise
