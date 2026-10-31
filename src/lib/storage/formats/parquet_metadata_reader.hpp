#pragma once

#include <arrow/dataset/file_base.h>
#include <arrow/dataset/file_parquet.h>
#include <arrow/dataset/scanner.h>
#include <arrow/io/file.h>

#include "constants.hpp"
#include "parquet_reader.hpp"

namespace skyrise {

class ParquetFormatMetadataReader {
 public:
  using Configuration = ParquetFormatReaderOptions;

  static std::shared_ptr<ObjectBuffer> CalculatePageOffsets(const std::shared_ptr<ObjectReader>& object_reader,
                                                            const size_t object_size,
                                                            const Configuration& configuration = Configuration(),
                                                            const size_t footer_length = kParquetFooterSizeBytes);

 private:
  static std::shared_ptr<ObjectBuffer> CalculatePageOffsetsFromMetadata(
      const std::shared_ptr<parquet::FileMetaData>& metadata, size_t object_size, const Configuration& configuration);

  static void ComputeByteRange(parquet::FileMetaData* file_metadata, int64_t source_size, int row_group_index,
                               int column_index, std::vector<std::pair<size_t, size_t>>& ranges);

  static constexpr int64_t kMaxDictionaryHeaderSize = 100;
};

}  //  namespace skyrise
