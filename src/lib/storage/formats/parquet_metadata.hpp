#pragma once

#include <memory>
#include <string>

#include <parquet/metadata.h>

namespace skyrise {

std::string SerializeParquetMetadata(const std::shared_ptr<parquet::FileMetaData>& metadata);
std::shared_ptr<parquet::FileMetaData> DeserializeParquetMetadata(const std::string& encoded_metadata);

}  // namespace skyrise
