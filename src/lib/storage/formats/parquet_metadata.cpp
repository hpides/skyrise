#include "parquet_metadata.hpp"

#include <limits>

#include <arrow/util/base64.h>

#include "utils/assert.hpp"

namespace skyrise {

std::string SerializeParquetMetadata(const std::shared_ptr<parquet::FileMetaData>& metadata) {
  Assert(metadata != nullptr, "Missing Parquet metadata.");
  return arrow::util::base64_encode(metadata->SerializeToString());
}

std::shared_ptr<parquet::FileMetaData> DeserializeParquetMetadata(const std::string& encoded_metadata) {
  const auto decoded = arrow::util::base64_decode(encoded_metadata);
  Assert(decoded.ok(), decoded.status().ToString());
  const auto& bytes = decoded.ValueOrDie();
  Assert(!bytes.empty() && bytes.size() <= std::numeric_limits<uint32_t>::max(),
         "Invalid serialized Parquet metadata size.");
  auto size = static_cast<uint32_t>(bytes.size());
  auto metadata = parquet::FileMetaData::Make(bytes.data(), &size);
  Assert(size == bytes.size(), "Unexpected trailing bytes in Parquet metadata.");
  return metadata;
}

}  // namespace skyrise
