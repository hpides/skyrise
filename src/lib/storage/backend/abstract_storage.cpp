#include "abstract_storage.hpp"

#include <string>

namespace skyrise {

using Range = std::pair<size_t, size_t>;

// This is a generic implementation for storage backends that do not wish to override this function.
StorageError ObjectReader::ReadTail(size_t num_last_bytes, ByteBuffer* buffer) {
  const ObjectStatus status = GetStatus();
  if (status.GetError().IsError()) {
    return status.GetError();
  }

  const size_t first_byte = num_last_bytes < status.GetSize() ? status.GetSize() - num_last_bytes : 0;

  return Read(first_byte, status.GetSize() - 1, buffer);
}

// NOLINTBEGIN(performance-unnecessary-value-param)
StorageError ObjectReader::ReadObjectAsync(const std::shared_ptr<ObjectBuffer>& object_buffer) {
  // Generic fallback for readers without an asynchronous implementation: fill every empty range buffer with a
  // synchronous ranged read. ObjectBuffer ranges are half-open [first, last); Read() takes an inclusive last byte.
  for (const auto& [range, byte_buffer] : *object_buffer->GetRequestBuffer()) {
    if (byte_buffer->Size() == 0) {
      const size_t inclusive_last_byte = range.second == kLastByteInFile ? kLastByteInFile : range.second - 1;
      const StorageError error = Read(range.first, inclusive_last_byte, byte_buffer.get());
      if (error.IsError()) {
        return error;
      }
    }
    if (range.second != kLastByteInFile && byte_buffer->Size() != range.second - range.first) {
      // Read() may succeed with fewer bytes, but ObjectBuffer relies on bounded buffers matching their ranges.
      // Validate filled buffers too, so a partial response cannot be accepted on a subsequent call.
      return {StorageErrorType::kIOError, "Range read returned " + std::to_string(byte_buffer->Size()) +
                                              " bytes, expected " + std::to_string(range.second - range.first)};
    }
  }
  return StorageError::Success();
}
// NOLINTEND(performance-unnecessary-value-param)

}  // namespace skyrise
