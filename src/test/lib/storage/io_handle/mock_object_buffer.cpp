#include "mock_object_buffer.hpp"

#include "storage/backend/test_storage.hpp"
#include "utils/assert.hpp"

namespace skyrise {

MockObjectBuffer::MockObjectBuffer(const std::string& data_path, std::shared_ptr<Storage> storage)
    : storage_(std::move(storage)) {
  const auto reader = storage_->OpenForReading(data_path);
  auto const byte_buffer = std::make_shared<ByteBuffer>();

  // Surface a status error (e.g. a missing file) BEFORE the size guard below. A missing object reports size 0, so
  // gating the error check on data_size_ > 0 would silently swallow the not-found error and construct an empty buffer
  // — which callers like LoadTable rely on to throw (regression fixed here).
  const ObjectStatus& status = reader->GetStatus();
  Assert(status.GetError().GetType() != StorageErrorType::kNotFound, "File not found.");
  Assert(!status.GetError().IsError(), status.GetError().GetMessage());
  data_size_ = status.GetSize();

  // ObjectReader::Read uses an INCLUSIVE [first_byte, last_byte] range (see abstract_storage.hpp), whereas
  // ObjectBuffer's Range below is half-open [first, last). Reading [0, data_size_] would request data_size_ + 1 bytes
  // (one past EOF); the last valid byte index is data_size_ - 1. Skip the read for a genuinely empty (but
  // existing) file.
  if (data_size_ > 0) {
    const StorageError storage_error = reader->Read(0, data_size_ - 1, byte_buffer.get());
    Assert(!storage_error.IsError(), storage_error.GetMessage());
  }
  AddBuffer({{0, data_size_}, byte_buffer});
}

size_t MockObjectBuffer::BufferSize() const { return data_size_; }

}  // namespace skyrise
