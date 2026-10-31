#include "storage/io_handle/object_buffer.hpp"

#include <algorithm>

#include <gtest/gtest.h>

namespace skyrise {

class ObjectBufferTest : public ::testing::Test {
 protected:
  void SetUp() override {
    data_x_ = std::vector<char>(size_, 'x');
    data_y_ = std::vector<char>(size_, 'y');
    data_z_ = std::vector<char>(size_, 'z');

    first_buffer_ = std::make_shared<ByteBuffer>(size_);
    second_buffer_ = std::make_shared<ByteBuffer>(size_);
    third_buffer_ = std::make_shared<ByteBuffer>(size_);

    first_buffer_->Resize(size_);
    second_buffer_->Resize(size_);
    third_buffer_->Resize(size_);

    std::copy_n(data_x_.data(), size_, first_buffer_->Data());
    std::copy_n(data_y_.data(), size_, second_buffer_->Data());
    std::copy_n(data_z_.data(), size_, third_buffer_->Data());
  }

  const size_t size_ = 100;
  std::shared_ptr<ByteBuffer> first_buffer_;
  std::shared_ptr<ByteBuffer> second_buffer_;
  std::shared_ptr<ByteBuffer> third_buffer_;
  std::vector<char> data_x_;
  std::vector<char> data_y_;
  std::vector<char> data_z_;
};

TEST_F(ObjectBufferTest, TestReadFromSingleBuffer) {
  const std::map<Range, std::shared_ptr<ByteBuffer>> request_buffer = {{{0, size_}, first_buffer_}};
  ObjectBuffer object_buffer(request_buffer);
  auto const result = object_buffer.Read(0, size_);

  EXPECT_EQ(strncmp(result->CharData(), data_x_.data(), 100), 0);
  EXPECT_EQ(size_, result->Size());
  EXPECT_EQ(first_buffer_->Size(), data_x_.size());
}

TEST_F(ObjectBufferTest, TestReadAllDataFromMultipleMergedBuffers) {
  const size_t read_offset = 0;
  const size_t n_bytes = 200;

  ObjectBuffer object_buffer({{{0, size_}, first_buffer_}, {{size_, 2 * size_}, second_buffer_}});
  auto const result = object_buffer.Read(read_offset, n_bytes);

  EXPECT_EQ(n_bytes, result->Size());
  EXPECT_EQ(strncmp(result->CharData(), data_x_.data(), 100), 0);
  EXPECT_EQ(strncmp(result->CharData() + 100, data_y_.data(), 100), 0);
  EXPECT_EQ(first_buffer_->Size(), data_x_.size());
  EXPECT_EQ(second_buffer_->Size(), data_y_.size());
}

TEST_F(ObjectBufferTest, TestReadDataPartlyFromMultipleMergedBuffers) {
  const size_t read_offset = 0;
  const size_t n_bytes = 250;

  ObjectBuffer object_buffer(
      {{{0, size_}, first_buffer_}, {{size_, 2 * size_}, second_buffer_}, {{2 * size_, 3 * size_}, third_buffer_}});
  auto const result = object_buffer.Read(read_offset, n_bytes);

  EXPECT_EQ(n_bytes, result->Size());
  EXPECT_EQ(strncmp(result->CharData(), data_x_.data(), 100), 0);
  EXPECT_EQ(strncmp(result->CharData() + 100, data_y_.data(), 100), 0);
  EXPECT_EQ(strncmp(result->CharData() + 200, data_z_.data(), 50), 0);
  EXPECT_EQ(first_buffer_->Size(), data_x_.size());
  EXPECT_EQ(second_buffer_->Size(), data_y_.size());
  EXPECT_EQ(third_buffer_->Size(), data_z_.size());
}

TEST_F(ObjectBufferTest, TestReadDataPartlyInBetweenFromMultipleMergedBuffers) {
  const size_t read_offset = 175;
  const size_t n_bytes = 50;

  ObjectBuffer object_buffer(
      {{{0, size_}, first_buffer_}, {{size_, 2 * size_}, second_buffer_}, {{2 * size_, 3 * size_}, third_buffer_}});
  auto const result = object_buffer.Read(read_offset, n_bytes);

  EXPECT_EQ(n_bytes, result->Size());
  EXPECT_EQ(strncmp(result->CharData(), data_y_.data(), 25), 0);
  EXPECT_EQ(strncmp(result->CharData() + 25, data_z_.data(), 25), 0);
  EXPECT_EQ(first_buffer_->Size(), data_x_.size());
  EXPECT_EQ(second_buffer_->Size(), data_y_.size());
  EXPECT_EQ(third_buffer_->Size(), data_z_.size());
}

TEST_F(ObjectBufferTest, TestOrderOfBuffers) {
  const size_t read_offset = 175;
  const size_t n_bytes = 50;

  ObjectBuffer object_buffer;
  object_buffer.AddBuffer({{2 * size_, 3 * size_}, third_buffer_});
  object_buffer.AddBuffer({{size_, 2 * size_}, second_buffer_});
  object_buffer.AddBuffer({{0, size_}, first_buffer_});

  auto result = object_buffer.Read(read_offset, n_bytes);

  EXPECT_EQ(n_bytes, result->Size());
  EXPECT_EQ(strncmp(result->CharData(), data_y_.data(), 25), 0);
  EXPECT_EQ(strncmp(result->CharData() + 25, data_z_.data(), 25), 0);

  const ObjectBuffer object_buffer_2(
      {{{2 * size_, 3 * size_}, third_buffer_}, {{0, size_}, first_buffer_}, {{size_, 2 * size_}, second_buffer_}});

  result = object_buffer.Read(read_offset, n_bytes);

  EXPECT_EQ(n_bytes, result->Size());
  EXPECT_EQ(strncmp(result->CharData(), data_y_.data(), 25), 0);
  EXPECT_EQ(strncmp(result->CharData() + 25, data_z_.data(), 25), 0);
  EXPECT_EQ(first_buffer_->Size(), data_x_.size());
  EXPECT_EQ(second_buffer_->Size(), data_y_.size());
  EXPECT_EQ(third_buffer_->Size(), data_z_.size());
}

TEST_F(ObjectBufferTest, TestReadExceedsBufferSizeFromMultipleMergedBuffers) {
  const size_t read_offset = 75;
  const size_t n_bytes = 126;
  const size_t expected_size = 125;

  ObjectBuffer object_buffer({{{0, size_}, first_buffer_}, {{size_, 2 * size_}, second_buffer_}});

  auto const result = object_buffer.Read(read_offset, n_bytes);

  EXPECT_EQ(expected_size, result->Size());
  EXPECT_EQ(strncmp(result->CharData(), data_x_.data(), 25), 0);
  EXPECT_EQ(strncmp(result->CharData() + 25, data_y_.data(), 100), 0);
}

// Assert tests: verify that ObjectBuffer's public API raises on invalid inputs.

// Assert "Buffer size != than its declared range" (MergeBuffers line, reachable via public API):
// Insert a ByteBuffer whose Size() doesn't match the declared range width, then trigger a
// cross-buffer Read that routes through MergeBuffers.
TEST_F(ObjectBufferTest, AssertOnMismatchedBufferSizeInMerge) {
  // first_buffer_ has size_ bytes (properly sized for range [0, size_)).
  // under_sized has capacity size_ but Size()==0 because Resize was never called —
  // the declared range [size_, 2*size_) claims size_ bytes, but the buffer is empty.
  auto const under_sized = std::make_shared<ByteBuffer>(size_);  // reserved but not resized → Size()==0

  ObjectBuffer object_buffer;
  object_buffer.AddBuffer({{0, size_}, first_buffer_});
  object_buffer.AddBuffer({{size_, 2 * size_}, under_sized});

  // Read crosses the boundary; MergeBuffers is invoked and detects the size mismatch.
  EXPECT_THROW(object_buffer.Read(0, 2 * size_), std::exception);
}

// Assert "Gap between merged ranges; ObjectBuffer cannot serve request from registered buffers":
// Insert two non-adjacent ranges with a gap, then issue a Read that spans across the gap.
// MergeBuffers fires when it detects the write cursor advances beyond the covered region.
TEST_F(ObjectBufferTest, AssertOnGapBetweenMergedRanges) {
  // Buffers cover [0, size_) and [2*size_, 3*size_), leaving a gap at [size_, 2*size_).
  ObjectBuffer object_buffer;
  object_buffer.AddBuffer({{0, size_}, first_buffer_});
  object_buffer.AddBuffer({{2 * size_, 3 * size_}, third_buffer_});

  // A Read spanning both buffers passes through MergeBuffers, which detects the gap.
  EXPECT_THROW(object_buffer.Read(0, 3 * size_), std::exception);
}

// Verify that a Read with a single properly-sized buffer does NOT throw (baseline sanity check
// confirming the above tests target only the invalid-input branches).
TEST_F(ObjectBufferTest, NoAssertOnValidSingleBuffer) {
  ObjectBuffer object_buffer;
  object_buffer.AddBuffer({{0, size_}, first_buffer_});
  EXPECT_NO_THROW(object_buffer.Read(0, size_));
}

}  // namespace skyrise
