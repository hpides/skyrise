#include "storage/io_handle/byte_buffer.hpp"

#include <array>

#include <gtest/gtest.h>

namespace skyrise {

TEST(ByteBufferTest, WriteToView) {
  std::array<uint8_t, 8> memory{};
  ByteBuffer buffer(memory.data(), 8);
  EXPECT_EQ(buffer.Data(), memory.data());
  // ByteBuffer(memory, length) wraps existing valid data, so Size() == length.
  EXPECT_EQ(buffer.Size(), 8);
}

// Tighten wrapping-constructor contract: the wrapper exposes the full
// view immediately and Data() must stay pinned to the external memory until
// a resize that exceeds capacity forces a copy to internal storage.
TEST(ByteBufferTest, WrappingConstructorContractPinned) {
  std::array<uint8_t, 4> memory{10, 20, 30, 40};
  ByteBuffer buffer(memory.data(), 4);

  // Data pointer must equal the external buffer's address
  EXPECT_EQ(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 4u);

  // Values accessible through the wrapper match original memory
  EXPECT_EQ(buffer.Data()[0], 10);
  EXPECT_EQ(buffer.Data()[3], 40);

  // Resize within capacity: pointer stays, size changes
  buffer.Resize(2);
  EXPECT_EQ(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 2u);

  // Resize beyond capacity: moves to internal storage, contents preserved
  buffer.Resize(8);
  EXPECT_NE(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 8u);
  EXPECT_EQ(buffer.Data()[0], 10);
}

TEST(ByteBufferTest, ResizeInBounds) {
  std::array<uint8_t, 8> memory{};
  ByteBuffer buffer(memory.data(), 8);

  buffer.Resize(0);
  EXPECT_EQ(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 0);

  buffer.Resize(5);
  EXPECT_EQ(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 5);
}

TEST(ByteBufferTest, ResizeOutOfBounds) {
  std::array<uint8_t, 8> memory{1, 2, 3, 4, 5, 6, 7, 8};
  ByteBuffer buffer(memory.data(), 8);

  buffer.Resize(0);
  EXPECT_EQ(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 0);

  buffer.Resize(8);
  EXPECT_EQ(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 8);

  buffer.Resize(10);
  EXPECT_NE(buffer.Data(), memory.data());
  EXPECT_EQ(buffer.Size(), 10);
  EXPECT_EQ(buffer.Data()[0], 1);
  EXPECT_EQ(buffer.Data()[7], 8);
}

TEST(ByteBufferTest, UpAndDownResizing) {
  std::array<uint8_t, 8> memory{1, 2, 3, 4, 5, 6, 7, 8};
  ByteBuffer buffer(memory.data(), 8);
  buffer.Resize(10);
  buffer.Data()[0] = 10;
  buffer.Data()[1] = 11;
  buffer.Resize(1);
  EXPECT_EQ(buffer.Data(), memory.data());
  EXPECT_EQ(memory[0], 10);
  EXPECT_EQ(memory[1], 2);
}

TEST(ByteBufferTest, OnlyInternalStorage) {
  ByteBuffer buffer(8);
  EXPECT_EQ(buffer.Size(), 0);
  buffer.Resize(10);
  EXPECT_EQ(buffer.Size(), 10);
}

}  // namespace skyrise
