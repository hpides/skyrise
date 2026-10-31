#include "utils/compression.hpp"

#include <gtest/gtest.h>

namespace skyrise {

TEST(CompressionUtilsTest, CompressDecompressTest) {
  const std::string compression_input =
      "ThisIsACompressionTestThisIsACompressionTestThisIsACompressionTestThisIsACompressionTest";
  for (const std::optional<int> level : {std::optional<int>{}, std::optional<int>{1}, std::optional<int>{9}}) {
    const std::string compression_output = Compress(compression_input, level);
    GTEST_ASSERT_LE(compression_output.size(), compression_input.size());
    const std::string decompression_output = Decompress(compression_output, compression_input.size());
    GTEST_ASSERT_EQ(compression_input, decompression_output);
  }
}

}  // namespace skyrise
