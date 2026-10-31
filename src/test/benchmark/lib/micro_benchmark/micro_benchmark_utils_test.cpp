#include "micro_benchmark/micro_benchmark_utils.hpp"

#include <iterator>
#include <stdexcept>
#include <string>
#include <vector>

#include <gtest/gtest.h>

namespace skyrise {

TEST(MicroBenchmarkUtilsTest, ParsesStorageSystemsInTheRequestedOrder) {
  EXPECT_TRUE(ParseStorageSystems({}).empty());
  EXPECT_EQ(ParseStorageSystems({"kS3", "kEfs", "kDynamoDb", "kS3"}),
            (std::vector<StorageSystem>{StorageSystem::kS3, StorageSystem::kEfs, StorageSystem::kDynamoDb,
                                        StorageSystem::kS3}));
}

TEST(MicroBenchmarkUtilsTest, ReportsUnknownStorageSystems) {
  try {
    ParseStorageSystems({"kS3", "unknown-storage"});
    FAIL() << "Unknown storage systems must be rejected.";
  } catch (const std::logic_error& error) {
    EXPECT_NE(std::string(error.what()).find("unknown-storage"), std::string::npos);
  }
}

TEST(MicroBenchmarkUtilsTest, GeneratesObjectsOfTheRequestedSize) {
  for (const size_t size : {0, 1, 4096}) {
    SCOPED_TRACE(size);
    const auto stream = GenerateRandomObject(size);
    ASSERT_NE(stream, nullptr);
    const std::string contents(std::istreambuf_iterator<char>(*stream), {});
    EXPECT_EQ(contents.size(), size);
  }
}

}  // namespace skyrise
