#include "utils/filesystem.hpp"

#include <cstdio>
#include <string>

#include <gtest/gtest.h>

namespace skyrise {

class FilesystemTest : public ::testing::Test {
 protected:
  void SetUp() override { filename_ = std::tmpnam(nullptr); }  // NOLINT(concurrency-mt-unsafe)
  void TearDown() override { std::remove(filename_.c_str()); }

  std::string filename_;
};

// The benchmark executables write their result JSON with WriteStringToFile. A second run into the same file must
// replace the first result, not append a second JSON document to it.
TEST_F(FilesystemTest, WriteStringToFileReplacesExistingContent) {
  WriteStringToFile("{\"run\": 1}", filename_);
  EXPECT_EQ(ReadFileToString(filename_), "{\"run\": 1}");

  WriteStringToFile("{\"run\": 2}", filename_);
  EXPECT_EQ(ReadFileToString(filename_), "{\"run\": 2}");
}

}  // namespace skyrise
