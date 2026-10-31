#include "system_benchmark/system_benchmark_utils.hpp"

#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <string>

#include <gtest/gtest.h>

#include "utils/filesystem.hpp"

namespace skyrise {

TEST(SystemBenchmarkUtilsTest, ParsesBenchmarkSelections) {
  EXPECT_EQ(ParseCompilerName("kTpch"), CompilerName::kTpch);
  EXPECT_EQ(ParseCompilerName("kEtl"), CompilerName::kEtl);
  EXPECT_EQ(ParseQueryId("kTpchQ12"), QueryId::kTpchQ12);
  EXPECT_EQ(ParseQueryId("kEtlCopyTpchOrders"), QueryId::kEtlCopyTpchOrders);
  EXPECT_EQ(ParseScaleFactor("kSf1"), ScaleFactor::kSf1);
  EXPECT_EQ(ParseScaleFactor("kSf10"), ScaleFactor::kSf10);
  EXPECT_EQ(ParseScaleFactor("kSf100"), ScaleFactor::kSf100);
  EXPECT_EQ(ParseScaleFactor("kSf1000"), ScaleFactor::kSf1000);
}

TEST(SystemBenchmarkUtilsTest, RejectsInvalidBenchmarkSelections) {
  EXPECT_THROW(ParseCompilerName("tpch"), std::logic_error);
  EXPECT_THROW(ParseQueryId("Q12"), std::logic_error);
  EXPECT_THROW(ParseScaleFactor("1000"), std::logic_error);
  EXPECT_THROW(ParseCompilerName(""), std::logic_error);
  EXPECT_THROW(ParseQueryId(""), std::logic_error);
  EXPECT_THROW(ParseScaleFactor(""), std::logic_error);

  for (const auto* compiler_name : {"kProcessMining", "kSql", "kTpcxbb"}) {
    SCOPED_TRACE(compiler_name);
    EXPECT_THROW(ParseCompilerName(compiler_name), std::logic_error);
  }
  for (const auto* query_id : {"kProcessMiningQ3", "kProcessMiningQ9", "kTpcxbbQ3", "kTpcxbbQ8"}) {
    SCOPED_TRACE(query_id);
    EXPECT_THROW(ParseQueryId(query_id), std::logic_error);
  }
}

class JoinConfigurationFileTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto path = (std::filesystem::temp_directory_path() / "skyrise-join-config-XXXXXX").string();
    const auto* directory = mkdtemp(path.data());
    ASSERT_NE(directory, nullptr);
    directory_ = directory;
    config_path_ = (directory_ / "query configuration.json").string();
  }

  void TearDown() override { std::filesystem::remove_all(directory_); }

  std::filesystem::path directory_;
  std::string config_path_;
};

TEST_F(JoinConfigurationFileTest, PreservesWorkerOnlyAndExplicitJoinConfigurations) {
  const std::string input =
      R"({"pipeline-1":{"worker_count":4},"pipeline-2":{"worker_count":8,"join_algorithm":"kBroadcastHashJoin"},"pipeline-3":{"join_algorithm":"kSortMergeJoin"}})";
  WriteStringToFile(input, config_path_);
  const auto result = ParseJoinConfigurationFilePath(config_path_);
  ASSERT_TRUE(result.WasParseSuccessful());
  EXPECT_EQ(result.View().WriteCompact(), Aws::Utils::Json::JsonValue(input).View().WriteCompact());
  EXPECT_TRUE(ParseJoinConfigurationFilePath(std::nullopt).View().GetAllObjects().empty());
}

TEST_F(JoinConfigurationFileTest, RejectsMissingAndMalformedFiles) {
  EXPECT_THROW(ParseJoinConfigurationFilePath(config_path_), std::logic_error);
  WriteStringToFile("{ malformed JSON", config_path_);
  EXPECT_THROW(ParseJoinConfigurationFilePath(config_path_), std::logic_error);
}

TEST_F(JoinConfigurationFileTest, ReportsTheInvalidAlgorithmAndPipeline) {
  WriteStringToFile(R"({"pipeline-3":{"join_algorithm":"unknown-join"}})", config_path_);
  try {
    ParseJoinConfigurationFilePath(config_path_);
    FAIL() << "Unknown join algorithms must be rejected.";
  } catch (const std::logic_error& error) {
    const std::string message = error.what();
    EXPECT_NE(message.find("unknown-join"), std::string::npos);
    EXPECT_NE(message.find("pipeline-3"), std::string::npos);
  }
}

}  // namespace skyrise
