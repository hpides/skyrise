#include "benchmark_executable.hpp"

#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "utils/filesystem.hpp"
#include "utils/git_metadata.hpp"

namespace skyrise {

class BenchmarkExecutableTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto directory_template = (std::filesystem::temp_directory_path() / "skyrise-benchmark-output-XXXXXX").string();
    const auto* directory = mkdtemp(directory_template.data());
    ASSERT_NE(directory, nullptr);
    directory_ = directory;
    output_path_ = (directory_ / "result.json").string();
    results_ = Aws::Utils::Array<Aws::Utils::Json::JsonValue>(1);
    results_[0].WithObject("metrics", Aws::Utils::Json::JsonValue().WithDouble("runtime_ms", 12.5));
  }

  void TearDown() override { std::filesystem::remove_all(directory_); }

  static cxxopts::ParseResult Parse(cxxopts::Options& options, const std::vector<std::string>& arguments) {
    std::vector<const char*> argv;
    argv.reserve(arguments.size());
    for (const auto& argument : arguments) {
      argv.push_back(argument.c_str());
    }
    return options.parse(static_cast<int>(argv.size()), argv.data());
  }

  static cxxopts::ParseResult& ParseCommandLine(BenchmarkExecutable& executable, std::vector<std::string> arguments) {
    std::vector<char*> argv;
    argv.reserve(arguments.size());
    for (auto& argument : arguments) {
      argv.push_back(argument.data());
    }
    return executable.GetParseResult(static_cast<int>(argv.size()), argv.data());
  }

  Aws::Utils::Json::JsonValue SaveOutput(const std::string& name, const cxxopts::ParseResult& parse_result) const {
    const auto output = BenchmarkExecutable::BuildOutput(name, parse_result, results_);
    WriteStringToFile(output.View().WriteReadable(), parse_result["output"].as<std::string>());
    return {ReadFileToString(output_path_)};
  }

  static cxxopts::Options SystemOptions() {
    cxxopts::Options options("systemBenchmark", "System Benchmark");
    options.add_options()("query_id", "Query", cxxopts::value<std::string>())(
        "scale_factor", "Scale factor", cxxopts::value<std::string>())("worker_memory_size_mb", "Memory",
                                                                       cxxopts::value<size_t>())(
        "query_config_filepath", "Configuration", cxxopts::value<std::string>())("output", "Output",
                                                                                 cxxopts::value<std::string>());
    options.parse_positional({"output"});
    return options;
  }

  std::filesystem::path directory_;
  std::string output_path_;
  Aws::Utils::Array<Aws::Utils::Json::JsonValue> results_;
};

TEST_F(BenchmarkExecutableTest, RequiresOutputBeforeInitializingAws) {
  BenchmarkExecutable executable("benchmark", "Benchmark");
  EXPECT_THROW(ParseCommandLine(executable, {"benchmark"}), cxxopts::exceptions::requested_option_not_present);
}

TEST_F(BenchmarkExecutableTest, RejectsUnknownOptionsBeforeInitializingAws) {
  BenchmarkExecutable executable("benchmark", "Benchmark");
  EXPECT_THROW(ParseCommandLine(executable, {"benchmark", "--unknown_option", output_path_}),
               cxxopts::exceptions::no_such_option);
}

TEST_F(BenchmarkExecutableTest, ReportsAllExtraPositionalArgumentsAndTheConfigurationOption) {
  BenchmarkExecutable executable("benchmark", "Benchmark");
  executable.GetOptionAdder()("query_id", "Query", cxxopts::value<std::string>());
  try {
    ParseCommandLine(executable, {"benchmark", "--query_id", "kTpchQ12", output_path_, "config.json", "extra"});
    FAIL() << "Extra positional arguments must be rejected before AWS initialization.";
  } catch (const std::invalid_argument& error) {
    const std::string message = error.what();
    EXPECT_NE(message.find("config.json extra"), std::string::npos);
    EXPECT_NE(message.find("--query_config_filepath"), std::string::npos);
  }
}

TEST_F(BenchmarkExecutableTest, HelpDoesNotRequireOutputOrAwsCredentials) {
  EXPECT_EXIT(
      {
        BenchmarkExecutable executable("benchmark", "Benchmark");
        std::cout.rdbuf(std::cerr.rdbuf());
        ParseCommandLine(executable, {"benchmark", "--help"});
      },
      ::testing::ExitedWithCode(0), "OUTPUT");
}

TEST_F(BenchmarkExecutableTest, WarmupOutputDoesNotRequireQueryOptions) {
  cxxopts::Options options("lambdaWarmupBenchmark", "Lambda Warmup Benchmark");
  options.add_options()("function_instance_sizes_mb", "Memory", cxxopts::value<std::vector<size_t>>())(
      "concurrent_instance_counts", "Concurrency", cxxopts::value<std::vector<size_t>>())(
      "repetition_count", "Repetitions", cxxopts::value<size_t>())("provisioning_factors", "Factors",
                                                                   cxxopts::value<std::vector<double>>())(
      "enable_provisioned_concurrency", "Provisioned concurrency", cxxopts::value<bool>())(
      "output", "Output", cxxopts::value<std::string>());
  options.parse_positional({"output"});
  const auto parsed = Parse(options, {
                                         "lambdaWarmupBenchmark",
                                         "--function_instance_sizes_mb",
                                         "128",
                                         "--concurrent_instance_counts",
                                         "1",
                                         "--repetition_count",
                                         "1",
                                         "--provisioning_factors",
                                         "1",
                                         "--enable_provisioned_concurrency=false",
                                         output_path_,
                                     });

  const auto output = SaveOutput("lambdaWarmupBenchmark", parsed);
  ASSERT_TRUE(output.WasParseSuccessful());
  const auto context = output.View().GetObject("context");
  EXPECT_EQ(context.GetString("name"), "lambdaWarmupBenchmark");
  EXPECT_EQ(context.GetString("commit"), GitMetadata::CommitSha1());
  EXPECT_FALSE(context.GetString("date").empty());
  EXPECT_FALSE(context.ValueExists("query"));
  EXPECT_FALSE(context.ValueExists("SF"));
  EXPECT_FALSE(context.ValueExists("query_config"));
  EXPECT_FALSE(context.ValueExists("worker_memory_size_mb"));
  ASSERT_EQ(output.View().GetArray("runs").GetLength(), 1);
  EXPECT_EQ(output.View().GetArray("runs")[0].WriteCompact(), results_[0].View().WriteCompact());
}

TEST_F(BenchmarkExecutableTest, SystemOutputPreservesOptionalDefaults) {
  auto options = SystemOptions();
  const auto parsed = Parse(options, {
                                         "systemBenchmark",
                                         "--query_id",
                                         "kTpchQ12",
                                         "--scale_factor",
                                         "kSf1000",
                                         output_path_,
                                     });

  const auto output = SaveOutput("systemBenchmark", parsed);
  ASSERT_TRUE(output.WasParseSuccessful());
  const auto context = output.View().GetObject("context");
  EXPECT_EQ(context.GetString("query"), "kTpchQ12");
  EXPECT_EQ(context.GetString("SF"), "kSf1000");
  EXPECT_TRUE(context.ValueExists("query_config"));
  EXPECT_TRUE(context.GetObject("query_config").GetAllObjects().empty());
  EXPECT_EQ(context.GetInt64("worker_memory_size_mb"), -1);
  ASSERT_EQ(output.View().GetArray("runs").GetLength(), 1);
  EXPECT_EQ(output.View().GetArray("runs")[0].WriteCompact(), results_[0].View().WriteCompact());
}

TEST_F(BenchmarkExecutableTest, SystemOutputPreservesExplicitConfiguration) {
  const auto config_path = (directory_ / "query configuration.json").string();
  const Aws::Utils::Json::JsonValue config(
      R"({"pipeline-3":{"worker_count":128,"join_algorithm":"kPartitionedHashJoin"}})");
  WriteStringToFile(config.View().WriteReadable(), config_path);
  auto options = SystemOptions();
  const auto parsed = Parse(options, {
                                         "systemBenchmark",
                                         "--query_id",
                                         "kTpchQ12",
                                         "--scale_factor",
                                         "kSf1000",
                                         "--worker_memory_size_mb",
                                         "7076",
                                         "--query_config_filepath",
                                         config_path,
                                         output_path_,
                                     });

  const auto output = SaveOutput("systemBenchmark", parsed);
  ASSERT_TRUE(output.WasParseSuccessful());
  const auto context = output.View().GetObject("context");
  EXPECT_EQ(context.GetString("query"), "kTpchQ12");
  EXPECT_EQ(context.GetString("SF"), "kSf1000");
  EXPECT_EQ(context.GetInt64("worker_memory_size_mb"), 7076);
  EXPECT_EQ(context.GetObject("query_config").WriteCompact(), config.View().WriteCompact());
}

}  // namespace skyrise
