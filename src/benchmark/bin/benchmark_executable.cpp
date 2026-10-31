#include "benchmark_executable.hpp"

#include <cstdlib>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>

#include <aws/core/Aws.h>
#include <aws/core/utils/logging/ConsoleLogSystem.h>
#include <aws/core/utils/logging/LogLevel.h>
#include <cxxopts.hpp>

#include "client/coordinator_client.hpp"
#include "micro_benchmark/ec2/ec2_benchmark_runner.hpp"
#include "micro_benchmark/ec2/ec2_startup_benchmark.hpp"
#include "micro_benchmark/ec2/ec2_storage_benchmark.hpp"
#include "micro_benchmark/lambda/lambda_benchmark.hpp"
#include "micro_benchmark/lambda/lambda_benchmark_runner.hpp"
#include "system_benchmark/system_benchmark.hpp"
#include "system_benchmark/system_benchmark_runner.hpp"
#include "system_benchmark/system_benchmark_utils.hpp"
#include "utils/assert.hpp"
#include "utils/costs/cost_calculator.hpp"
#include "utils/filesystem.hpp"
#include "utils/git_metadata.hpp"
#include "utils/time.hpp"

BenchmarkExecutable::BenchmarkExecutable(const std::string& executable_name, const std::string& benchmark_name)
    : cli_options_(executable_name, benchmark_name), cli_option_adder_(cli_options_.add_options()) {
  cli_option_adder_("output", "The output file <file.json>", cxxopts::value<std::string>());

  sdk_options_.httpOptions.installSigPipeHandler = true;
}

cxxopts::OptionAdder& BenchmarkExecutable::GetOptionAdder() { return cli_option_adder_; }

cxxopts::ParseResult& BenchmarkExecutable::GetParseResult(
    int argc, char* argv[]) {  // NOLINT(cppcoreguidelines-avoid-c-arrays,hicpp-avoid-c-arrays,modernize-avoid-c-arrays)
  cli_option_adder_("disable_metering", "Disable metering.", cxxopts::value<bool>());
  cli_option_adder_("verbose", "Show the verbose status log", cxxopts::value<bool>());
  cli_option_adder_("help", "Print the usage overview", cxxopts::value<bool>());

  cli_options_.parse_positional({"output"});
  cli_options_.positional_help("OUTPUT");

  cli_parse_result_ = cli_options_.parse(argc, argv);

  if (cli_parse_result_.contains("help")) {
    std::cout << cli_options_.help();

    // NOLINTNEXTLINE(concurrency-mt-unsafe)
    std::exit(0);
  }

  // Reject stray arguments. Exactly one positional (the OUTPUT file) is expected; any further positional lands in
  // unmatched(). Silently swallowing extras is a foot-gun: e.g. passing a query config file positionally
  // ("... --after_repetition_delays_min 0 config.json") instead of via --query_config_filepath makes the benchmark
  // run with default settings (worker_count 1) and no visible error. Fail loudly with the offending tokens instead.
  if (!cli_parse_result_.unmatched().empty()) {
    std::string joined;
    for (const auto& argument : cli_parse_result_.unmatched()) {
      joined.append(joined.empty() ? "" : " ").append(argument);
    }
    throw std::invalid_argument(
        "Unrecognized argument(s): '" + joined +
        "'. Options must be passed as --name value (e.g. --query_config_filepath config.json); only a single OUTPUT "
        "file may be given positionally.");
  }

  if (!cli_parse_result_.contains("output")) {
    throw cxxopts::exceptions::requested_option_not_present("OUTPUT");
  }

  if (!cli_parse_result_.contains("disable_metering")) {
    request_tracker_ = std::make_shared<skyrise::RequestTracker>();
    request_tracker_->Install(&sdk_options_);
    enable_metering_ = true;
  }

  if (cli_parse_result_.contains("verbose")) {
    const Aws::Utils::Logging::LogLevel log_level{Aws::Utils::Logging::LogLevel::Info};
    const Aws::Utils::Logging::LogLevel crt_log_level{Aws::Utils::Logging::LogLevel::Warn};
    sdk_options_.loggingOptions.logLevel = log_level;
    sdk_options_.loggingOptions.logger_create_fn = [log_level] {
      return Aws::MakeShared<Aws::Utils::Logging::ConsoleLogSystem>("console_logger", log_level);
    };
    sdk_options_.loggingOptions.crt_logger_create_fn = [crt_log_level] {
      return Aws::MakeShared<Aws::Utils::Logging::DefaultCRTLogSystem>("default_crt_logger", crt_log_level);
    };
  }

  InitializeClients();

  return cli_parse_result_;
}

const skyrise::CoordinatorClient& BenchmarkExecutable::GetClient() const { return *client_; }

std::shared_ptr<const skyrise::CostCalculator> BenchmarkExecutable::GetCostCalculator() const {
  return cost_calculator_;
}

std::shared_ptr<skyrise::Ec2BenchmarkRunner> BenchmarkExecutable::GetEc2BenchmarkRunner() const {
  return ec2_benchmark_runner_;
}

std::shared_ptr<skyrise::LambdaBenchmarkRunner> BenchmarkExecutable::GetLambdaBenchmarkRunner() const {
  return lambda_benchmark_runner_;
}

void BenchmarkExecutable::ExecuteBenchmark(const std::shared_ptr<skyrise::AbstractBenchmark>& benchmark) {
  const auto benchmark_result = [&] {
    if (std::dynamic_pointer_cast<skyrise::Ec2StartupBenchmark>(benchmark) ||
        std::dynamic_pointer_cast<skyrise::Ec2StorageBenchmark>(benchmark)) {
      return benchmark->Run(ec2_benchmark_runner_);
      // NOLINTNEXTLINE(bugprone-branch-clone)
    } else if (std::dynamic_pointer_cast<skyrise::LambdaBenchmark>(benchmark)) {
      return benchmark->Run(lambda_benchmark_runner_);
      // NOLINTNEXTLINE(bugprone-branch-clone)
    } else if (std::dynamic_pointer_cast<skyrise::SystemBenchmark>(benchmark)) {
      return benchmark->Run(system_benchmark_runner_);
      // NOLINTNEXTLINE(bugprone-branch-clone)
    } else if (std::dynamic_pointer_cast<skyrise::AbstractBenchmark>(benchmark)) {
      return benchmark->Run(lambda_benchmark_runner_);
    } else {
      Fail("Unknown benchmark type.");
    }
  }();

  const auto output = BuildOutput(benchmark->Name(), cli_parse_result_, benchmark_result);
  skyrise::WriteStringToFile(output.View().WriteReadable(), cli_parse_result_["output"].as<std::string>());

  DeinitializeClients();

  PrintRequestSummary();
}

Aws::Utils::Json::JsonValue BenchmarkExecutable::BuildOutput(
    const std::string& benchmark_name, const cxxopts::ParseResult& parse_result,
    const Aws::Utils::Array<Aws::Utils::Json::JsonValue>& benchmark_result) {
  Aws::Utils::Json::JsonValue context;
  context.WithString("name", benchmark_name)
      .WithString("commit", GitMetadata::CommitSha1())
      .WithString("date", skyrise::GetFormattedTimestamp("%Y/%m/%d-%H:%M:%S"));

  // Infrastructure microbenchmarks do not define the system benchmark's query options.
  if (parse_result.contains("query_id")) {
    context.WithString("query", parse_result["query_id"].as<std::string>())
        .WithObject("query_config", skyrise::ParseJoinConfigurationFilePath(
                                        parse_result.as_optional<std::string>("query_config_filepath")))
        .WithString("SF", parse_result["scale_factor"].as<std::string>())
        .WithInt64("worker_memory_size_mb", parse_result.as_optional<size_t>("worker_memory_size_mb").value_or(-1));
  }

  return Aws::Utils::Json::JsonValue().WithObject("context", context).WithArray("runs", benchmark_result);
}

void BenchmarkExecutable::InitializeClients() {
  Aws::InitAPI(sdk_options_);

  client_ = std::make_shared<skyrise::CoordinatorClient>();

  cost_calculator_ =
      std::make_shared<const skyrise::CostCalculator>(client_->GetPricingClient(), client_->GetClientRegion());

  ec2_benchmark_runner_ =
      std::make_shared<skyrise::Ec2BenchmarkRunner>(client_->GetEc2Client(), client_->GetSsmClient(), enable_metering_);

  lambda_benchmark_runner_ = std::make_shared<skyrise::LambdaBenchmarkRunner>(
      client_->GetIamClient(), client_->GetLambdaClient(), client_->GetSqsClient(), cost_calculator_,
      client_->GetClientRegion(), enable_metering_);

  system_benchmark_runner_ = std::make_shared<skyrise::SystemBenchmarkRunner>(
      client_->GetIamClient(), client_->GetLambdaClient(), client_->GetS3Client(), client_->GetSqsClient(),
      cost_calculator_, client_->GetClientRegion(), enable_metering_);
}

void BenchmarkExecutable::DeinitializeClients() { Aws::ShutdownAPI(sdk_options_); }

void BenchmarkExecutable::PrintRequestSummary() {
  if (request_tracker_) {
    request_tracker_->WriteSummaryToStream(&std::cout);
  }
}
