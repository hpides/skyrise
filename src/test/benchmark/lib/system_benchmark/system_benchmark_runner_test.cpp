#include "system_benchmark/system_benchmark_runner.hpp"

#include <memory>
#include <optional>
#include <stdexcept>
#include <vector>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/lambda/model/InvokeRequest.h>
#include <gtest/gtest.h>

#include "system_benchmark/system_benchmark.hpp"
#include "testing/aws_test.hpp"

namespace skyrise {
namespace {

Aws::Client::ClientConfiguration MockClientConfig() {
  Aws::Client::ClientConfiguration config;
  config.region = "us-east-1";
  return config;
}

class RecordingLambdaClient : public Aws::Lambda::LambdaClient {
 public:
  RecordingLambdaClient() : LambdaClient(Aws::Auth::AWSCredentials("test", "test"), MockClientConfig()) {}

  Aws::Lambda::Model::InvokeOutcome Invoke(const Aws::Lambda::Model::InvokeRequest& request) const override {
    requests.push_back(request);
    payloads.emplace_back(*request.GetBody());
    if (throw_on_invoke) {
      throw std::runtime_error("Injected invocation exception");
    }
    const auto index = requests.size() - 1;
    if (failing_invocation == index) {
      return Aws::Lambda::LambdaError(Aws::Client::AWSError<Aws::Lambda::LambdaErrors>(
          Aws::Lambda::LambdaErrors::ACCESS_DENIED, "AccessDenied", "Injected invocation error", false));
    }
    auto body = std::make_unique<Aws::StringStream>();
    *body << Aws::Utils::Json::JsonValue().WithInt64("repetition", index).View().WriteCompact();
    Aws::Lambda::Model::InvokeResult result;
    result.SetStatusCode(200);
    result.ReplaceBody(body.release());
    return result;
  }

  mutable std::vector<Aws::Lambda::Model::InvokeRequest> requests;
  mutable std::vector<Aws::Utils::Json::JsonValue> payloads;
  std::optional<size_t> failing_invocation;
  bool throw_on_invoke = false;
};

// Keep the real configuration/run path, substituting only deployment and cloud invocation.
class LocalSystemBenchmarkRunner : public SystemBenchmarkRunner {
 public:
  explicit LocalSystemBenchmarkRunner(const std::shared_ptr<RecordingLambdaClient>& client)
      : SystemBenchmarkRunner(nullptr, client, nullptr, nullptr, nullptr, "us-east-1", false, false) {}

  size_t teardown_count = 0;

 protected:
  void Setup() override {
    coordinator_function_name_ = "test-coordinator";
    worker_function_name_ = "test-worker";
    shuffle_storage_identifier_ = "test-shuffle";
  }

  void Teardown() override { ++teardown_count; }
};

}  // namespace

class SystemBenchmarkRunnerTest : public ::testing::Test {
 protected:
  const AwsApi aws_api_;
  const std::shared_ptr<RecordingLambdaClient> lambda_client_ = std::make_shared<RecordingLambdaClient>();
  const std::shared_ptr<LocalSystemBenchmarkRunner> runner_ =
      std::make_shared<LocalSystemBenchmarkRunner>(lambda_client_);
};

TEST_F(SystemBenchmarkRunnerTest, ForwardsQueryConfigurationAndSeparatesRepetitionStorage) {
  const Aws::Utils::Json::JsonValue query_config(
      R"({"pipeline-3":{"worker_count":128,"join_algorithm":"kPartitionedHashJoin"}})");
  SystemBenchmark benchmark(nullptr, lambda_client_, nullptr, CompilerName::kTpch, QueryId::kTpchQ12,
                            ScaleFactor::kSf1000, 1, 2, {0}, 7076, query_config);
  EXPECT_EQ(benchmark.Name(), "systemBenchmark");
  const auto config = benchmark.GetSystemBenchmarkConfig();
  ASSERT_NE(config, nullptr);
  EXPECT_EQ(config->GetWorkerMemorySizeMb(), 7076);
  EXPECT_EQ(config->GetConcurrentInstanceCount(), 1);
  EXPECT_EQ(config->GetRepetitionCount(), 2);

  const auto results = benchmark.Run(runner_);
  ASSERT_EQ(results.GetLength(), 2);
  ASSERT_EQ(lambda_client_->requests.size(), 2);
  ASSERT_EQ(lambda_client_->payloads.size(), 2);
  EXPECT_EQ(runner_->teardown_count, 1);
  for (size_t i = 0; i < results.GetLength(); ++i) {
    SCOPED_TRACE(i);
    EXPECT_EQ(lambda_client_->requests[i].GetFunctionName(), "test-coordinator");
    EXPECT_EQ(lambda_client_->requests[i].GetInvocationType(), Aws::Lambda::Model::InvocationType::RequestResponse);
    const auto& payload = lambda_client_->payloads[i];
    ASSERT_TRUE(payload.WasParseSuccessful());
    const auto view = payload.View();
    EXPECT_EQ(view.GetString(kCoordinatorRequestCompilerNameAttribute), "kTpch");
    EXPECT_EQ(view.GetString(kCoordinatorRequestQueryPlanAttribute), "kTpchQ12");
    EXPECT_EQ(view.GetString(kCoordinatorRequestScaleFactorAttribute), "kSf1000");
    EXPECT_EQ(view.GetString(kCoordinatorRequestWorkerFunctionAttribute), "test-worker");
    EXPECT_EQ(view.GetObject(kCoordinatorRequestQueryConfigurationAttribute).WriteCompact(),
              query_config.View().WriteCompact());
    const auto storage = ObjectReference::FromJson(view.GetObject(kCoordinatorRequestShuffleStorageAttribute));
    EXPECT_EQ(storage.bucket_name, kSkyriseBenchmarkBucket);
    EXPECT_EQ(storage.identifier, "test-shuffle/repetition-" + std::to_string(i));
    EXPECT_EQ(results[i].View().GetInt64("repetition"), i);
    EXPECT_EQ(results[i].View().GetString("WorkerFunction"), "test-worker");
    EXPECT_EQ(results[i].View().GetString("CoordinatorFunction"), "test-coordinator");
  }
}

TEST_F(SystemBenchmarkRunnerTest, KeepsThePositionOfFailedInvocationsAndContinues) {
  lambda_client_->failing_invocation = 0;
  const auto config =
      std::make_shared<SystemBenchmarkConfig>(CompilerName::kTpch, QueryId::kTpchQ1, ScaleFactor::kSf1, 1, 2);
  EXPECT_FALSE(config->GetWorkerMemorySizeMb().has_value());
  const auto result = runner_->RunSystemConfig(config);
  ASSERT_NE(result, nullptr);
  const auto results = result->GetResults();
  ASSERT_EQ(results.GetLength(), 2);
  EXPECT_FALSE(results[0].View().ValueExists("repetition"));
  EXPECT_EQ(results[1].View().GetInt64("repetition"), 1);
  EXPECT_EQ(lambda_client_->requests.size(), 2);
  EXPECT_EQ(runner_->teardown_count, 1);
}

TEST_F(SystemBenchmarkRunnerTest, TearsDownWhenInvocationThrows) {
  lambda_client_->throw_on_invoke = true;
  const auto config =
      std::make_shared<SystemBenchmarkConfig>(CompilerName::kTpch, QueryId::kTpchQ1, ScaleFactor::kSf1, 1, 2);
  EXPECT_EQ(runner_->RunSystemConfig(config), nullptr);
  EXPECT_EQ(lambda_client_->requests.size(), 1);
  EXPECT_EQ(runner_->teardown_count, 1);
}

TEST_F(SystemBenchmarkRunnerTest, RejectsIncompatibleBenchmarkConfigurations) {
  const auto config = std::make_shared<AbstractBenchmarkConfig>(1, 1, std::vector<std::function<void()>>{});
  EXPECT_EQ(runner_->RunConfig(config), nullptr);
  EXPECT_TRUE(lambda_client_->requests.empty());
  EXPECT_EQ(runner_->teardown_count, 1);
}

TEST_F(SystemBenchmarkRunnerTest, RejectsAnIncompatibleRunnerBeforeInvokingFunctions) {
  SystemBenchmark benchmark(nullptr, nullptr, nullptr, CompilerName::kTpch, QueryId::kTpchQ1, ScaleFactor::kSf1, 1, 1,
                            {0});
  EXPECT_THROW(benchmark.Run(nullptr), std::logic_error);
  EXPECT_TRUE(lambda_client_->requests.empty());
}

}  // namespace skyrise
