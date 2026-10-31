#include "micro_benchmark/ec2/ec2_benchmark_result.hpp"

#include <chrono>
#include <set>
#include <stdexcept>

#include <gtest/gtest.h>

#include "testing/mock_cost_calculator.hpp"

namespace skyrise {

TEST(Ec2BenchmarkResultTest, InitializeAndFinalize) {
  const Aws::EC2::Model::InstanceType instance_type = Aws::EC2::Model::InstanceType::t4g_nano;
  const size_t concurrent_instance_count = 20;
  const size_t repetition_count = 10;
  Ec2BenchmarkResult benchmark_result(instance_type, concurrent_instance_count, repetition_count);

  for (size_t i = 0; i < repetition_count; ++i) {
    for (size_t j = 0; j < concurrent_instance_count; ++j) {
      EXPECT_FALSE(benchmark_result.IsResultComplete());
      EXPECT_FALSE(benchmark_result.IsRepetitionComplete(i));
      benchmark_result.RegisterInstanceColdstart(i, std::to_string(j), 1.0);
      benchmark_result.RegisterInstanceTermination(i, std::to_string(j), 2.0);
    }

    EXPECT_TRUE(benchmark_result.IsRepetitionComplete(i));
    EXPECT_FALSE(benchmark_result.IsRepetitionFinalized(i));
    benchmark_result.FinalizeRepetition(i, 1.0);
    EXPECT_TRUE(benchmark_result.IsRepetitionFinalized(i));
  }

  EXPECT_TRUE(benchmark_result.IsResultComplete());
  EXPECT_FALSE(benchmark_result.IsResultFinalized());
  benchmark_result.FinalizeResult(10.0);
  EXPECT_TRUE(benchmark_result.IsResultFinalized());
  EXPECT_EQ(benchmark_result.GetDurationMs(), 10.0);
}

TEST(Ec2BenchmarkResultTest, Exceptions) {
  const Aws::EC2::Model::InstanceType instance_type = Aws::EC2::Model::InstanceType::t4g_nano;
  const size_t concurrent_instance_count = 3;
  const size_t repetition_count = 2;
  Ec2BenchmarkResult benchmark_result(instance_type, concurrent_instance_count, repetition_count);

  for (size_t i = 0; i < repetition_count; ++i) {
    for (size_t j = 0; j < concurrent_instance_count; ++j) {
      EXPECT_ANY_THROW(benchmark_result.FinalizeRepetition(i, 1.0));
      EXPECT_ANY_THROW(benchmark_result.FinalizeResult(10.0));
      EXPECT_ANY_THROW(benchmark_result.GetDurationMs());
      benchmark_result.RegisterInstanceColdstart(i, std::to_string(j), 1.0);
      benchmark_result.RegisterInstanceTermination(i, std::to_string(j), 2.0);
    }

    EXPECT_NO_THROW(benchmark_result.FinalizeRepetition(i, 1.0));
  }

  EXPECT_NO_THROW(benchmark_result.FinalizeResult(10.0));
}

TEST(Ec2BenchmarkResultTest, TracksEachTransitionAndRejectsDuplicateRegistrations) {
  Ec2BenchmarkResult result(Aws::EC2::Model::InstanceType::t4g_nano, 1, 2);
  EXPECT_FALSE(result.ContainsInstanceColdstartDuration(0, "instance"));
  EXPECT_THROW(result.ContainsInstanceStopDuration(0, "instance"), std::logic_error);
  EXPECT_THROW(result.ContainsInstanceWarmstartDuration(0, "instance"), std::logic_error);
  EXPECT_THROW(result.ContainsInstanceTerminationDuration(0, "instance"), std::logic_error);

  result.RegisterInstanceColdstart(0, "instance", 10.0);
  EXPECT_TRUE(result.ContainsInstanceColdstartDuration(0, "instance"));
  EXPECT_FALSE(result.ContainsInstanceStopDuration(0, "instance"));
  EXPECT_FALSE(result.ContainsInstanceWarmstartDuration(0, "instance"));
  EXPECT_FALSE(result.ContainsInstanceTerminationDuration(0, "instance"));
  EXPECT_FALSE(result.IsRepetitionComplete(0));
  EXPECT_THROW(result.RegisterInstanceColdstart(0, "instance", 20.0), std::logic_error);

  result.RegisterInstanceStop(0, "instance", 30.0);
  result.RegisterInstanceWarmstart(0, "instance", 40.0);
  result.RegisterInstanceTermination(0, "instance", 50.0);
  EXPECT_TRUE(result.ContainsInstanceStopDuration(0, "instance"));
  EXPECT_TRUE(result.ContainsInstanceWarmstartDuration(0, "instance"));
  EXPECT_TRUE(result.ContainsInstanceTerminationDuration(0, "instance"));
  EXPECT_THROW(result.RegisterInstanceStop(0, "instance", 31.0), std::logic_error);
  EXPECT_THROW(result.RegisterInstanceWarmstart(0, "instance", 41.0), std::logic_error);
  EXPECT_THROW(result.RegisterInstanceTermination(0, "instance", 51.0), std::logic_error);

  const auto& transitions = result.GetRepetitionResults()[0].invocation_results.at("instance").instance_transitions;
  EXPECT_DOUBLE_EQ(transitions.coldstart_duration_ms, 10.0);
  EXPECT_EQ(transitions.stop_duration_ms, 30.0);
  EXPECT_EQ(transitions.warmstart_duration_ms, 40.0);
  EXPECT_EQ(transitions.termination_duration_ms, 50.0);
  EXPECT_FALSE(result.ContainsInstanceColdstartDuration(1, "instance"));
  EXPECT_FALSE(result.IsResultComplete());
}

TEST(Ec2BenchmarkResultTest, RepeatedRunningNotificationsKeepTheOriginalBillingStart) {
  const auto start = std::chrono::steady_clock::time_point{};
  Ec2BenchmarkResult result(Aws::EC2::Model::InstanceType::t4g_nano, 1, 1);
  result.RegisterInstanceColdstart(0, "instance", 5.0);
  result.RegisterInstanceBillingStarts(0, "instance", start, false);
  result.RegisterInstanceBillingStarts(0, "instance", start + std::chrono::seconds(5), false);
  result.RegisterInstanceBillingStops(0, "instance", start + std::chrono::seconds(20));
  result.RegisterInstanceStop(0, "instance", 2.0);
  result.RegisterInstanceWarmstart(0, "instance", 3.0);
  result.RegisterInstanceBillingStarts(0, "instance", start + std::chrono::seconds(30), true);
  result.RegisterInstanceBillingStarts(0, "instance", start + std::chrono::seconds(35), true);
  result.RegisterInstanceBillingStops(0, "instance", start + std::chrono::seconds(80));

  const auto& running =
      result.GetRepetitionResults()[0].invocation_results.at("instance").instance_transitions.running_state;
  EXPECT_DOUBLE_EQ(running.coldstart_running_state_duration_ms, 20000.0);
  EXPECT_DOUBLE_EQ(running.warmstart_running_state_duration_ms, 50000.0);
  EXPECT_FALSE(running.warmstart_running_timestamp.has_value());
}

TEST(Ec2BenchmarkResultTest, BillsEveryColdAndWarmStartWithTheMinimumDuration) {
  Ec2BenchmarkResult result(Aws::EC2::Model::InstanceType::t4g_nano, 2, 2);
  const auto start = std::chrono::steady_clock::time_point{};
  const auto register_instance = [&](const size_t repetition, const std::string& id, const size_t cold_ms,
                                     const std::optional<size_t> warm_ms) {
    result.RegisterInstanceColdstart(repetition, id, 5.0);
    result.RegisterInstanceBillingStarts(repetition, id, start, false);
    result.RegisterInstanceBillingStops(repetition, id, start + std::chrono::milliseconds(cold_ms));
    if (warm_ms) {
      result.RegisterInstanceStop(repetition, id, 2.0);
      result.RegisterInstanceWarmstart(repetition, id, 3.0);
      const auto warm_start = start + std::chrono::hours(1);
      result.RegisterInstanceBillingStarts(repetition, id, warm_start, true);
      result.RegisterInstanceBillingStops(repetition, id, warm_start + std::chrono::milliseconds(*warm_ms));
    }
    result.RegisterInstanceTermination(repetition, id, 1.0);
  };
  register_instance(0, "short", 1000, std::nullopt);
  register_instance(0, "long", 90000, std::nullopt);
  register_instance(1, "short-warmup", 70000, 2000);
  register_instance(1, "long-warmup", 1000, 120000);
  EXPECT_DOUBLE_EQ(result.GetBilledDurationMs(), 460000.0);
  EXPECT_THROW(result.GetRepetitionColdstartCost(0), std::logic_error);
  EXPECT_THROW(result.GetRepetitionWarmstartCost(0), std::logic_error);

  const auto calculator = CreateMockCostCalculator();
  // The fixed mock price is $0.0042/hour; each start is billed for at least 60 seconds.
  const double price_per_second = 0.0042 / 3600.0;
  for (size_t calculation = 0; calculation < 2; ++calculation) {
    SCOPED_TRACE(calculation);
    EXPECT_NEAR(result.CalculateColdstartCost(calculator), 280 * price_per_second, 1e-12);
    EXPECT_NEAR(result.CalculateWarmstartCost(calculator), 180 * price_per_second, 1e-12);
    EXPECT_NEAR(result.GetRepetitionColdstartCost(0), 150 * price_per_second, 1e-12);
    EXPECT_NEAR(result.GetRepetitionColdstartCost(1), 130 * price_per_second, 1e-12);
    EXPECT_DOUBLE_EQ(result.GetRepetitionWarmstartCost(0), 0.0);
    EXPECT_NEAR(result.GetRepetitionWarmstartCost(1), 180 * price_per_second, 1e-12);
  }
}

TEST(Ec2BenchmarkResultTest, StoresInvocationPayloadsOnlyInTheirRepetition) {
  Ec2BenchmarkResult result(Aws::EC2::Model::InstanceType::t4g_nano, 2, 2);
  for (size_t repetition = 0; repetition < 2; ++repetition) {
    result.RegisterInstanceColdstart(repetition, "first", 1.0);
    result.RegisterInstanceColdstart(repetition, "second", 1.0);
  }
  result.SetInvocationResults(Aws::Utils::Json::JsonValue(R"({"invocations":[{"value":17},{"value":23}]})"), 0);
  result.SetInvocationResults(Aws::Utils::Json::JsonValue(R"({"unrelated":"value"})"), 0);

  std::set<int> values;
  for (const auto& [id, invocation] : result.GetRepetitionResults()[0].invocation_results) {
    values.insert(invocation.result_json.View().GetInteger("value"));
  }
  EXPECT_EQ(values, (std::set<int>{17, 23}));
  for (const auto& [id, invocation] : result.GetRepetitionResults()[1].invocation_results) {
    EXPECT_FALSE(invocation.result_json.View().ValueExists("value"));
  }
}

}  // namespace skyrise
