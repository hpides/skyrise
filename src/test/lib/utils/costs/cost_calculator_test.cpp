#include "utils/costs/cost_calculator.hpp"

#include <gtest/gtest.h>

#include "testing/mock_cost_calculator.hpp"
#include "utils/costs/pricing.hpp"
#include "utils/unit_conversion.hpp"

namespace skyrise {

class CostCalculatorTest : public ::testing::Test {
 protected:
  const Pricing pricing_ = CreateMockPricing();
  const CostCalculator cost_calculator_{pricing_};
};

TEST_F(CostCalculatorTest, CalculateCostLambda) {
  const auto& lambda_pricing = pricing_.GetLambdaPricing();

  // CalculateCostLambda returns compute cost ONLY (price_gb_second * MBToGB(mb) * (ms / 1000.0L)); the per-invocation
  // request fee is charged separately via CalculateCostLambdaRequests, so callers can count it once. Mirror the
  // impl's exact conversion helper (MBToGB) and operand order — hand-substituting decimal literals (0.5L, 0.998L, ...)
  // reassociates the long double product and can differ at the last ULP, making EXPECT_EQ flake.
  const long double lambda_cost1 = cost_calculator_.CalculateCostLambda(998, 500);
  const long double expected_cost1 = lambda_pricing->price_gb_second * MBToGB(500) * (998 / 1000.0L);

  EXPECT_EQ(lambda_cost1, expected_cost1);

  const long double lambda_cost2 = cost_calculator_.CalculateCostLambda(30, 128, false);
  const long double expected_cost2 = lambda_pricing->price_gb_second * MBToGB(128) * (30 / 1000.0L);

  EXPECT_EQ(lambda_cost2, expected_cost2);

  const long double lambda_cost3 = cost_calculator_.CalculateCostLambda(440, 256, true);
  const long double expected_cost3 = lambda_pricing->price_provisioned_gb_second * MBToGB(256) * (440 / 1000.0L);

  EXPECT_EQ(lambda_cost3, expected_cost3);

  // Mirror CalculateCostLambdaProvisionedConcurrency's order:
  // price * MBToGB(mb) * concurrent_count * (ms / 1000.0L).
  const long double provisioned_concurrency_cost =
      cost_calculator_.CalculateCostLambdaProvisionedConcurrency(60000, 1024, 100);
  const long double expected_provisioned_concurrency_cost =
      lambda_pricing->price_provisioned_concurrency_gb_second * MBToGB(1024) * 100 * (60000 / 1000.0L);

  EXPECT_EQ(provisioned_concurrency_cost, expected_provisioned_concurrency_cost);

  const long double provisioned_concurrency_cost_rounded =
      cost_calculator_.CalculateCostLambdaProvisionedConcurrencyRounded(60000, 1024, 100);
  const long double expected_provisioned_concurrency_cost_rounded =
      lambda_pricing->price_provisioned_concurrency_gb_second * 300L * 1.024L * 100L;

  EXPECT_EQ(CostCalculator::RoundTo(provisioned_concurrency_cost_rounded, 0.0000001L),
            CostCalculator::RoundTo(expected_provisioned_concurrency_cost_rounded, 0.0000001L));
}

TEST_F(CostCalculatorTest, CalculateCostS3StorageMonthly) {
  const auto& s3_pricing = pricing_.GetS3Pricing();

  // Mirror CalculateCostS3StorageMonthly's exact conversion (ByteToGB) and evaluation order
  // (price * (ByteToGB(bytes) * (hours / 730.0L))). Using MBToGB/KBToGB or a different grouping is
  // mathematically equal but not bit-identical in long double, so EXPECT_EQ would flake.
  const long double storage_cost1 = cost_calculator_.CalculateCostS3StorageMonthly(MBToByte(1023), 1);
  const long double expected_cost1 = s3_pricing->price_storage_gb_months * (ByteToGB(MBToByte(1023)) * (1 / 730.0L));
  EXPECT_EQ(storage_cost1, expected_cost1);

  const long double storage_cost2 = cost_calculator_.CalculateCostS3StorageMonthly(KBToByte(15), 72);
  const long double expected_cost2 = s3_pricing->price_storage_gb_months * (ByteToGB(KBToByte(15)) * (72 / 730.0L));
  EXPECT_EQ(storage_cost2, expected_cost2);
}

TEST_F(CostCalculatorTest, CalculateCostS3Requests) {
  const auto& s3_pricing = pricing_.GetS3Pricing();

  const long double requests_cost = cost_calculator_.CalculateCostS3Requests(700, 800);
  const long double expected_cost = (700 * s3_pricing->price_request_tier1) + (800 * s3_pricing->price_request_tier2);
  EXPECT_EQ(requests_cost, expected_cost);
}

TEST_F(CostCalculatorTest, CalculateCostS3Select) {
  const auto& s3_pricing = pricing_.GetS3Pricing();

  // Mirror CalculateCostS3Select's exact conversion (ByteToGB) and evaluation order. Hand-simplifying the byte->GB
  // conversion to `price / 1000.0L` yields a mathematically-equal but not bit-identical long double (e.g. 0.001L * p
  // vs p / 1000.0L differ at the last ULP), which makes EXPECT_EQ flake even though both values print the same.
  const long double select_cost1 = cost_calculator_.CalculateCostS3Select(MBToByte(1), MBToByte(1));
  const long double expected_cost1 = (ByteToGB(MBToByte(1)) * s3_pricing->price_returned_gb_select) +
                                     (ByteToGB(MBToByte(1)) * s3_pricing->price_scanned_gb_select);
  EXPECT_EQ(select_cost1, expected_cost1);

  const long double select_cost2 = cost_calculator_.CalculateCostS3Select(500, MBToByte(125));
  const long double expected_cost2 = (ByteToGB(500) * s3_pricing->price_returned_gb_select) +
                                     (ByteToGB(MBToByte(125)) * s3_pricing->price_scanned_gb_select);
  EXPECT_EQ(select_cost2, expected_cost2);
}

TEST_F(CostCalculatorTest, CalculateCostXray) {
  const auto& xray_pricing = pricing_.GetXrayPricing();

  // Mirror CalculateCostXray's three separate terms and order. Pre-combining scanned+accessed into
  // (11000 * price_per_accessed_trace) is mathematically equal but reassociates the long double sum, so
  // EXPECT_EQ would flake against the impl's (scanned * price) + (accessed * price).
  const long double traces_cost = cost_calculator_.CalculateCostXray(1000, 10000, 1000);
  const long double expected_cost = (xray_pricing->price_per_stored_trace * 1000) +
                                    (xray_pricing->price_per_accessed_trace * 10000) +
                                    (xray_pricing->price_per_accessed_trace * 1000);

  EXPECT_EQ(traces_cost, expected_cost);
}

TEST_F(CostCalculatorTest, CalculateCostEc2) {
  const Aws::EC2::Model::InstanceType instance_type = Aws::EC2::Model::InstanceType::c6gn_16xlarge;
  const size_t runtime = 80000;                // Total runtime of 80 seconds.
  const long double fixed_cost = 0.04608L;     // Costs for first minute.
  const long double variable_cost = 0.01536L;  // Costs for 20 seconds.

  const long double ec2_costs = cost_calculator_.CalculateCostEc2(runtime, instance_type);
  const long double expected_cost = fixed_cost + variable_cost;

  EXPECT_DOUBLE_EQ(ec2_costs, expected_cost);
}

TEST_F(CostCalculatorTest, CalculateCostEc2Minimal) {
  const Aws::EC2::Model::InstanceType instance_type = Aws::EC2::Model::InstanceType::c6gn_16xlarge;
  const size_t runtime = 10000;             // Total runtime of 10 seconds.
  const long double fixed_cost = 0.04608L;  // Costs for first minute.

  const long double ec2_costs = cost_calculator_.CalculateCostEc2(runtime, instance_type);

  EXPECT_DOUBLE_EQ(ec2_costs, fixed_cost);
}

TEST_F(CostCalculatorTest, CalculateCostLambdaRequests) {
  const auto& lambda_pricing = pricing_.GetLambdaPricing();
  const long double requests_cost = cost_calculator_.CalculateCostLambdaRequests(1234);
  const long double expected_cost = 1234 * lambda_pricing->price_request;
  EXPECT_EQ(requests_cost, expected_cost);
}

// Regression fence: CalculateCostLambda must NOT bundle the per-invocation request fee (it did, causing the
// coordinator to double-count it). The total cost of N invocations must therefore be compute(N) + N * price_request,
// with the request fee coming solely from CalculateCostLambdaRequests.
TEST_F(CostCalculatorTest, CalculateCostLambdaExcludesRequestFee) {
  const auto& lambda_pricing = pricing_.GetLambdaPricing();

  // A single invocation's compute cost carries no request fee.
  const long double compute_only = cost_calculator_.CalculateCostLambda(1000, 512);
  const long double expected_compute = lambda_pricing->price_gb_second * MBToGB(512) * (1000 / 1000.0L);
  EXPECT_EQ(compute_only, expected_compute);

  // For N invocations, request fees are counted exactly once each via CalculateCostLambdaRequests.
  constexpr size_t kInvocationCount = 7;
  const long double total = (kInvocationCount * cost_calculator_.CalculateCostLambda(1000, 512)) +
                            cost_calculator_.CalculateCostLambdaRequests(kInvocationCount);
  const long double expected_total =
      (kInvocationCount * expected_compute) + (kInvocationCount * lambda_pricing->price_request);
  EXPECT_EQ(total, expected_total);
}

TEST_F(CostCalculatorTest, CalculateCostSQSRequests) {
  const auto& sqs_pricing = pricing_.GetSqsPricing();
  const long double requests_cost = cost_calculator_.CalculateCostSQSRequests(5000);
  const long double expected_cost = 5000 * sqs_pricing->price_standard_requests;
  EXPECT_EQ(requests_cost, expected_cost);
}
}  // namespace skyrise
