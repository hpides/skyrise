#pragma once

#include <map>
#include <memory>

#include <aws/ec2/model/InstanceType.h>

#include "utils/costs/cost_calculator.hpp"
#include "utils/costs/pricing.hpp"

namespace skyrise {

inline constexpr PricingLambda kMockPricingLambda{
    .price_request = 0.0000002L,
    .price_gb_second = 0.0000166667L,
    .price_provisioned_gb_second = 0.0000097222L,
    .price_provisioned_concurrency_gb_second = 0.0000041667L,
};

inline constexpr PricingS3 kMockPricingS3{
    .price_request_tier1 = 0.000005L,
    .price_request_tier2 = 0.0000004L,
    .price_returned_gb_select = 0.0007L,
    .price_scanned_gb_select = 0.002L,
    .price_storage_tag_hours = 0.00000001L,
    .price_storage_gb_months = 0.023L,
};

inline constexpr PricingXray kMockPricingXray{
    .price_per_accessed_trace = 0.0000005L,
    .price_per_stored_trace = 0.000005L,
};

inline constexpr PricingSqs kMockPricingSqs{
    .price_standard_requests = 0.0000004L,
    .price_fifo_requests = 0.0000005L,
    .price_fair_requests = 0.0000005L,
};

inline const std::map<Aws::EC2::Model::InstanceType, Ec2Pricing> kMockPricingEc2 = {
    {Aws::EC2::Model::InstanceType::c6gn_16xlarge, Ec2Pricing{.price_per_hour = 2.7648L}},
    {Aws::EC2::Model::InstanceType::m6g_medium, Ec2Pricing{.price_per_hour = 0.0385L}},
    {Aws::EC2::Model::InstanceType::t4g_nano, Ec2Pricing{.price_per_hour = 0.0042L}},
};

inline Pricing CreateMockPricing() {
  return {kMockPricingLambda, kMockPricingS3, kMockPricingXray, kMockPricingSqs, kMockPricingEc2};
}

inline std::shared_ptr<CostCalculator> CreateMockCostCalculator() {
  return std::make_shared<CostCalculator>(CreateMockPricing());
}

}  // namespace skyrise
