#include "pricing.hpp"

#include <algorithm>
#include <utility>

#include <aws/core/utils/json/JsonSerializer.h>
#include <aws/core/utils/logging/LogMacros.h>
#include <aws/pricing/model/Filter.h>
#include <aws/pricing/model/GetProductsRequest.h>
#include <sys/utsname.h>

#include "utils/assert.hpp"

namespace skyrise {

Pricing::Pricing(std::shared_ptr<const Aws::Pricing::PricingClient> pricing_client, const std::string& client_region)
    : pricing_client_(std::move(pricing_client)),
      client_region_(client_region),
      pricing_cache_(std::make_shared<PricingCache>()) {}

Pricing::Pricing(const PricingLambda& pricing_lambda, const PricingS3& pricing_s3, const PricingXray& pricing_xray,
                 const PricingSqs& pricing_sqs, const std::map<Aws::EC2::Model::InstanceType, Ec2Pricing>& ec2_pricing)
    : pricing_client_(nullptr), client_region_(), pricing_cache_(std::make_shared<PricingCache>()) {
  pricing_cache_->pricing_lambda = std::make_shared<PricingLambda>(pricing_lambda);
  pricing_cache_->pricing_s3 = std::make_shared<PricingS3>(pricing_s3);
  pricing_cache_->pricing_xray = std::make_shared<PricingXray>(pricing_xray);
  pricing_cache_->pricing_sqs = std::make_shared<PricingSqs>(pricing_sqs);
  for (const auto& [instance_type, pricing] : ec2_pricing) {
    pricing_cache_->ec2_pricing.emplace(instance_type, std::make_shared<Ec2Pricing>(pricing));
  }
}

const std::shared_ptr<PricingLambda>& Pricing::GetLambdaPricing() const {
  const std::scoped_lock lock(pricing_cache_->mutex);
  if (pricing_cache_->pricing_lambda) {
    return pricing_cache_->pricing_lambda;
  }

  const auto pricing_lambda_map = FetchPricing("AWSLambda");
  // We price functions based on the host system's processor architecture.
  utsname cpu_information{};
  uname(&cpu_information);
  if (cpu_information.machine == std::string("aarch64")) {
    pricing_cache_->pricing_lambda = std::make_shared<PricingLambda>(PricingLambda{
        .price_request = pricing_lambda_map.at(usage_type_lambda::kRequestArm),
        .price_gb_second = pricing_lambda_map.at(usage_type_lambda::kLambdaGBSecondArm),
        .price_provisioned_gb_second = pricing_lambda_map.at(usage_type_lambda::kLambdaProvisionedGBSecondArm),
        .price_provisioned_concurrency_gb_second =
            pricing_lambda_map.at(usage_type_lambda::kLambdaProvisionedConcurrencyArm),
    });
  } else {
    pricing_cache_->pricing_lambda = std::make_shared<PricingLambda>(PricingLambda{
        .price_request = pricing_lambda_map.at(usage_type_lambda::kRequestX86),
        .price_gb_second = pricing_lambda_map.at(usage_type_lambda::kLambdaGBSecondX86),
        .price_provisioned_gb_second = pricing_lambda_map.at(usage_type_lambda::kLambdaProvisionedGBSecondX86),
        .price_provisioned_concurrency_gb_second =
            pricing_lambda_map.at(usage_type_lambda::kLambdaProvisionedConcurrencyX86),
    });
  }
  return pricing_cache_->pricing_lambda;
}

const std::shared_ptr<PricingS3>& Pricing::GetS3Pricing() const {
  const std::scoped_lock lock(pricing_cache_->mutex);
  if (pricing_cache_->pricing_s3) {
    return pricing_cache_->pricing_s3;
  }

  const auto pricing_s3_map = FetchPricing("AmazonS3");
  pricing_cache_->pricing_s3 = std::make_shared<PricingS3>(PricingS3{
      .price_request_tier1 = pricing_s3_map.at(usage_type_s3::kRequestTier1),
      .price_request_tier2 = pricing_s3_map.at(usage_type_s3::kRequestTier2),
      .price_returned_gb_select = pricing_s3_map.at(usage_type_s3::kSelectReturnedBytes),
      .price_scanned_gb_select = pricing_s3_map.at(usage_type_s3::kSelectScannedBytes),
      .price_storage_tag_hours = pricing_s3_map.at(usage_type_s3::kTagStorage),
      .price_storage_gb_months = pricing_s3_map.at(usage_type_s3::kTimedStorage),
  });
  return pricing_cache_->pricing_s3;
}

const std::shared_ptr<PricingXray>& Pricing::GetXrayPricing() const {
  const std::scoped_lock lock(pricing_cache_->mutex);
  if (pricing_cache_->pricing_xray) {
    return pricing_cache_->pricing_xray;
  }

  const auto pricing_xray_map = FetchPricing("AWSXRay");
  pricing_cache_->pricing_xray = std::make_shared<PricingXray>(PricingXray{
      .price_per_accessed_trace = pricing_xray_map.at(usage_type_xray::kXrayTracesAccessed),
      .price_per_stored_trace = pricing_xray_map.at(usage_type_xray::kXrayTracesStored),
  });
  return pricing_cache_->pricing_xray;
}

const std::shared_ptr<PricingSqs>& Pricing::GetSqsPricing() const {
  const std::scoped_lock lock(pricing_cache_->mutex);
  if (pricing_cache_->pricing_sqs) {
    return pricing_cache_->pricing_sqs;
  }

  // SQS usage-type keys (Requests-RBP / -FIFO-RBP / -Fair-RBP) were verified against the AWS Pricing API for
  // AWSQueueService in us-east-1 (group SQS-APIRequest-Tier1; Requests-RBP resolves to the standard-request price).
  // They may not be present in every region, and a missing SQS price must not crash the whole Pricing object (which
  // would break all cost calculation), so we default to 0 and WARN when a key is absent.
  const auto pricing_sqs_map = FetchPricing("AWSQueueService");
  const auto find_sqs_price = [&pricing_sqs_map](const Aws::String& usage_type) -> long double {
    const auto price = pricing_sqs_map.find(usage_type);
    if (price == pricing_sqs_map.end()) {
      AWS_LOGSTREAM_WARN("Pricing", "SQS pricing usage-type '"
                                        << usage_type << "' not found in Pricing API response; defaulting to $0.");
      return 0.0L;
    }
    return price->second;
  };
  pricing_cache_->pricing_sqs = std::make_shared<PricingSqs>(PricingSqs{
      .price_standard_requests = find_sqs_price(usage_type_sqs::kStandardRequests),
      .price_fifo_requests = find_sqs_price(usage_type_sqs::kFifoRequests),
      .price_fair_requests = find_sqs_price(usage_type_sqs::kFairRequests),
  });
  return pricing_cache_->pricing_sqs;
}

std::map<Aws::String, long double> Pricing::FetchPricing(
    const Aws::String& service_code, const std::optional<Aws::EC2::Model::InstanceType>& ec2_instance_type) const {
  Assert(pricing_client_, "No Price List API client is available for the requested pricing data.");

  std::map<Aws::String, long double> prices;

  Aws::String next_token;

  do {
    const auto outcome =
        pricing_client_->GetProducts(CreateGetProductsRequest(service_code, next_token, ec2_instance_type));
    Assert(outcome.IsSuccess(), "Price List API call was unsuccessful: " + outcome.GetError().GetMessage());
    next_token = outcome.GetResult().GetNextToken();

    const auto price_list = outcome.GetResult().GetPriceList();

    for (const auto& price : price_list) {
      // Parse JSON from outcome string.
      const Aws::Utils::Json::JsonValue price_value(price);
      const auto price_view = price_value.View();

      auto usage_type = price_view.GetObject("product").GetObject("attributes").GetString("usagetype");

      // Some usage types are prefixed (e.g., EUC1- for eu-central-1). We want to remove these prefixes to match billing
      // types universally.
      std::smatch prefix_match;
      if (std::regex_search(usage_type, prefix_match, kUsageTypePrefixRegex)) {
        usage_type = usage_type.substr(prefix_match[0].length());
      }

      if (price_view.GetObject("terms").KeyExists("OnDemand")) {
        const auto price_dimensions_view = price_view.GetObject("terms")
                                               .GetObject("OnDemand")
                                               .GetAllObjects()
                                               .cbegin()
                                               ->second.GetObject("priceDimensions")
                                               .GetAllObjects();

        if (price_dimensions_view.size() > 1) {
          Aws::Vector<std::pair<size_t, double>> unit_prices;

          for (auto const& price_dimension : price_dimensions_view) {
            const size_t begin_range = std::stoull(price_dimension.second.GetString("beginRange"));
            const long double unit_price =
                std::stold(price_dimension.second.GetObject("pricePerUnit").GetString("USD"));
            unit_prices.emplace_back(begin_range, unit_price);
          }

          std::ranges::sort(unit_prices, [](const auto& a, const auto& b) { return a.first < b.first; });
          {
            const auto [it_paginated, inserted_paginated] = prices.emplace(usage_type, unit_prices[0].second);
            if (!inserted_paginated) {
              AWS_LOGSTREAM_WARN("Pricing", "Duplicate usage_type '" << usage_type
                                                                     << "' encountered while building price map; "
                                                                        "keeping first value "
                                                                     << it_paginated->second << " and discarding "
                                                                     << unit_prices[0].second << ".");
            }
          }
        } else {
          const Aws::String single_price =
              price_dimensions_view.cbegin()->second.GetObject("pricePerUnit").GetString("USD");
          {
            const auto [it_single, inserted_single] = prices.emplace(usage_type, std::stod(single_price));
            if (!inserted_single) {
              AWS_LOGSTREAM_WARN("Pricing", "Duplicate usage_type '" << usage_type
                                                                     << "' encountered while building price map; "
                                                                        "keeping first value "
                                                                     << it_single->second << " and discarding "
                                                                     << std::stod(single_price) << ".");
            }
          }
        }
      }
    }
  } while (!next_token.empty());

  return prices;
}

Aws::Pricing::Model::GetProductsRequest Pricing::CreateGetProductsRequest(
    const Aws::String& service_code, const Aws::String& next_token,
    const std::optional<Aws::EC2::Model::InstanceType>& ec2_instance_type) const {
  // Determine location from region
  Assert(kRegionToLocation.find(client_region_) != kRegionToLocation.cend(),
         "AWS region " + client_region_ + " not supported.");

  const Aws::String& location = kRegionToLocation.at(client_region_);

  // Create filters for Price List Service API
  Aws::Vector<Aws::Pricing::Model::Filter> filters = {
      Aws::Pricing::Model::Filter()
          .WithType(Aws::Pricing::Model::FilterType::TERM_MATCH)
          .WithField("location")
          .WithValue(location),
  };
  if (service_code == "AmazonEC2") {
    Assert(ec2_instance_type.has_value(), "Instance type can not be null.");
    const std::string instance_name =
        Aws::EC2::Model::InstanceTypeMapper::GetNameForInstanceType(ec2_instance_type.value());
    filters.push_back(Aws::Pricing::Model::Filter()
                          .WithType(Aws::Pricing::Model::FilterType::TERM_MATCH)
                          .WithField("instanceType")
                          .WithValue(instance_name));
    filters.push_back(Aws::Pricing::Model::Filter()
                          .WithType(Aws::Pricing::Model::FilterType::TERM_MATCH)
                          .WithField("usagetype")
                          .WithValue("BoxUsage:" + instance_name));
    filters.push_back(Aws::Pricing::Model::Filter()
                          .WithType(Aws::Pricing::Model::FilterType::TERM_MATCH)
                          .WithField("operation")
                          .WithValue("RunInstances"));
  }

  Aws::Pricing::Model::GetProductsRequest request;
  request.SetServiceCode(service_code);
  request.SetFilters(filters);

  if (!next_token.empty()) {
    request.SetNextToken(next_token);
  }

  return request;
}

std::shared_ptr<Ec2Pricing> Pricing::GetEc2Pricing(const Aws::EC2::Model::InstanceType ec2_instance_type) const {
  const std::scoped_lock lock(pricing_cache_->mutex);
  const auto cached_pricing = pricing_cache_->ec2_pricing.find(ec2_instance_type);
  if (cached_pricing != pricing_cache_->ec2_pricing.cend()) {
    return cached_pricing->second;
  }

  const auto ec2_pricing_map = FetchPricing("AmazonEC2", ec2_instance_type);
  const auto instance_name = Aws::EC2::Model::InstanceTypeMapper::GetNameForInstanceType(ec2_instance_type);
  const auto pricing = std::make_shared<Ec2Pricing>(Ec2Pricing{ec2_pricing_map.at("BoxUsage:" + instance_name)});
  pricing_cache_->ec2_pricing.emplace(ec2_instance_type, pricing);
  return pricing;
}

}  // namespace skyrise
