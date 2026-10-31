#include "coordinator_client.hpp"

#include "function/function_utils.hpp"
#include "utils/assert.hpp"

namespace skyrise {

CoordinatorClient::CoordinatorClient() {
  credentials_provider_ = std::make_shared<Aws::Auth::EnvironmentAWSCredentialsProvider>();
  if (!credentials_provider_ || (*credentials_provider_).GetAWSCredentials().IsExpiredOrEmpty()) {
    Fail("AWS credentials are missing or expired. Please export AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.\n");
  }
  client_configuration_ = GenerateClientConfig();
}

std::shared_ptr<const Aws::CloudWatch::CloudWatchClient> CoordinatorClient::GetCloudWatchClient() const {
  const std::scoped_lock<std::mutex> lock(cloudwatch_mutex_);
  if (!cloudwatch_client_) {
    cloudwatch_client_ =
        std::make_shared<const Aws::CloudWatch::CloudWatchClient>(credentials_provider_, client_configuration_);
  }
  return cloudwatch_client_;
}

std::shared_ptr<const Aws::EC2::EC2Client> CoordinatorClient::GetEc2Client() const {
  const std::scoped_lock<std::mutex> lock(ec2_mutex_);
  if (!ec2_client_) {
    ec2_client_ = std::make_shared<const Aws::EC2::EC2Client>(credentials_provider_, client_configuration_);
  }
  return ec2_client_;
}

std::shared_ptr<const Aws::Glue::GlueClient> CoordinatorClient::GetGlueClient() const {
  const std::scoped_lock<std::mutex> lock(glue_mutex_);
  if (!glue_client_) {
    glue_client_ = std::make_shared<const Aws::Glue::GlueClient>(credentials_provider_, client_configuration_);
  }
  return glue_client_;
}

std::shared_ptr<const Aws::IAM::IAMClient> CoordinatorClient::GetIamClient() const {
  const std::scoped_lock<std::mutex> lock(iam_mutex_);
  if (!iam_client_) {
    iam_client_ = std::make_shared<const Aws::IAM::IAMClient>(credentials_provider_, client_configuration_);
  }
  return iam_client_;
}

std::shared_ptr<const Aws::Pricing::PricingClient> CoordinatorClient::GetPricingClient() const {
  const std::scoped_lock<std::mutex> lock(pricing_mutex_);
  if (!pricing_client_) {
    auto pricing_configuration = client_configuration_;
    pricing_configuration.region = kPricingEndpoint;
    pricing_client_ = std::make_shared<const Aws::Pricing::PricingClient>(credentials_provider_, pricing_configuration);
  }
  return pricing_client_;
}

std::shared_ptr<const Aws::SSM::SSMClient> CoordinatorClient::GetSsmClient() const {
  const std::scoped_lock<std::mutex> lock(ssm_mutex_);
  if (!ssm_client_) {
    ssm_client_ = std::make_shared<const Aws::SSM::SSMClient>(credentials_provider_, client_configuration_);
  }
  return ssm_client_;
}

std::shared_ptr<const Aws::XRay::XRayClient> CoordinatorClient::GetXRayClient() const {
  const std::scoped_lock<std::mutex> lock(xray_mutex_);
  if (!xray_client_) {
    xray_client_ = std::make_shared<const Aws::XRay::XRayClient>(credentials_provider_, client_configuration_);
  }
  return xray_client_;
}

}  // namespace skyrise
