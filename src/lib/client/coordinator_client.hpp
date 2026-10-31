#pragma once

#include <memory>
#include <mutex>

#include <aws/core/Aws.h>
#include <aws/core/Region.h>
#include <aws/core/auth/AWSCredentialsProvider.h>
#include <aws/core/client/ClientConfiguration.h>
#include <aws/dynamodb/DynamoDBClient.h>
#include <aws/ec2/EC2Client.h>
#include <aws/glue/GlueClient.h>
#include <aws/iam/IAMClient.h>
#include <aws/lambda/LambdaClient.h>
#include <aws/monitoring/CloudWatchClient.h>
#include <aws/pricing/PricingClient.h>
#include <aws/s3/S3Client.h>
#include <aws/sqs/SQSClient.h>
#include <aws/ssm/SSMClient.h>
#include <aws/xray/XRayClient.h>

#include "client/base_client.hpp"

namespace skyrise {

class CoordinatorClient : public BaseClient {
 public:
  CoordinatorClient();
  CoordinatorClient(const CoordinatorClient&) = delete;
  CoordinatorClient(CoordinatorClient&&) = delete;
  const CoordinatorClient& operator=(const CoordinatorClient&) = delete;
  CoordinatorClient& operator=(CoordinatorClient&&) = delete;

  ~CoordinatorClient() = default;

  std::shared_ptr<const Aws::CloudWatch::CloudWatchClient> GetCloudWatchClient() const;
  std::shared_ptr<const Aws::EC2::EC2Client> GetEc2Client() const;
  std::shared_ptr<const Aws::Glue::GlueClient> GetGlueClient() const;
  std::shared_ptr<const Aws::IAM::IAMClient> GetIamClient() const;
  std::shared_ptr<const Aws::Pricing::PricingClient> GetPricingClient() const;
  std::shared_ptr<const Aws::SSM::SSMClient> GetSsmClient() const;
  std::shared_ptr<const Aws::XRay::XRayClient> GetXRayClient() const;

 private:
  // Clients are lazy-initialized on first access to avoid constructing unused AWS clients.
  // Each client is guarded by its own mutex to allow concurrent first-access from different callers.
  mutable std::mutex cloudwatch_mutex_;
  mutable std::shared_ptr<const Aws::CloudWatch::CloudWatchClient> cloudwatch_client_;
  mutable std::mutex ec2_mutex_;
  mutable std::shared_ptr<const Aws::EC2::EC2Client> ec2_client_;
  mutable std::mutex glue_mutex_;
  mutable std::shared_ptr<const Aws::Glue::GlueClient> glue_client_;
  mutable std::mutex iam_mutex_;
  mutable std::shared_ptr<const Aws::IAM::IAMClient> iam_client_;
  mutable std::mutex pricing_mutex_;
  mutable std::shared_ptr<const Aws::Pricing::PricingClient> pricing_client_;
  mutable std::mutex ssm_mutex_;
  mutable std::shared_ptr<const Aws::SSM::SSMClient> ssm_client_;
  mutable std::mutex xray_mutex_;
  mutable std::shared_ptr<const Aws::XRay::XRayClient> xray_client_;

  std::shared_ptr<Aws::Auth::EnvironmentAWSCredentialsProvider> credentials_provider_;
  Aws::Client::ClientConfiguration client_configuration_;

  inline static const Aws::String kPricingEndpoint = Aws::Region::US_EAST_1;
};

}  // namespace skyrise
