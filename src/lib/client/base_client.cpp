#include "base_client.hpp"

#include <aws/core/client/DefaultRetryStrategy.h>
#include <aws/core/utils/threading/Executor.h>
#include <aws/s3/S3ClientConfiguration.h>

#include "configuration.hpp"
#include "utils/assert.hpp"
#include "utils/profiling/function_host_information.hpp"
#include "utils/region.hpp"

namespace {

class CustomRetryStrategy : public Aws::Client::DefaultRetryStrategy {
 public:
  explicit CustomRetryStrategy(long maxRetries = 15, long scaleFactor = 25)
      : DefaultRetryStrategy(maxRetries, scaleFactor) {}
};
}  // namespace

namespace skyrise {

BaseClient::BaseClient() {
  credentials_provider_ = std::make_shared<Aws::Auth::EnvironmentAWSCredentialsProvider>();
  if (!credentials_provider_ || (*credentials_provider_).GetAWSCredentials().IsExpiredOrEmpty()) {
    Fail("AWS credentials are missing or expired. Please export AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.\n");
  }

  client_configuration_ = GenerateClientConfig();
  client_region_ = client_configuration_.region;
}

std::shared_ptr<const Aws::DynamoDB::DynamoDBClient> BaseClient::GetDynamoDbClient() const {
  const std::scoped_lock<std::mutex> lock(client_mutex_);
  if (!dynamodb_client_) {
    auto dynamodb_config = client_configuration_;
    dynamodb_config.retryStrategy = std::make_shared<CustomRetryStrategy>();
    dynamodb_client_ = std::make_shared<const Aws::DynamoDB::DynamoDBClient>(credentials_provider_, dynamodb_config);
  }
  return dynamodb_client_;
}

std::shared_ptr<const Aws::EFS::EFSClient> BaseClient::GetEfsClient() const {
  const std::scoped_lock<std::mutex> lock(client_mutex_);
  if (!efs_client_) {
    efs_client_ = std::make_shared<const Aws::EFS::EFSClient>(credentials_provider_, client_configuration_);
  }
  return efs_client_;
}

std::shared_ptr<const Aws::Lambda::LambdaClient> BaseClient::GetLambdaClient() const {
  const std::scoped_lock<std::mutex> lock(client_mutex_);
  if (!lambda_client_) {
    lambda_client_ = std::make_shared<const Aws::Lambda::LambdaClient>(credentials_provider_, client_configuration_);
  }
  return lambda_client_;
}

std::shared_ptr<const Aws::S3::S3Client> BaseClient::GetS3Client() const {
  const std::scoped_lock<std::mutex> lock(client_mutex_);
  if (!s3_client_) {
    // Use the converting constructor to avoid a redundant IMDS probe that the default constructor triggers for region
    // detection. The client_configuration_ already has the region set.
    Aws::S3::S3ClientConfiguration s3_client_configuration(client_configuration_);
    static const size_t kCpuCount = FunctionHostInformationCollector().CollectInformationResources().cpu_count;
    s3_client_configuration.executor =
        std::make_shared<Aws::Utils::Threading::PooledThreadExecutor>(kCpuCount * kIoThreadPoolToCpuRatio);
    // Disable S3 Express One Zone authentication to prevent the DefaultS3ExpressIdentityProvider from constructing a
    // full DefaultAWSCredentialsProviderChain (which probes profile files, SSO, STS, and IMDS — all producing ERROR
    // logs on Lambda where only environment credentials are available).
    s3_client_configuration.disableS3ExpressAuth = true;
    s3_client_configuration.identityProviderSupplier =
        [](const Aws::S3::S3Client&) -> std::shared_ptr<Aws::S3::S3ExpressIdentityProvider> { return nullptr; };

    s3_client_ = std::make_shared<const Aws::S3::S3Client>(
        credentials_provider_, std::make_shared<Aws::S3::S3EndpointProvider>(), s3_client_configuration);
  }
  return s3_client_;
}

std::shared_ptr<const Aws::SQS::SQSClient> BaseClient::GetSqsClient() const {
  const std::scoped_lock<std::mutex> lock(client_mutex_);
  if (!sqs_client_) {
    sqs_client_ = std::make_shared<const Aws::SQS::SQSClient>(credentials_provider_, client_configuration_);
  }
  return sqs_client_;
}

const Aws::String& BaseClient::GetClientRegion() const { return client_region_; }

Aws::Client::ClientConfiguration BaseClient::GenerateClientConfig() {
  Aws::Client::ClientConfiguration client_configuration;
  client_configuration.scheme = kHttpScheme;
  client_configuration.maxConnections = kMaxConnections;
  client_configuration.requestTimeoutMs = kRequestTimeoutMs;
  client_configuration.enableTcpKeepAlive = kEnableTcpKeepAlive;
  client_configuration.verifySSL = kVerifySsl;
  client_configuration.caFile = kCaFile;

  return client_configuration;
}

}  // namespace skyrise
