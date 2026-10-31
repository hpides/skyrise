#include "function/function_utils.hpp"

#include <aws/core/auth/AWSCredentials.h>
#include <aws/iam/model/GetRoleRequest.h>
#include <aws/lambda/model/CreateFunctionRequest.h>
#include <aws/lambda/model/GetFunctionConfigurationRequest.h>
#include <aws/lambda/model/PublishVersionRequest.h>
#include <aws/lambda/model/PutFunctionEventInvokeConfigRequest.h>
#include <aws/sqs/model/CreateQueueRequest.h>
#include <aws/sqs/model/GetQueueAttributesRequest.h>
#include <gtest/gtest.h>

#include "micro_benchmark/lambda/lambda_benchmark_runner.hpp"
#include "testing/aws_test.hpp"

namespace skyrise {
namespace {

Aws::Client::ClientConfiguration MockClientConfig() {
  Aws::Client::ClientConfiguration config;
  config.region = "us-east-1";
  return config;
}

class DeploymentIamClient : public Aws::IAM::IAMClient {
 public:
  DeploymentIamClient() : IAMClient(Aws::Auth::AWSCredentials("test", "test"), MockClientConfig()) {}

  Aws::IAM::Model::GetRoleOutcome GetRole(const Aws::IAM::Model::GetRoleRequest& /*request*/) const override {
    return Aws::IAM::Model::GetRoleResult().WithRole(
        Aws::IAM::Model::Role().WithArn("arn:aws:iam::123456789012:role/test"));
  }
};

class DeploymentLambdaClient : public Aws::Lambda::LambdaClient {
 public:
  DeploymentLambdaClient() : LambdaClient(Aws::Auth::AWSCredentials("test", "test"), MockClientConfig()) {}

  Aws::Lambda::Model::CreateFunctionOutcome CreateFunction(
      const Aws::Lambda::Model::CreateFunctionRequest& request) const override {
    return Aws::Lambda::Model::CreateFunctionResult().WithFunctionName(request.GetFunctionName());
  }

  Aws::Lambda::Model::GetFunctionConfigurationOutcome GetFunctionConfiguration(
      const Aws::Lambda::Model::GetFunctionConfigurationRequest& /*request*/) const override {
    return Aws::Lambda::Model::GetFunctionConfigurationResult().WithState(Aws::Lambda::Model::State::Active);
  }

  Aws::Lambda::Model::PublishVersionOutcome PublishVersion(
      const Aws::Lambda::Model::PublishVersionRequest& /*request*/) const override {
    return Aws::Lambda::Model::PublishVersionResult().WithVersion("7");
  }

  Aws::Lambda::Model::PutFunctionEventInvokeConfigOutcome PutFunctionEventInvokeConfig(
      const Aws::Lambda::Model::PutFunctionEventInvokeConfigRequest& request) const override {
    event_configs.push_back(request);
    if (fail_event_config) {
      return Aws::Lambda::LambdaError(Aws::Client::AWSError<Aws::Lambda::LambdaErrors>(
          Aws::Lambda::LambdaErrors::ACCESS_DENIED, "AccessDenied", "Injected configuration error", false));
    }
    return Aws::Lambda::Model::PutFunctionEventInvokeConfigResult();
  }

  mutable std::vector<Aws::Lambda::Model::PutFunctionEventInvokeConfigRequest> event_configs;
  bool fail_event_config = false;
};

class DeploymentSqsClient : public Aws::SQS::SQSClient {
 public:
  DeploymentSqsClient() : SQSClient(Aws::Auth::AWSCredentials("test", "test"), MockClientConfig()) {}

  Aws::SQS::Model::CreateQueueOutcome CreateQueue(
      const Aws::SQS::Model::CreateQueueRequest& /*request*/) const override {
    return Aws::SQS::Model::CreateQueueResult().WithQueueUrl("failure-queue");
  }

  Aws::SQS::Model::GetQueueAttributesOutcome GetQueueAttributes(
      const Aws::SQS::Model::GetQueueAttributesRequest& /*request*/) const override {
    return Aws::SQS::Model::GetQueueAttributesResult().WithAttributes(
        {{Aws::SQS::Model::QueueAttributeName::QueueArn, "arn:aws:sqs:us-east-1:123456789012:failures"}});
  }
};

class EventQueueRunner : public LambdaBenchmarkRunner {
 public:
  using LambdaBenchmarkRunner::LambdaBenchmarkRunner;

  void ConfigureEventQueue() {
    typed_config_ = std::make_shared<LambdaBenchmarkConfig>("test", "", Warmup::kNo, DistinctFunctionPerRepetition::kNo,
                                                            EventQueue::kYes);
    SetupEventQueue();
  }
};

}  // namespace

class FunctionUtilsTest : public ::testing::Test {
 protected:
  void Upload(const bool with_failure_queue) {
    const std::vector<FunctionDeployable> deployables{
        {
            "worker",
            Aws::Lambda::Model::FunctionCode().WithS3Bucket("test").WithS3Key("worker.zip").Jsonize(),
            128,
            false,
        },
    };
    UploadFunctions(iam_client_, lambda_client_, deployables, false, with_failure_queue ? sqs_client_ : nullptr);
  }

  const AwsApi aws_api_;
  const std::shared_ptr<DeploymentIamClient> iam_client_ = std::make_shared<DeploymentIamClient>();
  const std::shared_ptr<DeploymentLambdaClient> lambda_client_ = std::make_shared<DeploymentLambdaClient>();
  const std::shared_ptr<DeploymentSqsClient> sqs_client_ = std::make_shared<DeploymentSqsClient>();
};

TEST_F(FunctionUtilsTest, DisablesRetriesOnLatestAndThePublishedVersion) {
  Upload(false);
  ASSERT_EQ(lambda_client_->event_configs.size(), 2);
  EXPECT_EQ(lambda_client_->event_configs[0].GetQualifier(), "$LATEST");
  EXPECT_EQ(lambda_client_->event_configs[1].GetQualifier(), "7");
  for (const auto& config : lambda_client_->event_configs) {
    EXPECT_TRUE(config.MaximumRetryAttemptsHasBeenSet());
    EXPECT_EQ(config.GetMaximumRetryAttempts(), 0);
  }
}

TEST_F(FunctionUtilsTest, ConfiguresTheFailureDestinationOnBothVersions) {
  Upload(true);
  ASSERT_EQ(lambda_client_->event_configs.size(), 2);
  for (const auto& config : lambda_client_->event_configs) {
    EXPECT_EQ(config.GetDestinationConfig().GetOnFailure().GetDestination(),
              "arn:aws:sqs:us-east-1:123456789012:failures");
    EXPECT_TRUE(config.MaximumRetryAttemptsHasBeenSet());
    EXPECT_EQ(config.GetMaximumRetryAttempts(), 0);
  }
}

TEST_F(FunctionUtilsTest, AddingBenchmarkDestinationsKeepsRetriesDisabled) {
  EventQueueRunner runner(iam_client_, lambda_client_, sqs_client_, nullptr, "us-east-1");
  runner.ConfigureEventQueue();
  ASSERT_EQ(lambda_client_->event_configs.size(), 1);
  const auto& config = lambda_client_->event_configs.front();
  EXPECT_EQ(config.GetQualifier(), "1");
  EXPECT_TRUE(config.MaximumRetryAttemptsHasBeenSet());
  EXPECT_EQ(config.GetMaximumRetryAttempts(), 0);
  EXPECT_EQ(config.GetDestinationConfig().GetOnSuccess().GetDestination(),
            "arn:aws:sqs:us-east-1:123456789012:failures");
  EXPECT_EQ(config.GetDestinationConfig().GetOnFailure().GetDestination(),
            "arn:aws:sqs:us-east-1:123456789012:failures");
}

TEST_F(FunctionUtilsTest, ReportsFailedBenchmarkEventConfiguration) {
  lambda_client_->fail_event_config = true;
  EventQueueRunner runner(iam_client_, lambda_client_, sqs_client_, nullptr, "us-east-1");
  EXPECT_THROW(runner.ConfigureEventQueue(), std::logic_error);
}

}  // namespace skyrise
