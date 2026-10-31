#include <deque>
#include <set>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/sqs/model/DeleteMessageBatchRequest.h>
#include <aws/sqs/model/DeleteQueueRequest.h>
#include <aws/sqs/model/ReceiveMessageRequest.h>
#include <gtest/gtest.h>

#include "scheduler/coordinator/lambda_executor.hpp"
#include "testing/aws_test.hpp"

namespace skyrise {
namespace {

class CollectorSqsClient : public Aws::SQS::SQSClient {
 public:
  CollectorSqsClient() : SQSClient(Aws::Auth::AWSCredentials("test", "test"), Config()) {}

  static Aws::Client::ClientConfiguration Config() {
    Aws::Client::ClientConfiguration config;
    config.region = "us-east-1";
    return config;
  }

  Aws::SQS::Model::ReceiveMessageOutcome ReceiveMessage(
      const Aws::SQS::Model::ReceiveMessageRequest& request) const override {
    EXPECT_EQ(request.GetQueueUrl(), "response-queue");
    EXPECT_EQ(request.GetMaxNumberOfMessages(), 10);
    ++receive_count;
    if (received_batches.empty()) {
      ADD_FAILURE() << "Collector requested an unexpected receive batch.";
      return Aws::SQS::SQSError(Aws::Client::AWSError<Aws::SQS::SQSErrors>(
          Aws::SQS::SQSErrors::SERVICE_UNAVAILABLE, "InjectedError", "No more test batches", false));
    }
    auto result = std::move(received_batches.front());
    received_batches.pop_front();
    return result;
  }

  Aws::SQS::Model::DeleteMessageBatchOutcome DeleteMessageBatch(
      const Aws::SQS::Model::DeleteMessageBatchRequest& request) const override {
    delete_requests.push_back(request);
    if (!delete_outcomes.empty()) {
      auto outcome = std::move(delete_outcomes.front());
      delete_outcomes.pop_front();
      return outcome;
    }
    return Aws::SQS::Model::DeleteMessageBatchResult();
  }

  Aws::SQS::Model::DeleteQueueOutcome DeleteQueue(const Aws::SQS::Model::DeleteQueueRequest& request) const override {
    EXPECT_EQ(request.GetQueueUrl(), "response-queue");
    ++queue_deletions;
    return Aws::NoResult();
  }

  mutable std::deque<Aws::SQS::Model::ReceiveMessageResult> received_batches;
  mutable std::deque<Aws::SQS::Model::DeleteMessageBatchOutcome> delete_outcomes;
  mutable std::vector<Aws::SQS::Model::DeleteMessageBatchRequest> delete_requests;
  mutable size_t receive_count = 0;
  mutable size_t queue_deletions = 0;
};

Aws::SQS::Model::Message WorkerResponse(const size_t index, const std::string& receipt_handle) {
  const auto response =
      Aws::Utils::Json::JsonValue()
          .WithString(kWorkerResponseIdAttribute, "pipeline-worker" + std::to_string(index))
          .WithString(kPipelineIdAttribute, "pipeline")
          .WithInteger(kResponseIsSuccessAttribute, 1)
          .WithString(kResponseMessageAttribute, "success")
          .WithInteger(kWorkerResponseRuntimeMsAttribute, 1)
          .WithInt64(kWorkerResponseMemorySizeMbAttribute, 128)
          .WithInteger(kWorkerResponseExportDataSizeBytesAttribute, 0)
          .WithInteger(kWorkerResponseImportDataSizeBytesAttribute, 0)
          .WithObject(kResponseMeteringAttribute, Aws::Utils::Json::JsonValue())
          .WithArray(kWorkerResponseOperatorStatisticsAttribute, Aws::Utils::Array<Aws::Utils::Json::JsonValue>(0));
  return Aws::SQS::Model::Message().WithReceiptHandle(receipt_handle).WithBody(response.View().WriteCompact());
}

}  // namespace

class SqsResponseCollectorTest : public ::testing::Test {
 protected:
  void Collect(const size_t invocation_count) {
    LambdaExecutor::CollectSqsMessages(
        sqs_client_, "response-queue", "pipeline", invocation_count,
        [this](const std::shared_ptr<PqpPipelineFragmentExecutionResult>& result) { results_.push_back(result); },
        stop_requested_, queue_deleted_);
  }

  const AwsApi aws_api_;
  const std::shared_ptr<CollectorSqsClient> sqs_client_ = std::make_shared<CollectorSqsClient>();
  std::vector<std::shared_ptr<PqpPipelineFragmentExecutionResult>> results_;
  std::atomic<bool> stop_requested_ = false;
  std::atomic<bool> queue_deleted_ = false;
};

TEST_F(SqsResponseCollectorTest, AcknowledgesFullAndPartialBatches) {
  Aws::SQS::Model::ReceiveMessageResult batch;
  for (size_t i = 0; i < 10; ++i) {
    batch.AddMessages(WorkerResponse(i, "receipt-" + std::to_string(i)));
  }
  sqs_client_->received_batches.push_back(batch);
  sqs_client_->received_batches.emplace_back(
      Aws::SQS::Model::ReceiveMessageResult().WithMessages({WorkerResponse(10, "receipt-10")}));

  Collect(11);

  ASSERT_EQ(results_.size(), 11);
  ASSERT_EQ(sqs_client_->delete_requests.size(), 2);
  EXPECT_EQ(sqs_client_->delete_requests[0].GetEntries().size(), 10);
  EXPECT_EQ(sqs_client_->delete_requests[1].GetEntries().size(), 1);
  size_t index = 0;
  for (const auto& request : sqs_client_->delete_requests) {
    EXPECT_EQ(request.GetQueueUrl(), "response-queue");
    std::set<std::string> entry_ids;
    for (const auto& entry : request.GetEntries()) {
      EXPECT_TRUE(entry_ids.insert(entry.GetId()).second);
      EXPECT_EQ(entry.GetReceiptHandle(), "receipt-" + std::to_string(index));
      EXPECT_EQ(results_[index]->worker_id, "pipeline-worker" + std::to_string(index));
      EXPECT_TRUE(results_[index]->is_success);
      ++index;
    }
  }
  EXPECT_TRUE(queue_deleted_);
  EXPECT_EQ(sqs_client_->queue_deletions, 1);
}

TEST_F(SqsResponseCollectorTest, FailedAcknowledgementsDoNotDeliverRedeliveredResultsTwice) {
  // Both a whole-request failure and an HTTP-successful partial failure can cause redelivery.
  sqs_client_->delete_outcomes.emplace_back(Aws::SQS::SQSError(Aws::Client::AWSError<Aws::SQS::SQSErrors>(
      Aws::SQS::SQSErrors::SERVICE_UNAVAILABLE, "InjectedError", "Injected failure", true)));
  sqs_client_->delete_outcomes.emplace_back(Aws::SQS::Model::DeleteMessageBatchResult().WithFailed(
      {Aws::SQS::Model::BatchResultErrorEntry().WithId("0").WithCode("InternalError").WithMessage("Retry later")}));
  sqs_client_->received_batches.emplace_back(
      Aws::SQS::Model::ReceiveMessageResult().WithMessages({WorkerResponse(0, "first-receipt")}));
  sqs_client_->received_batches.emplace_back(
      Aws::SQS::Model::ReceiveMessageResult().WithMessages({WorkerResponse(0, "second-receipt")}));
  sqs_client_->received_batches.emplace_back(Aws::SQS::Model::ReceiveMessageResult().WithMessages(
      {WorkerResponse(0, "third-receipt"), WorkerResponse(1, "last-receipt")}));

  Collect(2);

  ASSERT_EQ(results_.size(), 2);
  EXPECT_EQ(results_[0]->worker_id, "pipeline-worker0");
  EXPECT_EQ(results_[1]->worker_id, "pipeline-worker1");
  ASSERT_EQ(sqs_client_->delete_requests.size(), 3);
  EXPECT_EQ(sqs_client_->delete_requests[0].GetEntries()[0].GetReceiptHandle(), "first-receipt");
  EXPECT_EQ(sqs_client_->delete_requests[1].GetEntries()[0].GetReceiptHandle(), "second-receipt");
  ASSERT_EQ(sqs_client_->delete_requests[2].GetEntries().size(), 2);
  EXPECT_EQ(sqs_client_->delete_requests[2].GetEntries()[0].GetReceiptHandle(), "third-receipt");
  EXPECT_EQ(sqs_client_->delete_requests[2].GetEntries()[1].GetReceiptHandle(), "last-receipt");
  EXPECT_TRUE(queue_deleted_);
  EXPECT_EQ(sqs_client_->queue_deletions, 1);
}

TEST_F(SqsResponseCollectorTest, DoesNotSendAnEmptyDeleteBatch) {
  sqs_client_->received_batches.emplace_back();
  sqs_client_->received_batches.emplace_back(
      Aws::SQS::Model::ReceiveMessageResult().WithMessages({WorkerResponse(0, "receipt")}));

  Collect(1);

  EXPECT_EQ(sqs_client_->receive_count, 2);
  ASSERT_EQ(sqs_client_->delete_requests.size(), 1);
  EXPECT_EQ(sqs_client_->delete_requests[0].GetEntries().size(), 1);
  EXPECT_TRUE(queue_deleted_);
}

TEST_F(SqsResponseCollectorTest, StopStillDeletesTheQueue) {
  stop_requested_ = true;

  Collect(1);

  EXPECT_TRUE(results_.empty());
  EXPECT_EQ(sqs_client_->receive_count, 0);
  EXPECT_TRUE(sqs_client_->delete_requests.empty());
  EXPECT_TRUE(queue_deleted_);
  EXPECT_EQ(sqs_client_->queue_deletions, 1);
}

TEST_F(SqsResponseCollectorTest, DuplicateExecutionCannotReplaceTheAcceptedOutput) {
  const ObjectReference target("bucket", "planned.parquet");
  const ObjectReference accepted("bucket", "first.parquet", "", std::nullopt, "first-metadata", 100);
  const ObjectReference duplicate("bucket", "second.parquet", "", std::nullopt, "different-metadata", 200);
  Aws::SQS::Model::ReceiveMessageResult batch;
  for (const auto& object : {accepted, duplicate}) {
    auto message = WorkerResponse(0, object.identifier);
    auto response = Aws::Utils::Json::JsonValue(message.GetBody());
    response.WithString(kWorkerResponseOutputTargetUriAttribute, target.S3Uri())
        .WithObject(kWorkerResponseOutputObjectAttribute, object.ToJson());
    message.SetBody(response.View().WriteCompact());
    batch.AddMessages(message);
  }
  batch.AddMessages(WorkerResponse(1, "last-receipt"));
  sqs_client_->received_batches.push_back(batch);

  Collect(2);

  ASSERT_EQ(results_.size(), 2);
  EXPECT_EQ(results_.front()->output_target_uri, target.S3Uri());
  ASSERT_TRUE(results_.front()->output_object.has_value());
  EXPECT_EQ(*results_.front()->output_object, accepted);
  EXPECT_TRUE(queue_deleted_);
}

}  // namespace skyrise
