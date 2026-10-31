#include "scheduler/coordinator/sqs_failure_relay.hpp"

#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <thread>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/utils/base64/Base64.h>
#include <aws/sqs/model/DeleteMessageRequest.h>
#include <aws/sqs/model/ReceiveMessageRequest.h>
#include <aws/sqs/model/SendMessageRequest.h>
#include <gtest/gtest.h>

#include "constants.hpp"
#include "testing/aws_test.hpp"
#include "utils/compression.hpp"

namespace skyrise {
namespace {

Aws::SQS::SQSError SqsError(const Aws::SQS::SQSErrors type) {
  return {Aws::Client::AWSError<Aws::SQS::SQSErrors>(type, "InjectedError", "Injected error", true)};
}

class RelaySqsClient : public Aws::SQS::SQSClient {
 public:
  RelaySqsClient() : SQSClient(Aws::Auth::AWSCredentials("test", "test"), Config()) {}

  static Aws::Client::ClientConfiguration Config() {
    Aws::Client::ClientConfiguration config;
    config.region = "us-east-1";
    return config;
  }

  Aws::SQS::Model::ReceiveMessageOutcome ReceiveMessage(
      const Aws::SQS::Model::ReceiveMessageRequest& request) const override {
    auto outcome = Aws::SQS::Model::ReceiveMessageOutcome(Aws::SQS::Model::ReceiveMessageResult());
    {
      const std::scoped_lock lock(mutex_);
      ++receive_count_;
      continue_request_ = request.GetContinueRequestHandler();
      if (!receive_outcomes.empty()) {
        outcome = std::move(receive_outcomes.front());
        receive_outcomes.pop_front();
      }
    }
    progress_.notify_all();
    // Model an empty long poll so a regression to server-side waiting delays Join(), even after a stop request.
    std::this_thread::sleep_for(std::chrono::seconds(request.GetWaitTimeSeconds()));
    return outcome;
  }

  Aws::SQS::Model::SendMessageOutcome SendMessage(const Aws::SQS::Model::SendMessageRequest& request) const override {
    const std::scoped_lock lock(mutex_);
    sent_requests.push_back(request);
    progress_.notify_all();
    if (throw_on_send) {
      throw std::runtime_error("Injected forwarding exception");
    }
    if (!send_outcomes.empty()) {
      auto outcome = std::move(send_outcomes.front());
      send_outcomes.pop_front();
      return outcome;
    }
    return Aws::SQS::Model::SendMessageResult();
  }

  Aws::SQS::Model::DeleteMessageOutcome DeleteMessage(
      const Aws::SQS::Model::DeleteMessageRequest& request) const override {
    const std::scoped_lock lock(mutex_);
    deleted_handles.push_back(request.GetReceiptHandle());
    progress_.notify_all();
    return Aws::NoResult();
  }

  bool WaitForReceive() const {
    std::unique_lock lock(mutex_);
    return progress_.wait_for(lock, std::chrono::seconds(5), [this] { return receive_count_ > 0; });
  }

  bool WaitForSend() const {
    std::unique_lock lock(mutex_);
    return progress_.wait_for(lock, std::chrono::seconds(5), [this] { return !sent_requests.empty(); });
  }

  bool WaitForDelete() const {
    std::unique_lock lock(mutex_);
    return progress_.wait_for(lock, std::chrono::seconds(5), [this] { return !deleted_handles.empty(); });
  }

  Aws::Http::ContinueRequestHandler ContinueRequestHandler() const {
    const std::scoped_lock lock(mutex_);
    return continue_request_;
  }

  // Configure before starting the relay; inspect its effects after joining it.
  mutable std::deque<Aws::SQS::Model::ReceiveMessageOutcome> receive_outcomes;
  mutable std::deque<Aws::SQS::Model::SendMessageOutcome> send_outcomes;
  mutable std::vector<Aws::SQS::Model::SendMessageRequest> sent_requests;
  mutable std::vector<std::string> deleted_handles;
  bool throw_on_send = false;

 private:
  mutable std::mutex mutex_;
  mutable std::condition_variable progress_;
  mutable size_t receive_count_ = 0;
  mutable Aws::Http::ContinueRequestHandler continue_request_;
};

Aws::SQS::Model::ReceiveMessageResult FailureRecord(const bool compressed = false, const bool null_response = false) {
  auto request = Aws::Utils::Json::JsonValue()
                     .WithString(kWorkerRequestIdAttribute, "pipeline-worker0")
                     .WithString(kPipelineIdAttribute, "pipeline")
                     .WithString(kRequestResponseQueueUrlAttribute, "response-queue");
  if (compressed) {
    const auto payload = request.View().WriteCompact();
    request = Aws::Utils::Json::JsonValue()
                  .WithString(kRequestCompressedAttribute, Aws::Utils::Base64::Base64().Encode(Compress(payload)))
                  .WithInt64(kRequestDecompressedSizeAttribute, payload.size());
  }
  // Lambda's documented crash record can contain errorMessage without errorType.
  const auto response = null_response ? Aws::Utils::Json::JsonValue("null")
                                      : Aws::Utils::Json::JsonValue().WithString("errorMessage", "Worker crashed");
  const auto record =
      Aws::Utils::Json::JsonValue()
          .WithObject("requestContext", Aws::Utils::Json::JsonValue().WithString("condition", "RetriesExhausted"))
          .WithObject("requestPayload", request)
          .WithObject("responsePayload", response);
  return Aws::SQS::Model::ReceiveMessageResult().WithMessages(
      {Aws::SQS::Model::Message().WithBody(record.View().WriteCompact()).WithReceiptHandle("failure-record")});
}

}  // namespace

class SqsFailureRelayTest : public ::testing::Test {
 protected:
  const AwsApi aws_api_;
  const std::shared_ptr<RelaySqsClient> sqs_client_ = std::make_shared<RelaySqsClient>();
};

TEST_F(SqsFailureRelayTest, StopsWithoutWaitingForAnEmptyLongPoll) {
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForReceive());
  const auto start = std::chrono::steady_clock::now();
  relay.Join();
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));
}

TEST_F(SqsFailureRelayTest, StopCancelsOnlyTheRelayReceiveRequest) {
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForReceive());
  const auto handler = sqs_client_->ContinueRequestHandler();
  ASSERT_TRUE(handler);
  EXPECT_TRUE(handler(nullptr));
  relay.Join();
  EXPECT_FALSE(handler(nullptr));
}

TEST_F(SqsFailureRelayTest, ForwardsCompressedWorkerFailureWithCollectorResponseFields) {
  sqs_client_->receive_outcomes.emplace_back(FailureRecord(true));
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForDelete());
  relay.Join();

  ASSERT_EQ(sqs_client_->sent_requests.size(), 1);
  EXPECT_EQ(sqs_client_->sent_requests.front().GetQueueUrl(), "response-queue");
  const auto response = Aws::Utils::Json::JsonValue(sqs_client_->sent_requests.front().GetMessageBody());
  const auto view = response.View();
  EXPECT_EQ(view.GetInteger(kResponseIsSuccessAttribute), 0);
  EXPECT_EQ(view.GetString(kWorkerResponseIdAttribute), "pipeline-worker0");
  EXPECT_EQ(view.GetString(kPipelineIdAttribute), "pipeline");
  EXPECT_EQ(view.GetString(kResponseMessageAttribute), "Worker failed without responding: Worker crashed");
  EXPECT_TRUE(view.GetObject(kResponseMeteringAttribute).IsObject());
  EXPECT_EQ(view.GetArray(kWorkerResponseOperatorStatisticsAttribute).GetLength(), 0);
  EXPECT_EQ(sqs_client_->deleted_handles, std::vector<std::string>{"failure-record"});
}

TEST_F(SqsFailureRelayTest, RetainsRecordWhenForwardingFails) {
  sqs_client_->receive_outcomes.emplace_back(FailureRecord());
  sqs_client_->send_outcomes.emplace_back(SqsError(Aws::SQS::SQSErrors::SERVICE_UNAVAILABLE));
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForSend());
  relay.Join();
  EXPECT_TRUE(sqs_client_->deleted_handles.empty());
}

TEST_F(SqsFailureRelayTest, RedeliveredRecordIsDeletedAfterSuccessfulForwarding) {
  sqs_client_->receive_outcomes.emplace_back(FailureRecord());
  sqs_client_->receive_outcomes.emplace_back(FailureRecord());
  sqs_client_->send_outcomes.emplace_back(SqsError(Aws::SQS::SQSErrors::SERVICE_UNAVAILABLE));
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForDelete());
  relay.Join();
  EXPECT_EQ(sqs_client_->sent_requests.size(), 2);
  EXPECT_EQ(sqs_client_->deleted_handles.size(), 1);
}

TEST_F(SqsFailureRelayTest, RetainsRecordWhenForwardingThrows) {
  sqs_client_->receive_outcomes.emplace_back(FailureRecord());
  sqs_client_->throw_on_send = true;
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForSend());
  relay.Join();
  EXPECT_TRUE(sqs_client_->deleted_handles.empty());
}

TEST_F(SqsFailureRelayTest, DiscardsRecordForADeletedResponseQueue) {
  sqs_client_->receive_outcomes.emplace_back(FailureRecord());
  sqs_client_->send_outcomes.emplace_back(SqsError(Aws::SQS::SQSErrors::QUEUE_DOES_NOT_EXIST));
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForDelete());
  relay.Join();
  EXPECT_EQ(sqs_client_->deleted_handles.size(), 1);
}

TEST_F(SqsFailureRelayTest, RecoversAfterAReceiveError) {
  sqs_client_->receive_outcomes.emplace_back(SqsError(Aws::SQS::SQSErrors::SERVICE_UNAVAILABLE));
  sqs_client_->receive_outcomes.emplace_back(FailureRecord());
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForDelete());
  relay.Join();
  EXPECT_EQ(sqs_client_->sent_requests.size(), 1);
}

TEST_F(SqsFailureRelayTest, NullResponseUsesTheFailureCondition) {
  sqs_client_->receive_outcomes.emplace_back(FailureRecord(false, true));
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForDelete());
  relay.Join();
  ASSERT_EQ(sqs_client_->sent_requests.size(), 1);
  const auto response = Aws::Utils::Json::JsonValue(sqs_client_->sent_requests.front().GetMessageBody());
  EXPECT_EQ(response.View().GetString(kResponseMessageAttribute), "Worker failed without responding: RetriesExhausted");
}

TEST_F(SqsFailureRelayTest, DropsMalformedRecordsAndContinuesRelaying) {
  sqs_client_->receive_outcomes.emplace_back(Aws::SQS::Model::ReceiveMessageResult().WithMessages({
      Aws::SQS::Model::Message().WithBody("not JSON").WithReceiptHandle("bad-record"),
      FailureRecord().GetMessages().front(),
  }));
  SqsFailureRelay relay(sqs_client_, "failure-queue");
  ASSERT_TRUE(sqs_client_->WaitForSend());
  relay.Join();
  ASSERT_EQ(sqs_client_->sent_requests.size(), 1);
  EXPECT_EQ(sqs_client_->deleted_handles, (std::vector<std::string>{"bad-record", "failure-record"}));
}

}  // namespace skyrise
