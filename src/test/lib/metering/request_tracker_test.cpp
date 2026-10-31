#include <sstream>
#include <thread>

#include <gtest/gtest.h>

#include "constants.hpp"
#include "metering/request_tracker/request_monitor.hpp"
#include "testing/aws_test.hpp"

namespace skyrise {

class RequestTrackerTest : public ::testing::Test {
 protected:
  const AwsApi aws_api_;
  const std::shared_ptr<RequestTracker> tracker_ = std::make_shared<RequestTracker>();
};

TEST_F(RequestTrackerTest, RetriesCountAttemptsButFinishCountsLogicalRequests) {
  const RequestMonitor monitor(tracker_);
  auto* const context = monitor.OnRequestStarted("S3", "GetObject", nullptr);
  const Aws::Client::HttpResponseOutcome outcome;
  const Aws::Monitoring::CoreMetricsCollection metrics;
  EXPECT_EQ(context, nullptr);
  EXPECT_TRUE(tracker_->GetRequests().empty());

  for (size_t attempt = 0; attempt < 2; ++attempt) {
    monitor.OnRequestFailed("S3", "GetObject", nullptr, outcome, metrics, context);
    monitor.OnRequestRetry("S3", "GetObject", nullptr, context);
  }
  monitor.OnRequestSucceeded("S3", "GetObject", nullptr, outcome, metrics, context);
  monitor.OnFinish("S3", "GetObject", nullptr, context);
  monitor.OnRequestFailed("S3", "PutObject", nullptr, outcome, metrics, nullptr);
  monitor.OnFinish("S3", "PutObject", nullptr, nullptr);
  monitor.OnRequestSucceeded("OtherService", "GetObject", nullptr, outcome, metrics, nullptr);
  monitor.OnFinish("OtherService", "GetObject", nullptr, nullptr);

  const auto requests = tracker_->GetRequests();
  ASSERT_EQ(requests.size(), 3);
  const auto& get = requests.at("S3:GetObject");
  EXPECT_EQ(get.failed, 2);
  EXPECT_EQ(get.retried, 2);
  EXPECT_EQ(get.succeeded, 1);
  EXPECT_EQ(get.finished, 1);
  const auto& put = requests.at("S3:PutObject");
  EXPECT_EQ(put.failed, 1);
  EXPECT_EQ(put.retried, 0);
  EXPECT_EQ(put.succeeded, 0);
  EXPECT_EQ(put.finished, 1);
  EXPECT_EQ(requests.at("OtherService:GetObject").succeeded, 1);
}

TEST_F(RequestTrackerTest, InstalledFactorySupportsMultipleMonitorsAndOwnsTheTracker) {
  Aws::SDKOptions options;
  auto tracker = std::make_shared<RequestTracker>();
  const std::weak_ptr<RequestTracker> weak_tracker = tracker;
  tracker->Install(&options);
  ASSERT_EQ(options.monitoringOptions.customizedMonitoringFactory_create_fn.size(), 1);
  auto factory = options.monitoringOptions.customizedMonitoringFactory_create_fn.front()();
  auto first = factory->CreateMonitoringInstance();
  auto second = factory->CreateMonitoringInstance();
  tracker.reset();
  options.monitoringOptions.customizedMonitoringFactory_create_fn.clear();
  factory.reset();

  first->OnFinish("S3", "GetObject", nullptr, nullptr);
  second->OnFinish("S3", "GetObject", nullptr, nullptr);
  ASSERT_FALSE(weak_tracker.expired());
  EXPECT_EQ(weak_tracker.lock()->GetRequests().at("S3:GetObject").finished, 2);
  first.reset();
  EXPECT_FALSE(weak_tracker.expired());
  second.reset();
  EXPECT_TRUE(weak_tracker.expired());
}

TEST_F(RequestTrackerTest, ConcurrentUpdatesDoNotLoseRequests) {
  constexpr size_t kThreads = 8;
  constexpr size_t kRequestsPerThread = 1000;
  std::vector<std::thread> workers;
  workers.reserve(kThreads);
  for (size_t i = 0; i < kThreads; ++i) {
    workers.emplace_back([this] {
      for (size_t request = 0; request < kRequestsPerThread; ++request) {
        tracker_->RegisterRequestFailed("S3", "GetObject");
        tracker_->RegisterRequestRetried("S3", "GetObject");
        tracker_->RegisterRequestSucceeded("S3", "GetObject");
        tracker_->RegisterRequestFinished("S3", "GetObject");
      }
    });
  }
  for (auto& worker : workers) {
    worker.join();
  }
  const auto statistics = tracker_->GetRequests().at("S3:GetObject");
  EXPECT_EQ(statistics.failed, kThreads * kRequestsPerThread);
  EXPECT_EQ(statistics.retried, kThreads * kRequestsPerThread);
  EXPECT_EQ(statistics.succeeded, kThreads * kRequestsPerThread);
  EXPECT_EQ(statistics.finished, kThreads * kRequestsPerThread);
}

TEST_F(RequestTrackerTest, SummariesPreserveCounterMeaningAndResetRemovesOldRequests) {
  tracker_->RegisterRequestFailed("S3", "GetObject");
  tracker_->RegisterRequestFailed("S3", "GetObject");
  tracker_->RegisterRequestRetried("S3", "GetObject");
  tracker_->RegisterRequestFinished("S3", "GetObject");
  tracker_->RegisterRequestFinished("S3", "GetObject");
  tracker_->RegisterRequestFinished("S3", "GetObject");
  tracker_->RegisterRequestSucceeded("S3", "GetObject");
  tracker_->RegisterRequestSucceeded("S3", "GetObject");
  const auto snapshot = tracker_->GetRequests();

  std::ostringstream stream;
  tracker_->WriteSummaryToStream(&stream);
  EXPECT_EQ(stream.str(), "Request\t#finished\t#succeeded\t#retried\t#failed\nS3:GetObject\t3\t2\t1\t2\n");
  auto json = Aws::Utils::Json::JsonValue().WithString("result", "preserved");
  tracker_->WriteSummaryToJson(&json);
  const auto statistics = json.View().GetObject(kResponseMeteringAttribute).GetObject("S3:GetObject");
  EXPECT_EQ(statistics.GetInt64(kResponseMeteringFinishedAttribute), 3);
  EXPECT_EQ(statistics.GetInt64(kResponseMeteringSucceededAttribute), 2);
  EXPECT_EQ(statistics.GetInt64(kResponseMeteringRetriedAttribute), 1);
  EXPECT_EQ(statistics.GetInt64(kResponseMeteringFailedAttribute), 2);
  EXPECT_EQ(json.View().GetString("result"), "preserved");

  tracker_->Reset();
  EXPECT_TRUE(tracker_->GetRequests().empty());
  EXPECT_EQ(snapshot.at("S3:GetObject").finished, 3);
  tracker_->RegisterRequestSucceeded("S3", "PutObject");
  tracker_->WriteSummaryToJson(&json);
  EXPECT_FALSE(json.View().GetObject(kResponseMeteringAttribute).KeyExists("S3:GetObject"));
  EXPECT_EQ(json.View()
                .GetObject(kResponseMeteringAttribute)
                .GetObject("S3:PutObject")
                .GetInt64(kResponseMeteringSucceededAttribute),
            1);
}

}  // namespace skyrise
