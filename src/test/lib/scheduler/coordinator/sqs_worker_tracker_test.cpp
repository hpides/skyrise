#include "scheduler/coordinator/sqs_worker_tracker.hpp"

#include <gtest/gtest.h>

namespace skyrise {

using Disposition = SqsWorkerTracker::Disposition;

// First response for a worker is delivered; the tracker starts empty.
TEST(SqsWorkerTrackerTest, FirstResponseIsDelivered) {
  SqsWorkerTracker tracker;
  EXPECT_EQ(tracker.DistinctCount(), 0u);
  EXPECT_FALSE(tracker.HasSeen("worker-0"));

  EXPECT_EQ(tracker.Observe("worker-0"), Disposition::kDeliver);
  EXPECT_TRUE(tracker.HasSeen("worker-0"));
  EXPECT_EQ(tracker.DistinctCount(), 1u);
}

// Repeated responses from the same worker (SQS at-least-once / duplicate Lambda invocation) are dropped.
TEST(SqsWorkerTrackerTest, DuplicateResponsesAreDropped) {
  SqsWorkerTracker tracker;
  EXPECT_EQ(tracker.Observe("worker-0"), Disposition::kDeliver);
  EXPECT_EQ(tracker.Observe("worker-0"), Disposition::kDuplicateDrop);
  EXPECT_EQ(tracker.Observe("worker-0"), Disposition::kDuplicateDrop);
  EXPECT_EQ(tracker.DistinctCount(), 1u);
}

// Regression fence: a failure counts as the worker's single response, so a subsequent success from the same
// worker is a duplicate and must NOT be counted again. (The old code only recorded successes, double-counting this.)
TEST(SqsWorkerTrackerTest, FailureThenSuccessCountsOnce) {
  SqsWorkerTracker tracker;
  // The caller passes the same worker id regardless of the response's success flag.
  EXPECT_EQ(tracker.Observe("worker-3"), Disposition::kDeliver);        // first response happened to be a failure
  EXPECT_EQ(tracker.Observe("worker-3"), Disposition::kDuplicateDrop);  // later success from the same worker
  EXPECT_EQ(tracker.DistinctCount(), 1u);
}

// Distinct workers each deliver exactly once; total equals the number of unique ids.
TEST(SqsWorkerTrackerTest, DistinctWorkersEachDeliverOnce) {
  SqsWorkerTracker tracker;
  for (int repetition = 0; repetition < 3; ++repetition) {
    EXPECT_EQ(tracker.Observe("worker-0"), repetition == 0 ? Disposition::kDeliver : Disposition::kDuplicateDrop);
    EXPECT_EQ(tracker.Observe("worker-1"), repetition == 0 ? Disposition::kDeliver : Disposition::kDuplicateDrop);
    EXPECT_EQ(tracker.Observe("worker-2"), repetition == 0 ? Disposition::kDeliver : Disposition::kDuplicateDrop);
  }
  EXPECT_EQ(tracker.DistinctCount(), 3u);
}

}  // namespace skyrise
