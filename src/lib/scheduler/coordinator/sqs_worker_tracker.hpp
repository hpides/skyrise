#pragma once

#include <string>
#include <unordered_set>

namespace skyrise {

// Tracks which workers have already been observed on an SQS response queue so that each worker's result is delivered
// to the scheduler exactly once. Amazon SQS provides at-least-once delivery, and a worker may also be invoked more
// than once (duplicate/double Lambda invocation) or send a failure followed by a retry success; all of these must
// collapse to a single delivered result per worker.
//
// The key invariant (relied on by PqpPipelineScheduler::OnFragmentExecutionFinishedCallback, which decrements a
// per-pipeline worker counter and must be called once per worker): the FIRST response seen for a worker id — whether
// success or failure — is delivered; every subsequent response for that id is a duplicate and dropped.
//
// This type is deliberately AWS-free so the count-once contract can be unit-tested headlessly.
class SqsWorkerTracker {
 public:
  enum class Disposition : uint8_t {
    kDeliver,        // First response for this worker id: deliver it to the scheduler and count it.
    kDuplicateDrop,  // A response for this worker id was already delivered: drop it.
  };

  // Records a response from worker_id and decides whether it should be delivered. Idempotent per id: only the first
  // call for a given id returns kDeliver, regardless of success/failure.
  Disposition Observe(const std::string& worker_id) {
    const auto [_, inserted] = seen_worker_ids_.insert(worker_id);
    return inserted ? Disposition::kDeliver : Disposition::kDuplicateDrop;
  }

  bool HasSeen(const std::string& worker_id) const { return seen_worker_ids_.contains(worker_id); }

  // Number of distinct workers delivered so far.
  size_t DistinctCount() const { return seen_worker_ids_.size(); }

 private:
  std::unordered_set<std::string> seen_worker_ids_;
};

}  // namespace skyrise
