#pragma once

#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "client/base_client.hpp"
#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "constants.hpp"

namespace skyrise {

class SqsFailureRelay;

struct PqpPipelineFragmentExecutionResult {
  const std::string pipeline_id;
  const std::string worker_id;
  const bool is_success;
  const std::string message;
  const size_t runtime_ms;
  const size_t function_instance_size_mb;
  const size_t export_data_size_bytes;
  const size_t import_data_size_bytes;
  const Aws::Utils::Json::JsonValue metering;
  // Per-operator execution statistics for this worker's fragment, one JSON record per operator in GetAllSubOperators()
  // order (see OperatorPerformanceData). Empty for failed or lost workers.
  const Aws::Utils::Array<Aws::Utils::Json::JsonValue> operator_statistics;
  const std::optional<ObjectReference> output_object = std::nullopt;
  // Planned output URI, used to replace successor inputs with the accepted execution's immutable output object.
  const std::string output_target_uri;
};

class AbstractPqpPipelineFragmentExecutor {
 public:
  virtual ~AbstractPqpPipelineFragmentExecutor() = default;

  virtual void Execute(
      const std::shared_ptr<PqpPipeline>& pqp_pipeline,
      const std::function<void(std::shared_ptr<PqpPipelineFragmentExecutionResult>)>& on_finished_callback) = 0;

  // Lifecycle hooks so a scheduler can guarantee no asynchronous callback outlives it. RequestStop() asks any
  // background workers to stop invoking callbacks; JoinCollectors() blocks until they have finished. Default no-ops for
  // synchronous executors (e.g. the test MockExecutor) that never spawn background callbacks.
  virtual void RequestStop() {}
  virtual void JoinCollectors() {}
};

// NOLINTNEXTLINE(cppcoreguidelines-special-member-functions,hicpp-special-member-functions)
class LambdaExecutor : public AbstractPqpPipelineFragmentExecutor {
 public:
  explicit LambdaExecutor(const std::shared_ptr<const BaseClient>& client,
                          const std::string& worker_function_name = kWorkerFunctionName);
  ~LambdaExecutor() override;

  void Execute(
      const std::shared_ptr<PqpPipeline>& pqp_pipeline,
      const std::function<void(std::shared_ptr<PqpPipelineFragmentExecutionResult>)>& on_finished_callback) override;

  // Blocks until every collector thread has finished invoking its on_finished_callback, then joins them. MUST be called
  // (by the scheduler) before the object that owns the callbacks — the PqpPipelineScheduler — is destroyed; otherwise a
  // still-running detached-style collector would call back into freed scheduler state (use-after-free). RequestStop()
  // first makes the collectors exit their SQS receive loop promptly instead of polling until their timeout, which
  // matters on the error path where the query aborts while other pipelines' collectors are still waiting.
  void RequestStop() override;
  void JoinCollectors() override;

 private:
  friend class SqsResponseCollectorTest;

  std::string SetupSqsResponseQueue() const;

  static void CollectSqsMessages(
      const std::shared_ptr<const Aws::SQS::SQSClient>& sqs_client, const std::string& sqs_response_queue_url,
      const std::string pipeline_id, const size_t invocation_count,
      const std::function<void(std::shared_ptr<PqpPipelineFragmentExecutionResult>)> on_finished_callback,
      const std::atomic<bool>& stop_requested, std::atomic<bool>& queue_deleted);

  const std::shared_ptr<const BaseClient> client_;
  const std::string worker_function_name_;
  std::vector<std::string> sqs_response_queue_urls_;
  // One flag per response queue, set by the collector once it has deleted its own queue. The destructor consults these
  // so it only deletes queues whose collector never ran, avoiding a double DeleteQueue (which the AWS SDK logs as a
  // noisy QueueDoesNotExist HTTP 400). unique_ptr keeps each atomic's address stable as the vector grows, so the
  // reference handed to a collector thread stays valid for the thread's lifetime.
  std::vector<std::unique_ptr<std::atomic<bool>>> queue_deleted_flags_;
  std::vector<std::thread> collector_threads_;
  std::unique_ptr<SqsFailureRelay> failure_relay_;
  std::atomic<bool> stop_requested_ = false;
};

}  // namespace skyrise
