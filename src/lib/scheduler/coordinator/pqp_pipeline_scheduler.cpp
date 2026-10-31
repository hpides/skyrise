#include "scheduler/coordinator/pqp_pipeline_scheduler.hpp"

#include <boost/container_hash/hash.hpp>

#include "configuration.hpp"
#include "utils/time.hpp"

namespace skyrise {

PqpPipelineScheduler::PqpPipelineScheduler(std::shared_ptr<AbstractPqpPipelineFragmentExecutor> executor,
                                           std::vector<std::shared_ptr<PqpPipeline>> pqp_pipelines)
    : executor_(std::move(executor)), pqp_pipelines_(std::move(pqp_pipelines)) {
  for (const auto& pipeline : pqp_pipelines_) {
    Assert(!pipeline->FragmentDefinitions().empty(), "A pipeline needs at least one fragment definition.");
    tasks_.emplace(pipeline->Identity(), std::make_shared<PqpPipelineTask>(PqpPipelineTask{
                                             .pqp_pipeline = pipeline,
                                             .fragments_to_finish_count = pipeline->FragmentDefinitions().size(),
                                             .pipeline_predecessors_to_finish_count = pipeline->Predecessors().size(),
                                             .fragment_execution_results = {},
                                         }));
  }
}

std::pair<std::shared_ptr<ObjectReference>, std::vector<std::shared_ptr<PqpPipelineTask>>>
PqpPipelineScheduler::Execute() {
  std::unique_lock lock(mutex_);

  SubmitTasksWithFinishedPredecessors();

  execution_done_.wait(lock, [this] { return (AllTasksFinished() || !error_message_.empty()); });

  // Ensure no executor callback can run after this scheduler is destroyed (the callbacks capture `this`). On the error
  // path other pipelines' collectors may still be polling, so request stop first (prompt exit), then join them all
  // while still holding the lock's owning frame alive. After JoinCollectors() returns, no further
  // OnFragmentExecutionFinishedCallback can fire.
  if (!error_message_.empty()) {
    executor_->RequestStop();
  }
  {
    // Release the lock while joining: in-flight callbacks acquire mutex_, so joining under the lock would deadlock.
    lock.unlock();
    executor_->JoinCollectors();
    lock.lock();
  }

  std::shared_ptr<ObjectReference> final_result;
  std::vector<std::shared_ptr<PqpPipelineTask>> tasks;
  tasks.reserve(tasks_.size());
  for (const auto& [id, task] : tasks_) {
    tasks.push_back(task);
    if (task->pqp_pipeline->Successors().empty()) {  // Final pipeline
      final_result = std::make_shared<ObjectReference>(task->pqp_pipeline->FragmentDefinitions()[0].target_object);
      for (const auto& result : task->fragment_execution_results) {
        if (result->output_object.has_value() && result->output_target_uri == final_result->S3Uri()) {
          final_result = std::make_shared<ObjectReference>(*result->output_object);
          break;
        }
      }
    }
  }

  return {final_result, tasks};
}

bool PqpPipelineScheduler::HasError() const { return !error_message_.empty(); }

std::string PqpPipelineScheduler::GetError() const { return error_message_; }

void PqpPipelineScheduler::SubmitTasksWithFinishedPredecessors() {
  for (const auto& [id, task] : tasks_) {
    if (HasError()) {
      return;
    }
    if (task->pipeline_predecessors_to_finish_count == 0 && task->state == PqpPipelineTaskState::kWaiting) {
      try {
        Submit(task);
      } catch (const std::exception& exception) {
        // Submitting successors runs on a collector thread. Propagate invalid producer metadata or an oversized
        // invocation as a query failure instead of letting an exception terminate that thread and the coordinator.
        error_message_ = "Could not submit pipeline " + id + ": " + exception.what();
        execution_done_.notify_all();
        return;
      }
    }
  }
}

void PqpPipelineScheduler::Submit(const std::shared_ptr<PqpPipelineTask>& task) {
  DebugAssert(task->state == PqpPipelineTaskState::kWaiting, "Invalid task state for submission.");
  std::unordered_map<std::string, ObjectReference> produced_objects;
  for (const auto& predecessor : task->pqp_pipeline->Predecessors()) {
    for (const auto& result : tasks_.at(predecessor.lock()->Identity())->fragment_execution_results) {
      if (result->output_object.has_value()) {
        const auto target_uri =
            result->output_target_uri.empty() ? result->output_object->S3Uri() : result->output_target_uri;
        produced_objects.emplace(target_uri, *result->output_object);
      }
    }
  }
  task->pqp_pipeline->SetInputObjectMetadata(produced_objects);
  task->state = PqpPipelineTaskState::kRunning;
  executor_->Execute(task->pqp_pipeline,
                     [pipeline_id = task->pqp_pipeline->Identity(),
                      this](const std::shared_ptr<PqpPipelineFragmentExecutionResult>& fragment_execution_result) {
                       OnFragmentExecutionFinishedCallback(pipeline_id, fragment_execution_result);
                     });
}

bool PqpPipelineScheduler::AllTasksFinished() const {
  return std::ranges::all_of(tasks_,
                             [](const auto& task) { return task.second->state == PqpPipelineTaskState::kFinished; });
}

void PqpPipelineScheduler::OnFragmentExecutionFinishedCallback(
    const std::string& pipeline_id,
    const std::shared_ptr<PqpPipelineFragmentExecutionResult>& fragment_execution_result) {
  AWS_LOGSTREAM_INFO(kCoordinatorTag.c_str(),
                     "PQPPipelineScheduler - response of success=" << fragment_execution_result->is_success);
  if (!fragment_execution_result->is_success) {
    const std::scoped_lock lock(mutex_);
    std::stringstream error;
    error << "Worker with id: " << fragment_execution_result->worker_id << " in pipeline "
          << fragment_execution_result->pipeline_id << " has thrown an error: " << fragment_execution_result->message
          << "\n";
    error_message_ = error.str();
    execution_done_.notify_all();
    // A failure is terminal for the whole query: Execute() wakes on !error_message_.empty(). Do NOT continue into the
    // per-pipeline fragment bookkeeping below — the failure result (including the synthesized "-missing" result, which
    // may stand for several un-responded workers) is not a real per-fragment completion and must not decrement
    // fragments_to_finish_count.
    return;
  }

  if (tasks_.empty()) {
    Assert(HasError(), "Invalid state: Scheduler ran out of tasks, but no error was set.");
    return;
  }

  const std::scoped_lock lock(mutex_);
  auto const& task = tasks_.at(pipeline_id);
  task->fragment_execution_results.emplace_back(fragment_execution_result);
  Assert(task->fragments_to_finish_count > 0, "Received more fragment results than the pipeline has fragments.");
  task->fragments_to_finish_count--;

  if (task->fragments_to_finish_count == 0) {
    task->state = PqpPipelineTaskState::kFinished;

    for (const auto& successor : task->pqp_pipeline->Successors()) {
      tasks_.at(successor->Identity())->pipeline_predecessors_to_finish_count--;
    }

    SubmitTasksWithFinishedPredecessors();
  }

  if (AllTasksFinished()) {
    execution_done_.notify_all();
  }
}

}  // namespace skyrise
