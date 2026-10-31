#include "scheduler/worker/fragment_scheduler.hpp"

#include <memory>
#include <thread>
#include <vector>

#include "gtest/gtest.h"
#include "operator/table_wrapper.hpp"
#include "scheduler/worker/generic_task.hpp"
#include "scheduler/worker/operator_task.hpp"

namespace skyrise {

class MockOperator : public AbstractOperator {
 public:
  using AbstractOperator::AbstractOperator;

  const std::string& Name() const override {
    static const std::string kName = "MockOperator";
    return kName;
  }

  bool WasExecuted() const { return was_executed_; }

 protected:
  std::shared_ptr<const Table> OnExecute(const std::shared_ptr<OperatorExecutionContext>& /*context*/) override {
    EXPECT_FALSE(was_executed_);
    was_executed_ = true;
    return std::make_shared<const Table>(TableColumnDefinitions());
  }

 private:
  bool was_executed_ = false;
};

class ThrowingOperator : public MockOperator {
 public:
  using MockOperator::MockOperator;

 protected:
  std::shared_ptr<const Table> OnExecute(const std::shared_ptr<OperatorExecutionContext>& /*context*/) override {
    throw std::runtime_error("Missing upstream object");
  }
};

class FragmentSchedulerTest : public ::testing::Test {
 protected:
  static void StressLinearDependencies(std::atomic_uint32_t* counter,
                                       const std::shared_ptr<FragmentScheduler>& scheduler) {
    auto const task_1 = std::make_shared<GenericTask>([counter] {
      uint32_t current_value = 0;
      const bool successful = counter->compare_exchange_strong(current_value, 1);
      ASSERT_TRUE(successful);
    });
    auto const task_2 = std::make_shared<GenericTask>([counter] {
      uint32_t current_value = 1;
      const bool successful = counter->compare_exchange_strong(current_value, 2);
      ASSERT_TRUE(successful);
    });
    auto const task_3 = std::make_shared<GenericTask>([counter] {
      uint32_t current_value = 2;
      const bool successful = counter->compare_exchange_strong(current_value, 3);
      ASSERT_TRUE(successful);
    });

    task_1->SetAsPredecessorOf(task_2);
    task_2->SetAsPredecessorOf(task_3);

    scheduler->Schedule(task_3);
    scheduler->Schedule(task_1);
    scheduler->Schedule(task_2);
  }

  static void StressMultipleDependencies(std::atomic_uint32_t* counter,
                                         const std::shared_ptr<FragmentScheduler>& scheduler) {
    auto const task_1 = std::make_shared<GenericTask>([counter] { (*counter) += 1; });
    auto const task_2 = std::make_shared<GenericTask>([counter] { (*counter) += 2; });
    auto const task_3 = std::make_shared<GenericTask>([counter] {
      uint32_t current_value = 3;
      const bool successful = counter->compare_exchange_strong(current_value, 4);
      ASSERT_TRUE(successful);
    });

    task_1->SetAsPredecessorOf(task_3);
    task_2->SetAsPredecessorOf(task_3);

    scheduler->Schedule(task_3);
    scheduler->Schedule(task_1);
    scheduler->Schedule(task_2);
  }

  static void StressDiamondDependencies(std::atomic_uint32_t* counter,
                                        const std::shared_ptr<FragmentScheduler>& scheduler) {
    auto const task_1 = std::make_shared<GenericTask>([counter] {
      uint32_t current_value = 0;
      const bool successful = counter->compare_exchange_strong(current_value, 1);
      ASSERT_TRUE(successful);
    });
    auto const task_2 = std::make_shared<GenericTask>([counter] { (*counter) += 2; });
    auto const task_3 = std::make_shared<GenericTask>([counter] { (*counter) += 3; });
    auto const task_4 = std::make_shared<GenericTask>([counter] {
      uint32_t current_value = 6;
      const bool successful = counter->compare_exchange_strong(current_value, 7);
      ASSERT_TRUE(successful);
    });

    task_1->SetAsPredecessorOf(task_2);
    task_1->SetAsPredecessorOf(task_3);
    task_2->SetAsPredecessorOf(task_4);
    task_3->SetAsPredecessorOf(task_4);

    scheduler->Schedule(task_4);
    scheduler->Schedule(task_3);
    scheduler->Schedule(task_1);
    scheduler->Schedule(task_2);
  }

  static void IncrementCounterInSubtasks(std::atomic_uint32_t* counter,
                                         const std::shared_ptr<FragmentScheduler>& scheduler) {
    std::vector<std::shared_ptr<AbstractTask>> tasks;
    tasks.reserve(10);

    for (size_t i = 0; i < 10; ++i) {
      auto const task = std::make_shared<GenericTask>([&, counter] {
        std::vector<std::shared_ptr<AbstractTask>> jobs;
        for (size_t j = 0; j < 3; ++j) {
          auto const job = std::make_shared<GenericTask>([&] { (*counter)++; });

          scheduler->Schedule(job);
          jobs.emplace_back(job);
        }

        scheduler->WaitForTasks(jobs);
      });
      scheduler->Schedule(task);
      tasks.emplace_back(task);
    }
  }
};

/**
 * Schedule some tasks with subtasks, make sure all of them finish
 */
TEST_F(FragmentSchedulerTest, BasicTest) {
  auto const scheduler = std::make_shared<FragmentScheduler>();

  std::atomic_uint32_t counter = 0;

  IncrementCounterInSubtasks(&counter, scheduler);
  scheduler->WaitForAllTasks();

  ASSERT_EQ(counter, 30u);
}

TEST_F(FragmentSchedulerTest, LinearDependenciesWithScheduler) {
  auto const scheduler = std::make_shared<FragmentScheduler>();

  std::atomic_uint32_t counter = 0;

  StressLinearDependencies(&counter, scheduler);

  scheduler->WaitForAllTasks();

  ASSERT_EQ(counter, 3);
}

TEST_F(FragmentSchedulerTest, MultipleDependenciesWithScheduler) {
  auto const scheduler = std::make_shared<FragmentScheduler>();

  std::atomic_uint32_t counter = 0;

  StressMultipleDependencies(&counter, scheduler);

  scheduler->WaitForAllTasks();

  ASSERT_EQ(counter, 4);
}

TEST_F(FragmentSchedulerTest, DiamondDependenciesWithScheduler) {
  auto const scheduler = std::make_shared<FragmentScheduler>();

  std::atomic_uint32_t counter = 0;

  StressDiamondDependencies(&counter, scheduler);

  scheduler->WaitForAllTasks();

  ASSERT_EQ(counter, 7);
}

TEST_F(FragmentSchedulerTest, MultipleOperators) {
  auto const op1 = std::make_shared<MockOperator>(OperatorType::kImport);
  auto const op2 = std::make_shared<MockOperator>(OperatorType::kFilter, op1);
  auto const op3 = std::make_shared<MockOperator>(OperatorType::kFilter, op1);
  auto const root_operator = std::make_shared<MockOperator>(OperatorType::kExport, op2, op3);

  auto const tasks = OperatorTask::GenerateTasksFromOperator(root_operator, nullptr);

  const std::vector<std::shared_ptr<AbstractTask>>& all_operator_tasks = tasks.first;
  EXPECT_EQ(all_operator_tasks.size(), 4);

  auto const scheduler = std::make_shared<FragmentScheduler>();
  scheduler->ScheduleAndWaitForTasks(all_operator_tasks);

  EXPECT_TRUE(op1->WasExecuted());
  EXPECT_TRUE(op2->WasExecuted());
  EXPECT_TRUE(op3->WasExecuted());
  EXPECT_TRUE(root_operator->WasExecuted());
}

TEST_F(FragmentSchedulerTest, SingleWorkerGuaranteeProgress) {
  auto scheduler = std::make_shared<FragmentScheduler>(1);

  auto task_done = false;
  auto const task = std::make_shared<GenericTask>([&] {
    auto const subtask = std::make_shared<GenericTask>([&] { task_done = true; });

    scheduler->Schedule(subtask);
    scheduler->WaitForTasks(std::vector<std::shared_ptr<AbstractTask>>{subtask});
  });

  scheduler->Schedule(task);
  scheduler->WaitForAllTasks();
  EXPECT_TRUE(task_done);
}

TEST_F(FragmentSchedulerTest, WaitForTasks) {
  bool task_1_is_finished = false;
  auto const task_1 = std::make_shared<GenericTask>([&task_1_is_finished] { task_1_is_finished = true; });

  bool is_running = true;
  bool task_2_is_finished = false;
  auto const task_2 = std::make_shared<GenericTask>([&is_running, &task_2_is_finished] {
    // NOLINTNEXTLINE(bugprone-infinite-loop)
    while (is_running) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    };

    task_2_is_finished = true;
  });

  auto const scheduler = std::make_shared<FragmentScheduler>();
  scheduler->Schedule(task_2);
  scheduler->ScheduleAndWaitForTasks({task_1});

  EXPECT_TRUE(task_1_is_finished);
  EXPECT_FALSE(task_2_is_finished);
  is_running = false;
}

// A task that throws has its exception captured and rethrown by the non-executor-thread branch of WaitForTasks.
TEST_F(FragmentSchedulerTest, WaitForTasksPropagatesExceptionFromDirectlyWaitedTask) {
  auto const scheduler = std::make_shared<FragmentScheduler>();
  auto const throwing_task = std::make_shared<GenericTask>([] { throw std::runtime_error("direct-boom"); });

  EXPECT_THROW(scheduler->ScheduleAndWaitForTasks({throwing_task}), std::runtime_error);
}

// Regression fence: when an outer task waits (from an executor thread) on an inner task that throws, the
// exception must NOT be swallowed. Before the fix, WaitForTasks's executor-thread branch spun until IsDone() and
// returned without checking HasException(), so the inner failure was lost and the outer task reported success — on the
// worker this made a failed sub-task Assert surface as a successful invocation.
TEST_F(FragmentSchedulerTest, WaitForTasksPropagatesExceptionFromExecutorThreadBranch) {
  auto scheduler = std::make_shared<FragmentScheduler>(1);

  bool outer_observed_inner_exception = false;
  auto const outer_task = std::make_shared<GenericTask>([&] {
    auto const inner_task = std::make_shared<GenericTask>([] { throw std::runtime_error("inner-boom"); });
    scheduler->Schedule(inner_task);
    // Runs on an executor thread → exercises the executor-thread branch of WaitForTasks.
    try {
      scheduler->WaitForTasks({inner_task});
    } catch (const std::runtime_error&) {
      outer_observed_inner_exception = true;
      throw;  // re-raise so the outer task itself is marked failed
    }
  });

  // The outer task's captured exception propagates through the top-level (non-executor) WaitForTasks.
  EXPECT_THROW(scheduler->ScheduleAndWaitForTasks({outer_task}), std::runtime_error);
  EXPECT_TRUE(outer_observed_inner_exception);
}

TEST_F(FragmentSchedulerTest, FailedDependencySkipsDescendantsAndFinishesIndependentTasks) {
  const auto scheduler = std::make_shared<FragmentScheduler>(2);
  bool successor_executed = false;
  bool root_executed = false;
  bool independent_executed = false;
  const auto failing_task = std::make_shared<GenericTask>([] { throw std::runtime_error("Missing upstream object"); });
  const auto successor = std::make_shared<GenericTask>([&] { successor_executed = true; });
  const auto root = std::make_shared<GenericTask>([&] { root_executed = true; });
  const auto independent = std::make_shared<GenericTask>([&] { independent_executed = true; });
  failing_task->SetAsPredecessorOf(successor);
  successor->SetAsPredecessorOf(root);
  independent->SetAsPredecessorOf(root);

  EXPECT_THROW(scheduler->ScheduleAndWaitForTasks({root}), std::runtime_error);
  EXPECT_FALSE(successor_executed);
  EXPECT_FALSE(root_executed);
  EXPECT_TRUE(independent_executed);
  EXPECT_TRUE(root->IsDone());
}

TEST_F(FragmentSchedulerTest, FailedImportDoesNotExecuteDependentOperators) {
  const auto scheduler = std::make_shared<FragmentScheduler>(2);
  const auto failing_import = std::make_shared<ThrowingOperator>(OperatorType::kImport);
  const auto dependent = std::make_shared<MockOperator>(OperatorType::kFilter, failing_import);
  const auto root = std::make_shared<MockOperator>(OperatorType::kExport, dependent);
  const auto tasks = OperatorTask::GenerateTasksFromOperator(root, nullptr);

  EXPECT_THROW(scheduler->ScheduleAndWaitForTasks({tasks.second}), std::runtime_error);
  EXPECT_FALSE(dependent->WasExecuted());
  EXPECT_FALSE(root->WasExecuted());
}

}  // namespace skyrise
