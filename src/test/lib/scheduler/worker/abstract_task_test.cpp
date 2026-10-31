#include "scheduler/worker/abstract_task.hpp"

#include <stdexcept>
#include <string>

#include <gtest/gtest.h>

#include "scheduler/worker/fragment_scheduler.hpp"
#include "scheduler/worker/generic_task.hpp"
#include "utils/assert.hpp"

namespace skyrise {

// ---------------------------------------------------------------------------
// AbstractTask exception capture / rethrow
// ---------------------------------------------------------------------------

// 1. AssertionFailedException is captured and rethrowable
TEST(AbstractTaskTest, CaptureAssertionFailedException) {
  auto const task = std::make_shared<GenericTask>([] { Fail("test assertion failure"); });

  auto const scheduler = std::make_shared<FragmentScheduler>();
  scheduler->Schedule(task);
  scheduler->WaitForAllTasks();

  ASSERT_TRUE(task->HasException());
  EXPECT_THROW(task->RethrowException(), detail::AssertionFailedException);
}

// 2. Regression fence: generic std::runtime_error is captured and rethrowable
TEST(AbstractTaskTest, CaptureGenericException) {
  auto const task = std::make_shared<GenericTask>([] { throw std::runtime_error("boom"); });

  auto const scheduler = std::make_shared<FragmentScheduler>();
  scheduler->Schedule(task);
  scheduler->WaitForAllTasks();

  ASSERT_TRUE(task->HasException());

  bool caught = false;
  try {
    task->RethrowException();
  } catch (const std::runtime_error& e) {
    caught = true;
    EXPECT_EQ(std::string(e.what()), "boom");
  }
  EXPECT_TRUE(caught);
}

// 3. Happy path: no exception when OnExecute returns normally
TEST(AbstractTaskTest, NoExceptionWhenSucceeds) {
  auto const task = std::make_shared<GenericTask>([] { /* no-op */ });

  auto const scheduler = std::make_shared<FragmentScheduler>();
  scheduler->Schedule(task);
  scheduler->WaitForAllTasks();

  EXPECT_FALSE(task->HasException());
  EXPECT_TRUE(task->IsDone());
  // Join() should return immediately since the task is already done
  EXPECT_NO_THROW(task->Join());
}

// Plan 8 additions.

TEST(AbstractTaskTest, IdAndSetIdRoundTrip) {
  auto const task = std::make_shared<GenericTask>([] {});
  task->SetId(42u);
  EXPECT_EQ(task->Id(), 42u);
}

TEST(AbstractTaskTest, DescriptionDefaultsToIdString) {
  auto const task = std::make_shared<GenericTask>([] {});
  task->SetId(7u);
  EXPECT_EQ(task->Description(), "{Task with id: 7}");
}

TEST(AbstractTaskTest, StateProgressesToDone) {
  auto const task = std::make_shared<GenericTask>([] {});
  auto const scheduler = std::make_shared<FragmentScheduler>();
  scheduler->Schedule(task);
  scheduler->WaitForAllTasks();
  EXPECT_TRUE(task->IsDone());
}

TEST(AbstractTaskTest, SetAsPredecessorOfIsIdempotent) {
  auto const t1 = std::make_shared<GenericTask>([] {});
  auto const t2 = std::make_shared<GenericTask>([] {});
  // Setting t1 as predecessor of t2 twice must result in only one entry.
  t1->SetAsPredecessorOf(t2);
  t1->SetAsPredecessorOf(t2);
  EXPECT_EQ(t1->Successors().size(), 1u);
}

TEST(AbstractTaskTest, DoneCallbackInvokedAfterExecute) {
  bool called = false;
  auto const task = std::make_shared<GenericTask>([] {});
  task->SetDoneCallback([&called] { called = true; });

  auto const scheduler = std::make_shared<FragmentScheduler>();
  scheduler->Schedule(task);
  scheduler->WaitForAllTasks();

  EXPECT_TRUE(called);
}

}  // namespace skyrise
