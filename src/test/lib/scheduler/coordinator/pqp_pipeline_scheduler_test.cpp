#include "scheduler/coordinator/pqp_pipeline_scheduler.hpp"

#include <random>

#include "gtest/gtest.h"
#include "scheduler/coordinator/lambda_executor.hpp"
#include "scheduler/coordinator/mock_executor.hpp"
#include "utils/time.hpp"

namespace skyrise {

class PqpPipelineSchedulerTest : public ::testing::Test {
 protected:
  void SetUp() override { executor_ = std::make_shared<MockExecutor>(); }

  static std::shared_ptr<PqpPipeline> GetPipeline(const std::string& pipeline_id) {
    const std::vector<std::string> object_keys = {"a", "b", "c"};
    const ObjectReference object_reference("bucket", "id");
    const std::vector<ColumnId> column_ids = {ColumnId{2}, ColumnId{3}};

    auto const import_proxy =
        std::make_shared<ImportOperatorProxy>(std::vector<ObjectReference>{object_reference}, column_ids);
    import_proxy->SetIdentity(pipeline_id);

    const auto pqp = std::make_shared<ExportOperatorProxy>(object_reference, FileFormat::kOrc, false);
    pqp->SetLeftInput(import_proxy);
    pqp->SetIdentity(pipeline_id);

    std::unordered_map<std::string, std::vector<ObjectReference>> inputs;
    inputs[pipeline_id + "A"].push_back(object_reference);
    auto const default_fragment = PipelineFragmentDefinition(inputs, object_reference, FileFormat::kOrc);

    auto pipeline = std::make_shared<PqpPipeline>(pipeline_id, pqp);
    pipeline->AddFragmentDefinition(default_fragment);
    return pipeline;
  }

  void ExecuteAndTest(const std::vector<std::shared_ptr<PqpPipeline>>& pipelines,
                      const std::vector<std::string>& expected_execution_order) {
    const auto scheduler = std::make_shared<PqpPipelineScheduler>(executor_, pipelines);
    const auto [final_result, tasks] = scheduler->Execute();
    const auto& execution_order = executor_->GetExecutionOrder();

    EXPECT_EQ(execution_order, expected_execution_order);

    // N#12: mock sets import_data_size_bytes=1 per fragment; verify the sum
    // equals the total number of fragments across all pipelines.
    size_t expected_total_fragments = 0;
    for (const auto& pipeline : pipelines) {
      expected_total_fragments += pipeline->FragmentDefinitions().size();
    }

    size_t actual_total_import_bytes = 0;
    for (const auto& task : tasks) {
      for (const auto& result : task->fragment_execution_results) {
        actual_total_import_bytes += result->import_data_size_bytes;
      }
    }
    EXPECT_EQ(actual_total_import_bytes, expected_total_fragments);
  }

  void ExecuteAndTest(const std::vector<std::shared_ptr<PqpPipeline>>& pipelines,
                      const std::set<std::vector<std::string>>& expected_execution_orders) {
    const auto scheduler = std::make_shared<PqpPipelineScheduler>(executor_, pipelines);
    const auto [final_result, tasks] = scheduler->Execute();
    const auto& execution_order = executor_->GetExecutionOrder();

    EXPECT_NE(expected_execution_orders.find(execution_order), expected_execution_orders.end());

    // N#12: same fragment-count assertion for multi-order tests
    size_t expected_total_fragments = 0;
    for (const auto& pipeline : pipelines) {
      expected_total_fragments += pipeline->FragmentDefinitions().size();
    }

    size_t actual_total_import_bytes = 0;
    for (const auto& task : tasks) {
      for (const auto& result : task->fragment_execution_results) {
        actual_total_import_bytes += result->import_data_size_bytes;
      }
    }
    EXPECT_EQ(actual_total_import_bytes, expected_total_fragments);
  }

  std::shared_ptr<MockExecutor> executor_;
};

TEST_F(PqpPipelineSchedulerTest, BasicLinearTest) {
  const auto pipeline_a = GetPipeline("A");
  const auto pipeline_b = GetPipeline("B");
  const auto pipeline_c = GetPipeline("C");
  const auto pipeline_d = GetPipeline("D");

  pipeline_a->SetAsPredecessorOf(pipeline_b);
  pipeline_b->SetAsPredecessorOf(pipeline_c);
  pipeline_c->SetAsPredecessorOf(pipeline_d);

  ExecuteAndTest({pipeline_b, pipeline_d, pipeline_c, pipeline_a}, {"A", "B", "C", "D"});
}

TEST_F(PqpPipelineSchedulerTest, DiamondTest) {
  const auto pipeline_a = GetPipeline("A");
  const auto pipeline_b = GetPipeline("B");
  const auto pipeline_c = GetPipeline("C");
  const auto pipeline_d = GetPipeline("D");

  pipeline_a->SetAsPredecessorOf(pipeline_b);
  pipeline_a->SetAsPredecessorOf(pipeline_c);
  pipeline_b->SetAsPredecessorOf(pipeline_d);
  pipeline_c->SetAsPredecessorOf(pipeline_d);

  ExecuteAndTest({pipeline_b, pipeline_d, pipeline_c, pipeline_a}, {{"A", "B", "C", "D"}, {"A", "C", "B", "D"}});
}

TEST_F(PqpPipelineSchedulerTest, IndependentDelayTest) {
  const auto pipeline_a = GetPipeline("A");
  const auto pipeline_b = GetPipeline("B");
  const auto pipeline_c = GetPipeline("C");
  const auto pipeline_d = GetPipeline("D");

  executor_->pipeline_sleep_ms["A"] = 500;
  executor_->pipeline_sleep_ms["D"] = 2000;

  pipeline_a->SetAsPredecessorOf(pipeline_b);

  // Note: This does not HAVE to be true, since with a lot of bad luck,
  // a could be finished before C etc.
  ExecuteAndTest({pipeline_b, pipeline_d, pipeline_c, pipeline_a}, {"C", "A", "B", "D"});
}

TEST_F(PqpPipelineSchedulerTest, NoErrorOnSuccessfulRun) {
  const auto pipeline_a = GetPipeline("A");
  const auto scheduler = std::make_shared<PqpPipelineScheduler>(executor_, std::vector{pipeline_a});
  scheduler->Execute();

  EXPECT_FALSE(scheduler->HasError());
  EXPECT_TRUE(scheduler->GetError().empty());
}

TEST_F(PqpPipelineSchedulerTest, ErrorIsReportedAfterFailedRun) {
  const auto pipeline_a = GetPipeline("A");
  executor_->fail_pipelines.insert("A");

  const auto scheduler = std::make_shared<PqpPipelineScheduler>(executor_, std::vector{pipeline_a});
  scheduler->Execute();

  EXPECT_TRUE(scheduler->HasError());
  EXPECT_FALSE(scheduler->GetError().empty());
}

TEST_F(PqpPipelineSchedulerTest, ReturnsTheAcceptedExecutionOutput) {
  const auto pipeline = GetPipeline("final");
  const ObjectReference output("bucket", "immutable-result.csv");
  executor_->output_objects.emplace("final", output);
  PqpPipelineScheduler scheduler(executor_, {pipeline});

  const auto [result, tasks] = scheduler.Execute();

  ASSERT_FALSE(scheduler.HasError());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(*result, output);
  EXPECT_NE(result->identifier, pipeline->FragmentDefinitions().front().target_object.identifier);
}

}  // namespace skyrise
