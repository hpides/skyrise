#include "mock_executor.hpp"

#include <mutex>
#include <thread>
#include <vector>

namespace skyrise {

void MockExecutor::Execute(
    const std::shared_ptr<PqpPipeline>& pqp_pipeline,
    const std::function<void(std::shared_ptr<PqpPipelineFragmentExecutionResult>)>& on_finished_callback) {
  std::thread t([pqp_pipeline, on_finished_callback, this] {
    if (pipeline_sleep_ms[pqp_pipeline->Identity()]) {
      std::this_thread::sleep_for(std::chrono::milliseconds(pipeline_sleep_ms[pqp_pipeline->Identity()]));
    }
    const bool should_fail = fail_pipelines.contains(pqp_pipeline->Identity());
    {
      const std::scoped_lock<std::mutex> lock(mutex_);
      pipeline_execution_order_.push_back(pqp_pipeline->Identity());
    }
    Aws::Utils::Json::JsonValue response;
    if (should_fail) {
      response.WithString("message", "Simulated failure.").WithInteger("is_success", 0);
      const std::string worker_id = pqp_pipeline->Identity() + "_0";
      const auto fragment_result =
          std::make_shared<PqpPipelineFragmentExecutionResult>(PqpPipelineFragmentExecutionResult{
              .pipeline_id = pqp_pipeline->Identity(),
              .worker_id = worker_id,
              .is_success = false,
              .message = "Simulated failure.",
              .runtime_ms = 0,
              .function_instance_size_mb = 0,
              .export_data_size_bytes = 0,
              .import_data_size_bytes = 0,
              .metering = response,
              .operator_statistics = {},
              .output_target_uri = "",
          });
      on_finished_callback(fragment_result);
    } else {
      response.WithString("message", "Successful: All Operators executed successfully.").WithInteger("is_success", 1);
      for (size_t i = 0; i < pqp_pipeline->FragmentDefinitions().size(); ++i) {
        const std::string worker_id = pqp_pipeline->Identity() + "_" + std::to_string(i);
        const auto fragment_result =
            std::make_shared<PqpPipelineFragmentExecutionResult>(PqpPipelineFragmentExecutionResult{
                .pipeline_id = pqp_pipeline->Identity(),
                .worker_id = worker_id,
                .is_success = true,
                .message = "",
                .runtime_ms = 1,
                .function_instance_size_mb = 1,
                .export_data_size_bytes = 1,
                .import_data_size_bytes = 1,
                .metering = response,
                .operator_statistics = {},
                .output_object = output_objects.contains(pqp_pipeline->Identity())
                                     ? std::make_optional(output_objects.at(pqp_pipeline->Identity()))
                                     : std::nullopt,
                .output_target_uri = pqp_pipeline->FragmentDefinitions()[i].target_object.S3Uri(),
            });
        on_finished_callback(fragment_result);
      }
    }
  });
  t.detach();
}
}  // namespace skyrise
