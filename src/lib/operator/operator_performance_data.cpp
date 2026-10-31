#include "operator/operator_performance_data.hpp"

namespace skyrise {

Aws::Utils::Json::JsonValue OperatorPerformanceData::ToJson() const {
  Aws::Utils::Json::JsonValue json;
  json.WithInt64("walltime_ns", static_cast<int64_t>(walltime.count()))
      .WithInt64("input_row_count_left", static_cast<int64_t>(input_row_count_left))
      .WithInt64("input_row_count_right", static_cast<int64_t>(input_row_count_right))
      .WithInt64("output_row_count", static_cast<int64_t>(output_row_count))
      .WithInt64("input_bytes_left", static_cast<int64_t>(input_bytes_left))
      .WithInt64("input_bytes_right", static_cast<int64_t>(input_bytes_right))
      .WithInt64("output_bytes", static_cast<int64_t>(output_bytes));
  return json;
}

}  // namespace skyrise
