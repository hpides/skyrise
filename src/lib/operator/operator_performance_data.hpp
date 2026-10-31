/**
 * Taken and modified from our sister project Hyrise (https://github.com/hyrise/hyrise)
 */
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>

#include <aws/core/utils/json/JsonSerializer.h>

namespace skyrise {

/**
 * Per-operator execution statistics, captured on the worker while the operator runs and shipped back to the
 * coordinator (attached to the worker response) for post-mortem calibration of the runtime estimator.
 *
 * Operators are fully materialized, so the wall-clock time of a single operator is well-defined. Note that the
 * per-operator times of a fragment do NOT simply sum to its compute time: the worker schedules the operators as tasks
 * on a thread pool, and independent subtrees run concurrently. For a join fragment, the two import subtrees feeding
 * the join overlap, so the fragment's compute time is its critical path (roughly MAX of the two inputs, plus the
 * operators above the join), not the sum of all operator times.
 *
 * This mirrors Hyrise's OperatorPerformanceData but is intentionally coarse for now: one wall-clock measurement plus
 * input and output cardinalities and in-memory sizes. A per-step breakdown (e.g., build / probe / output for hash
 * joins) can be layered on later without changing the transport.
 *
 * The *_bytes fields are the estimated in-memory (uncompressed) size of the operator's input and output tables, as
 * opposed to the compressed on-storage size reported separately for the import operator. The runtime estimator uses
 * both cardinality and byte size as features.
 */
struct OperatorPerformanceData {
  std::chrono::nanoseconds walltime{0};
  size_t input_row_count_left = 0;
  size_t input_row_count_right = 0;
  size_t output_row_count = 0;
  size_t input_bytes_left = 0;
  size_t input_bytes_right = 0;
  size_t output_bytes = 0;

  Aws::Utils::Json::JsonValue ToJson() const;
};

}  // namespace skyrise
