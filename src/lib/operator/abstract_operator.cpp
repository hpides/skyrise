#include "abstract_operator.hpp"

#include <chrono>

#include <magic_enum/magic_enum.hpp>

#include "utils/assert.hpp"

namespace skyrise {

AbstractOperator::AbstractOperator(OperatorType type, std::shared_ptr<const AbstractOperator> left,
                                   std::shared_ptr<const AbstractOperator> right)
    : type_(type), left_input_(std::move(left)), right_input_(std::move(right)) {}

OperatorType AbstractOperator::Type() const { return type_; }

const OperatorPerformanceData& AbstractOperator::GetPerformanceData() const { return performance_data_; }

void AbstractOperator::Execute(const std::shared_ptr<OperatorExecutionContext>& operator_execution_context) {
  DebugAssert(!left_input_ || left_input_->GetOutput(), "Left input has not yet been executed.");
  DebugAssert(!right_input_ || right_input_->GetOutput(), "Right input has not yet been executed.");

  // Time OnExecute() only: it is the operator's compute. OnCleanup() releases temporaries and is not part of the
  // measured runtime. Operators are fully materialized, so the wall-clock of a single operator is well-defined.
  const auto execution_start = std::chrono::steady_clock::now();
  output_ = OnExecute(operator_execution_context);
  const auto execution_end = std::chrono::steady_clock::now();

  performance_data_.walltime = std::chrono::duration_cast<std::chrono::nanoseconds>(execution_end - execution_start);

  // Output cardinality and in-memory (uncompressed) size. MemoryUsageBytes() walks every segment of the table, so it
  // is computed once per table, after stopping the wall-clock: the input-side figures below are read back from the
  // producing operators, which recorded them as their own output when they executed.
  performance_data_.output_row_count = output_ ? output_->RowCount() : 0;
  performance_data_.output_bytes = output_ ? output_->MemoryUsageBytes() : 0;

  if (left_input_) {
    const auto& left_performance_data = left_input_->GetPerformanceData();
    performance_data_.input_row_count_left = left_performance_data.output_row_count;
    performance_data_.input_bytes_left = left_performance_data.output_bytes;
  }
  if (right_input_) {
    const auto& right_performance_data = right_input_->GetPerformanceData();
    performance_data_.input_row_count_right = right_performance_data.output_row_count;
    performance_data_.input_bytes_right = right_performance_data.output_bytes;
  }

  OnCleanup();
}

std::vector<std::shared_ptr<const AbstractOperator>> AbstractOperator::GetAllSubOperators() const {
  std::vector<std::shared_ptr<const AbstractOperator>> operators;
  CollectSubOperatorsRecursive(operators);
  return operators;
}

std::shared_ptr<const Table> AbstractOperator::GetOutput() const { return output_; }

void AbstractOperator::ClearOutput() { output_ = nullptr; }

std::string AbstractOperator::Description(DescriptionMode /*description_mode*/) const { return Name(); }

std::shared_ptr<const Table> AbstractOperator::LeftInputTable() const { return left_input_->GetOutput(); }

std::shared_ptr<const Table> AbstractOperator::RightInputTable() const { return right_input_->GetOutput(); }

std::shared_ptr<AbstractOperator> AbstractOperator::MutableLeftInput() const {
  return std::const_pointer_cast<AbstractOperator>(left_input_);
}

std::shared_ptr<AbstractOperator> AbstractOperator::MutableRightInput() const {
  return std::const_pointer_cast<AbstractOperator>(right_input_);
}

std::shared_ptr<const AbstractOperator> AbstractOperator::LeftInput() const { return left_input_; }
std::shared_ptr<const AbstractOperator> AbstractOperator::RightInput() const { return right_input_; }

void AbstractOperator::OnCleanup() {}

void AbstractOperator::CollectSubOperatorsRecursive(
    std::vector<std::shared_ptr<const AbstractOperator>>& operators) const {
  if (left_input_) {
    left_input_->CollectSubOperatorsRecursive(operators);
  }

  if (right_input_) {
    right_input_->CollectSubOperatorsRecursive(operators);
  }

  // Add self after inputs (Post-Order)
  operators.push_back(shared_from_this());
}

}  // namespace skyrise
