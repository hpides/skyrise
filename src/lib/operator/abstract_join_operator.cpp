#include "abstract_join_operator.hpp"

#include <utility>

#include "all_type_variant.hpp"
#include "storage/table/table_column_definition.hpp"
#include "storage/table/value_segment.hpp"
#include "utils/assert.hpp"

namespace skyrise {

AbstractJoinOperator::AbstractJoinOperator(OperatorType operator_type,
                                           std::shared_ptr<const AbstractOperator> left_input,
                                           std::shared_ptr<const AbstractOperator> right_input,
                                           std::shared_ptr<const JoinOperatorPredicate> predicate,
                                           const JoinMode join_mode)
    : AbstractOperator(operator_type, std::move(left_input), std::move(right_input)),
      predicate_(std::move(predicate)),
      join_mode_(join_mode) {
  Assert(join_mode_ == JoinMode::kInner || join_mode_ == JoinMode::kLeftOuter || join_mode_ == JoinMode::kRightOuter ||
             join_mode_ == JoinMode::kFullOuter || join_mode_ == JoinMode::kSemi ||
             join_mode_ == JoinMode::kAntiNullAsFalse || join_mode_ == JoinMode::kAntiNullAsTrue,
         "JoinOperator only supports Inner, LeftOuter, RightOuter, FullOuter, Semi, and Anti Joins.");
  Assert(predicate_, "JoinOperator requires a primary predicate.");
  Assert(predicate_->predicate_condition == PredicateCondition::kEquals, "JoinOperator only supports Equi-Joins.");
}

void AbstractJoinOperator::AppendNullFilledSegmentsForRowsOfTable(Segments& segments,
                                                                  const std::shared_ptr<const Table>& table,
                                                                  size_t row_count) {
  for (ColumnCount i = 0; i < table->GetColumnCount(); ++i) {
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    ResolveDataType(table->ColumnDataType(i), [&](auto data_type) {
      using ColumnDataType = decltype(data_type);
      segments.push_back(std::make_shared<ValueSegment<ColumnDataType>>(std::vector<ColumnDataType>(row_count),
                                                                        std::vector<bool>(row_count, true)));
    });
  }
}

TableColumnDefinitions AbstractJoinOperator::BuildRightSchema() const {
  auto right_schema = RightInputTable()->ColumnDefinitions();
  if (join_mode_ == JoinMode::kLeftOuter || join_mode_ == JoinMode::kFullOuter) {
    for (auto& column : right_schema) {
      column.nullable = true;
    }
  }
  return right_schema;
}

TableColumnDefinitions AbstractJoinOperator::BuildLeftSchema() const {
  auto left_schema = LeftInputTable()->ColumnDefinitions();
  if (join_mode_ == JoinMode::kRightOuter || join_mode_ == JoinMode::kFullOuter) {
    for (auto& column : left_schema) {
      column.nullable = true;
    }
  }
  return left_schema;
}

}  // namespace skyrise
