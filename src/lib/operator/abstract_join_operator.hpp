#pragma once

#include "abstract_operator.hpp"
#include "join_operator_predicate.hpp"
#include "types.hpp"

namespace skyrise {

/**
 * Common base for predicated equi-join operators in Skyrise.
 *
 * The base owns ONLY:
 *   - the join predicate (single equi-join predicate; no secondary predicates)
 *   - the join mode
 *   - schema helpers (BuildLeftSchema / BuildRightSchema, with nullability promoted
 *     for the appropriate side under outer joins)
 *   - AppendNullFilledSegmentsForRowsOfTable, used for outer-join NULL padding
 *
 * Concrete join operators (HashJoinOperator, SortedMergeJoinOperator) own their
 * own OnExecute(), their own match-finding, and their own intermediate state
 * (position lists, dangling-tuple bookkeeping, build/probe table identification).
 *
 * This shape mirrors Hyrise's AbstractJoinOperator: each algorithm owns its
 * own _on_execute() and the abstract base provides only the per-join invariants.
 *
 * Inner and outer joins produce the concatenation of [left input columns | right
 * input columns]. Semi- and anti-joins project only the left input columns.
 * Subclasses MAY internally swap which physical table is "build" and which is
 * "probe" (e.g., HashJoinOperator does this for kInner when the left input is
 * larger), but the logical output order is always left-first.
 */
class AbstractJoinOperator : public AbstractOperator {
 public:
  AbstractJoinOperator(OperatorType operator_type, std::shared_ptr<const AbstractOperator> left_input,
                       std::shared_ptr<const AbstractOperator> right_input,
                       std::shared_ptr<const JoinOperatorPredicate> predicate, const JoinMode join_mode);

  // NULL-fill a Segments vector with row_count rows for the given table's schema.
  // Public so the join_output_materialization helper can call it.
  static void AppendNullFilledSegmentsForRowsOfTable(Segments& segments, const std::shared_ptr<const Table>& table,
                                                     size_t row_count);

 protected:
  // Concrete operators must override OnExecute(). The base does not provide one.

  TableColumnDefinitions BuildLeftSchema() const;
  TableColumnDefinitions BuildRightSchema() const;

  const std::shared_ptr<const JoinOperatorPredicate> predicate_;
  const JoinMode join_mode_;
};

}  // namespace skyrise
