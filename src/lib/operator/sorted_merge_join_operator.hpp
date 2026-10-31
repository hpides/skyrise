#pragma once

#include "operator/abstract_join_operator.hpp"
#include "operator/join_helper/join_output_materialization.hpp"
#include "operator/join_operator_predicate.hpp"
#include "types.hpp"

namespace skyrise {

/**
 * SortedMergeJoinOperator assumes that within each CHUNK of the left input and right input, the rows are already sorted
 * by the column of the join predicate. But it doesn't assume any global sorting.
 *
 * Supports inner and outer joins. Semi-, anti-, and cross joins are rejected by
 * the physical-plan proxy and the concrete operator constructor.
 */
class SortedMergeJoinOperator : public AbstractJoinOperator {
 public:
  SortedMergeJoinOperator(std::shared_ptr<const AbstractOperator> left_input,
                          std::shared_ptr<const AbstractOperator> right_input,
                          std::shared_ptr<const JoinOperatorPredicate> predicate, const JoinMode join_mode);

  static bool Supports(JoinMode join_mode);

  const std::string& Name() const override;

 protected:
  std::shared_ptr<const Table> OnExecute(
      const std::shared_ptr<OperatorExecutionContext>& operator_execution_context) override;
  void OnCleanup() override;

 private:
  void FillPositionLists();

  // SortedMergeJoinOperator state.
  PositionLists position_lists_;
  std::vector<std::vector<bool>> dangling_tuples_table_A_;
  size_t dangling_tuples_table_A_count_ = 0;
  std::vector<std::vector<ChunkOffset>> dangling_tuples_table_B_offsets_;
  size_t dangling_tuples_table_B_count_ = 0;
  std::shared_ptr<const Table> table_A_;
  std::shared_ptr<const Table> table_B_;
};

}  // namespace skyrise
