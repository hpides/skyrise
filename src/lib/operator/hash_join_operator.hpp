#pragma once

#include "operator/abstract_join_operator.hpp"
#include "operator/join_helper/join_output_materialization.hpp"
#include "operator/join_operator_predicate.hpp"
#include "types.hpp"

namespace skyrise {

class HashJoinOperator : public AbstractJoinOperator {
 public:
  HashJoinOperator(std::shared_ptr<const AbstractOperator> left_input,
                   std::shared_ptr<const AbstractOperator> right_input,
                   std::shared_ptr<const JoinOperatorPredicate> predicate, const JoinMode join_mode);

  static bool Supports(JoinMode join_mode);

  const std::string& Name() const override;

 protected:
  std::shared_ptr<const Table> OnExecute(
      const std::shared_ptr<OperatorExecutionContext>& operator_execution_context) override;
  void OnCleanup() override;

 private:
  std::shared_ptr<const Table> ExecuteSemiOrAntiJoin() const;
  void FillPositionLists();

  // Hash-join's strategy state.
  PositionLists position_lists_;
  std::vector<std::vector<bool>> dangling_tuples_table_A_;
  size_t dangling_tuples_table_A_count_ = 0;
  std::vector<std::vector<ChunkOffset>> dangling_tuples_table_B_offsets_;
  size_t dangling_tuples_table_B_count_ = 0;
  bool table_A_matches_left_ = true;
  std::shared_ptr<const Table> table_A_;
  std::shared_ptr<const Table> table_B_;
};

}  // namespace skyrise
