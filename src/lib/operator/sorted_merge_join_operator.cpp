#include "sorted_merge_join_operator.hpp"

#include <utility>

#include <aws/core/utils/logging/LogMacros.h>

#include "all_type_variant.hpp"
#include "constants.hpp"
#include "storage/table/table_column_definition.hpp"
#include "storage/table/value_segment.hpp"

namespace {

const std::string kNameInner = "InnerSortedMergeJoin";
const std::string kNameLeftOuter = "LeftOuterSortedMergeJoin";
const std::string kNameRightOuter = "RightOuterSortedMergeJoin";
const std::string kNameFullOuter = "FullOuterSortedMergeJoin";

}  // namespace

namespace skyrise {

/**
 * RUNNING EXAMPLE: The operator is explained by using the following table schemas and instances as example
 *
 * Let R, S be tables with the following instance:
 *        ----- R -----               ----- S -----
 *        | A | B | C |               | C | D | E |
 *        ...CHUNK 0...               ...CHUNK 0...
 *        | a | 2 | 1 |               | 2 | x | p |
 *        | b | 2 | 2 |   JOIN on C   | 2 | y | q |
 *        ...CHUNK 1...               | 3 | z | f |
 *        | c | 3 | 2 |               ...CHUNK 1...
 *        | d | 0 | 4 |               | 1 | z | l |
 *        | d | 0 | 3 |               | 3 | b | c |
 *        -------------               -------------
 *
 * The table below is the result of a LEFT-OUTER-JOIN-Operation on S and R (with C as JOIN-Attribute):
 *
 * All matches are contained in one chunk. If JoinMode is LeftOuter, RightOuter or FullOuter up to two chunks are
 * appended. One chunk for all dangling tuples of the left input table and one chunk for the dangling tuples of the
 * right input table.
 *
 *  RowId = (ChunkIndex, ChunkOffset)
 *  _ = NULL
 *
 *     RowId    -- R LEFT OUTER JOIN S --    RowId
 *              | A | B |S.C|R.C| D | E |
 *              .........CHUNK 1.........
 *     (0,0)    | a | 2 | 1 | 1 | z | l |    (1,0)
 *  #  (0,1)    | b | 2 | 2 | 2 | x | p |    (0,0)
 *     (0,1)    | b | 2 | 2 | 2 | y | q |    (0,1)
 *     (1,0)    | c | 3 | 2 | 2 | x | p |    (0,0)
 *     (1,0)    | c | 3 | 2 | 2 | y | p |    (0,1)
 *     (1,2)    | d | 0 | 3 | 3 | z | f |    (0,2)
 *     (1,2)    | d | 0 | 3 | 3 | b | c |    (1,1)
 *              .........CHUNK 2.........
 *     (1,1)    | d | 0 | 4 | _ | _ | _ |
 *              -------------------------
 *
 */
SortedMergeJoinOperator::SortedMergeJoinOperator(std::shared_ptr<const AbstractOperator> left_input,
                                                 std::shared_ptr<const AbstractOperator> right_input,
                                                 std::shared_ptr<const JoinOperatorPredicate> predicate,
                                                 const JoinMode join_mode)
    : AbstractJoinOperator(OperatorType::kSortMergeJoin, std::move(left_input), std::move(right_input),
                           std::move(predicate), join_mode) {
  Assert(Supports(join_mode), "SortedMergeJoinOperator does not support the selected join mode.");
}

bool SortedMergeJoinOperator::Supports(const JoinMode join_mode) {
  return join_mode == JoinMode::kInner || join_mode == JoinMode::kLeftOuter || join_mode == JoinMode::kRightOuter ||
         join_mode == JoinMode::kFullOuter;
}

std::shared_ptr<const Table> SortedMergeJoinOperator::OnExecute(
    const std::shared_ptr<OperatorExecutionContext>& /*operator_execution_context*/) {
  // The constructor and physical-plan proxy validate this eagerly. Keep the check here as a defensive execution guard.
  Assert(Supports(join_mode_), "SortedMergeJoinOperator does not support the selected join mode.");
  Assert(!LeftInputTable()->ColumnIsNullable(predicate_->column_id_left) &&
             !RightInputTable()->ColumnIsNullable(predicate_->column_id_right),
         "JoinOperator does not support nullable columns.");
  Assert(LeftInputTable()->ColumnDataType(predicate_->column_id_left) ==
             RightInputTable()->ColumnDataType(predicate_->column_id_right),
         "Left and right join column must have the same type.");

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  output_chunks.reserve(DetermineOutputChunkCount(join_mode_));

  TableColumnDefinitions const definitions = Concatenated(BuildLeftSchema(), BuildRightSchema());

  FillPositionLists();
  Assert(table_A_ != nullptr && table_B_ != nullptr, "FillPositionLists() must set table_A_ and table_B_.");

  const size_t result_column_count = LeftInputTable()->GetColumnCount() + RightInputTable()->GetColumnCount();
  const size_t result_row_count = ComputeResultRowCount(position_lists_);

  // SortedMergeJoinOperator does not side-switch — table_A is always the left input.
  constexpr bool kTableAMatchesLeft = true;

  MaterializePositionListMatches(table_A_, table_B_, kTableAMatchesLeft, position_lists_, result_column_count,
                                 result_row_count, output_chunks);

  if (join_mode_ == JoinMode::kLeftOuter || join_mode_ == JoinMode::kFullOuter) {
    MaterializeDanglingTuplesOfLeftTable(table_A_, table_B_, kTableAMatchesLeft, dangling_tuples_table_A_,
                                         dangling_tuples_table_A_count_, dangling_tuples_table_B_offsets_,
                                         dangling_tuples_table_B_count_, result_column_count, output_chunks);
  }
  if (join_mode_ == JoinMode::kRightOuter || join_mode_ == JoinMode::kFullOuter) {
    MaterializeDanglingTuplesOfRightTable(table_A_, table_B_, kTableAMatchesLeft, dangling_tuples_table_A_,
                                          dangling_tuples_table_A_count_, dangling_tuples_table_B_offsets_,
                                          dangling_tuples_table_B_count_, result_column_count, output_chunks);
  }

  return std::make_shared<Table>(definitions, std::move(output_chunks));
}

void SortedMergeJoinOperator::OnCleanup() {
  table_A_.reset();
  table_B_.reset();
  position_lists_.clear();
  dangling_tuples_table_A_.clear();
  dangling_tuples_table_B_offsets_.clear();
  dangling_tuples_table_A_count_ = 0;
  dangling_tuples_table_B_count_ = 0;
}

const std::string& SortedMergeJoinOperator::Name() const {
  Assert(Supports(join_mode_), "SortedMergeJoinOperator does not support the selected join mode.");
  switch (join_mode_) {
    case JoinMode::kInner:
      return kNameInner;
    case JoinMode::kLeftOuter:
      return kNameLeftOuter;
    case JoinMode::kRightOuter:
      return kNameRightOuter;
    case JoinMode::kFullOuter:
      return kNameFullOuter;
    default:
      Fail("Unhandled SortedMergeJoinOperator join mode.");
  }
}

void SortedMergeJoinOperator::FillPositionLists() {
  AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "SortedMergeJoinOperator::FillPositionLists");
  // NOLINTNEXTLINE(performance-unnecessary-value-param)
  ResolveDataType(LeftInputTable()->ColumnDataType(predicate_->column_id_left), [&](auto data_type) {
    using ColumnDataType = decltype(data_type);

    table_A_ = LeftInputTable();
    table_B_ = RightInputTable();

    dangling_tuples_table_A_count_ = LeftInputTable()->RowCount();
    dangling_tuples_table_A_.reserve(LeftInputTable()->ChunkCount());
    dangling_tuples_table_B_count_ = 0;
    dangling_tuples_table_B_offsets_.reserve(RightInputTable()->ChunkCount());

    position_lists_.resize(table_B_->ChunkCount());

    std::vector<std::vector<bool>> dangling_tuples_right;
    dangling_tuples_right.reserve(RightInputTable()->ChunkCount());
    for (ChunkId right_chunk_id = 0; right_chunk_id < RightInputTable()->ChunkCount(); ++right_chunk_id) {
      dangling_tuples_right.emplace_back(RightInputTable()->GetChunk(right_chunk_id)->Size(), true);
      dangling_tuples_table_B_count_ += dangling_tuples_right.back().size();
    }

    for (ChunkId left_chunk_id = 0; left_chunk_id < LeftInputTable()->ChunkCount(); ++left_chunk_id) {
      const auto left_input_chunk = LeftInputTable()->GetChunk(left_chunk_id);
      const auto left_abstract_segment = left_input_chunk->GetSegment(predicate_->column_id_left);
      const auto left_typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(left_abstract_segment);
      const auto left_segment_values = left_typed_segment->Values();

      dangling_tuples_table_A_.emplace_back(left_input_chunk->Size(), true);

      for (ChunkId right_chunk_id = 0; right_chunk_id < RightInputTable()->ChunkCount(); ++right_chunk_id) {
        const auto right_input_chunk = RightInputTable()->GetChunk(right_chunk_id);
        const auto right_abstract_segment = right_input_chunk->GetSegment(predicate_->column_id_right);
        const auto right_typed_segment =
            std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(right_abstract_segment);
        const auto right_segment_values = right_typed_segment->Values();

        size_t left_segment_values_first_index_with_same_value = 0;
        size_t left_segment_values_index = 0;
        size_t right_segment_values_index = 0;

        while (right_segment_values_index < right_segment_values.size()) {
          // Note: all data types supported by ResolveDataType are directly comparable via <
          while (left_segment_values_index + 1 < left_segment_values.size() &&
                 left_segment_values.at(left_segment_values_index) < right_segment_values[right_segment_values_index]) {
            if (left_segment_values.at(left_segment_values_index) !=
                left_segment_values.at(left_segment_values_index + 1)) {
              left_segment_values_first_index_with_same_value = left_segment_values_index + 1;
            }
            left_segment_values_index++;
          }
          if (left_segment_values_index + 1 == left_segment_values.size() &&
              left_segment_values.at(left_segment_values_index) < right_segment_values.at(right_segment_values_index)) {
            break;  // no further matches
          }

          while (left_segment_values_index + 1 < left_segment_values.size() &&
                 left_segment_values.at(left_segment_values_index + 1) ==
                     left_segment_values.at(left_segment_values_index)) {
            left_segment_values_index++;
          }

          if (left_segment_values.at(left_segment_values_index) ==
              right_segment_values.at(right_segment_values_index)) {
            for (size_t left_match_index = left_segment_values_first_index_with_same_value;
                 left_match_index <= left_segment_values_index; ++left_match_index) {
              position_lists_[right_chunk_id].emplace_back(RowId(left_chunk_id, left_match_index),
                                                           right_segment_values_index);
              if (dangling_tuples_table_A_[left_chunk_id][left_match_index]) {
                dangling_tuples_table_A_[left_chunk_id][left_match_index] = false;
                dangling_tuples_table_A_count_--;
              }
            }

            if (dangling_tuples_right[right_chunk_id][right_segment_values_index]) {
              dangling_tuples_right[right_chunk_id][right_segment_values_index] = false;
              dangling_tuples_table_B_count_--;
            }
          }

          right_segment_values_index++;
        }
      }
    }

    for (ChunkId right_chunk_id = 0; right_chunk_id < RightInputTable()->ChunkCount(); ++right_chunk_id) {
      dangling_tuples_table_B_offsets_.emplace_back();
      for (size_t right_chunk_offset = 0; right_chunk_offset < dangling_tuples_right[right_chunk_id].size();
           right_chunk_offset++) {
        if (dangling_tuples_right[right_chunk_id][right_chunk_offset]) {
          dangling_tuples_table_B_offsets_.back().emplace_back(right_chunk_offset);
        }
      }
    }
  });
}

}  // namespace skyrise
