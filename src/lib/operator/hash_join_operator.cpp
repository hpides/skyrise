#include "hash_join_operator.hpp"

#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <aws/core/utils/logging/LogMacros.h>

#include "all_type_variant.hpp"
#include "constants.hpp"
#include "storage/table/table_column_definition.hpp"
#include "storage/table/value_segment.hpp"

namespace {

const std::string kNameInner = "InnerHashJoin";
const std::string kNameLeftOuter = "LeftOuterHashJoin";
const std::string kNameRightOuter = "RightOuterHashJoin";
const std::string kNameFullOuter = "FullOuterHashJoin";
const std::string kNameSemi = "SemiHashJoin";
const std::string kNameAntiNullAsFalse = "AntiNullAsFalseHashJoin";
const std::string kNameAntiNullAsTrue = "AntiNullAsTrueHashJoin";

bool IsSemiOrAntiJoinMode(const skyrise::JoinMode join_mode) {
  return join_mode == skyrise::JoinMode::kSemi || join_mode == skyrise::JoinMode::kAntiNullAsFalse ||
         join_mode == skyrise::JoinMode::kAntiNullAsTrue;
}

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
HashJoinOperator::HashJoinOperator(std::shared_ptr<const AbstractOperator> left_input,
                                   std::shared_ptr<const AbstractOperator> right_input,
                                   std::shared_ptr<const JoinOperatorPredicate> predicate, const JoinMode join_mode)
    : AbstractJoinOperator(OperatorType::kHashJoin, std::move(left_input), std::move(right_input), std::move(predicate),
                           join_mode) {
  Assert(Supports(join_mode), "HashJoinOperator does not support this join mode.");
}

bool HashJoinOperator::Supports(const JoinMode join_mode) {
  switch (join_mode) {
    case JoinMode::kInner:
    case JoinMode::kLeftOuter:
    case JoinMode::kRightOuter:
    case JoinMode::kFullOuter:
    case JoinMode::kSemi:
    case JoinMode::kAntiNullAsFalse:
    case JoinMode::kAntiNullAsTrue:
      return true;
    default:
      return false;
  }
}

std::shared_ptr<const Table> HashJoinOperator::OnExecute(
    const std::shared_ptr<OperatorExecutionContext>& /*operator_execution_context*/) {
  // Body deliberately mirrors SortedMergeJoinOperator::OnExecute. Both operators share the output-materialization
  // helpers while keeping their match-finding strategies local.
  Assert(IsSemiOrAntiJoinMode(join_mode_) || (!LeftInputTable()->ColumnIsNullable(predicate_->column_id_left) &&
                                              !RightInputTable()->ColumnIsNullable(predicate_->column_id_right)),
         "JoinOperator does not support nullable columns.");
  Assert(LeftInputTable()->ColumnDataType(predicate_->column_id_left) ==
             RightInputTable()->ColumnDataType(predicate_->column_id_right),
         "Left and right join column must have the same type.");

  if (IsSemiOrAntiJoinMode(join_mode_)) {
    return ExecuteSemiOrAntiJoin();
  }

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  output_chunks.reserve(DetermineOutputChunkCount(join_mode_));

  FillPositionLists();
  Assert(table_A_ != nullptr && table_B_ != nullptr, "FillPositionLists() must set table_A_ and table_B_.");

  TableColumnDefinitions const definitions = Concatenated(BuildLeftSchema(), BuildRightSchema());

  const size_t result_column_count = LeftInputTable()->GetColumnCount() + RightInputTable()->GetColumnCount();
  const size_t result_row_count = ComputeResultRowCount(position_lists_);

  MaterializePositionListMatches(table_A_, table_B_, table_A_matches_left_, position_lists_, result_column_count,
                                 result_row_count, output_chunks);

  if (join_mode_ == JoinMode::kLeftOuter || join_mode_ == JoinMode::kFullOuter) {
    MaterializeDanglingTuplesOfLeftTable(table_A_, table_B_, table_A_matches_left_, dangling_tuples_table_A_,
                                         dangling_tuples_table_A_count_, dangling_tuples_table_B_offsets_,
                                         dangling_tuples_table_B_count_, result_column_count, output_chunks);
  }
  if (join_mode_ == JoinMode::kRightOuter || join_mode_ == JoinMode::kFullOuter) {
    MaterializeDanglingTuplesOfRightTable(table_A_, table_B_, table_A_matches_left_, dangling_tuples_table_A_,
                                          dangling_tuples_table_A_count_, dangling_tuples_table_B_offsets_,
                                          dangling_tuples_table_B_count_, result_column_count, output_chunks);
  }

  return std::make_shared<Table>(definitions, std::move(output_chunks));
}

void HashJoinOperator::OnCleanup() {
  table_A_.reset();
  table_B_.reset();
  position_lists_.clear();
  dangling_tuples_table_A_.clear();
  dangling_tuples_table_B_offsets_.clear();
  dangling_tuples_table_A_count_ = 0;
  dangling_tuples_table_B_count_ = 0;
}

std::shared_ptr<const Table> HashJoinOperator::ExecuteSemiOrAntiJoin() const {
  const auto left_table = LeftInputTable();
  const auto right_table = RightInputTable();

  // Unlike an inner join, a semi/anti join only needs to know whether a right-side key exists. Hashing distinct keys
  // and probing each left row once avoids materializing the potentially quadratic set of matching row pairs.
  std::vector<std::vector<bool>> selected_left_rows;
  selected_left_rows.reserve(left_table->ChunkCount());
  size_t result_row_count = 0;

  // NOLINTNEXTLINE(performance-unnecessary-value-param)
  ResolveDataType(left_table->ColumnDataType(predicate_->column_id_left), [&](auto data_type) {
    using ColumnDataType = decltype(data_type);

    std::unordered_set<ColumnDataType> right_values;
    bool right_contains_null = false;

    for (ChunkId chunk_id = 0;
         chunk_id < right_table->ChunkCount() && (join_mode_ != JoinMode::kAntiNullAsTrue || !right_contains_null);
         ++chunk_id) {
      const auto chunk = right_table->GetChunk(chunk_id);
      const auto segment =
          std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(chunk->GetSegment(predicate_->column_id_right));
      Assert(segment != nullptr, "HashJoinOperator requires ValueSegments.");

      const auto& values = segment->Values();
      for (ChunkOffset chunk_offset = 0; chunk_offset < chunk->Size(); ++chunk_offset) {
        if (segment->IsNullable() && segment->NullValues()[chunk_offset]) {
          right_contains_null = true;
          if (join_mode_ == JoinMode::kAntiNullAsTrue) {
            break;
          }
          continue;
        }
        right_values.emplace(values[chunk_offset]);
      }
    }

    const bool right_is_empty = right_table->RowCount() == 0;
    if (join_mode_ == JoinMode::kAntiNullAsTrue && right_contains_null) {
      for (ChunkId chunk_id = 0; chunk_id < left_table->ChunkCount(); ++chunk_id) {
        selected_left_rows.emplace_back(left_table->GetChunk(chunk_id)->Size(), false);
      }
      return;
    }

    for (ChunkId chunk_id = 0; chunk_id < left_table->ChunkCount(); ++chunk_id) {
      const auto chunk = left_table->GetChunk(chunk_id);
      const auto segment =
          std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(chunk->GetSegment(predicate_->column_id_left));
      Assert(segment != nullptr, "HashJoinOperator requires ValueSegments.");

      const auto& values = segment->Values();
      auto& selected_rows = selected_left_rows.emplace_back(chunk->Size(), false);
      for (ChunkOffset chunk_offset = 0; chunk_offset < chunk->Size(); ++chunk_offset) {
        const bool left_is_null = segment->IsNullable() && segment->NullValues()[chunk_offset];
        const bool has_match = !left_is_null && right_values.contains(values[chunk_offset]);

        bool emit_row = false;
        switch (join_mode_) {
          case JoinMode::kSemi:
            emit_row = has_match;
            break;
          case JoinMode::kAntiNullAsFalse:
            // Treat UNKNOWN as FALSE: a NULL left key and comparisons against NULL right keys do not exclude a row.
            emit_row = !has_match;
            break;
          case JoinMode::kAntiNullAsTrue:
            // SQL NOT IN semantics: a NULL comparison excludes the row. The sole exception is an empty right input,
            // for which the predicate is vacuously true, including for a NULL left key.
            emit_row = right_is_empty || (!right_contains_null && !left_is_null && !has_match);
            break;
          default:
            Fail("ExecuteSemiOrAntiJoin called for a non-semi/anti join mode.");
        }

        selected_rows[chunk_offset] = emit_row;
        if (emit_row) {
          ++result_row_count;
        }
      }
    }
  });

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  output_chunks.reserve(DetermineOutputChunkCount(join_mode_));
  MaterializeSemiOrAntiJoinOutput(left_table, selected_left_rows, result_row_count, output_chunks);
  return std::make_shared<Table>(BuildLeftSchema(), std::move(output_chunks));
}

const std::string& HashJoinOperator::Name() const {
  switch (join_mode_) {
    case JoinMode::kInner:
      return kNameInner;
    case JoinMode::kLeftOuter:
      return kNameLeftOuter;
    case JoinMode::kRightOuter:
      return kNameRightOuter;
    case JoinMode::kFullOuter:
      return kNameFullOuter;
    case JoinMode::kSemi:
      return kNameSemi;
    case JoinMode::kAntiNullAsFalse:
      return kNameAntiNullAsFalse;
    case JoinMode::kAntiNullAsTrue:
      return kNameAntiNullAsTrue;
    default:
      Fail(
          "Unsupported join mode. Implemented join modes are Inner, LeftOuter, RightOuter, FullOuter, Semi, and Anti.");
  }
}

void HashJoinOperator::FillPositionLists() {
  // NOLINTNEXTLINE(performance-unnecessary-value-param)
  ResolveDataType(LeftInputTable()->ColumnDataType(predicate_->column_id_left), [&](auto data_type) {
    using ColumnDataType = decltype(data_type);

    /*
     * The Build-Table is central for determining join-matches for a given join-column-value.
     * Currently, the HashJoin only supports simple predicates with equality in one column per table.
     *
     * This data-structure associates every value of the Column that forms the Join-Predicate for the
     * table_A with the RowIds of the Rows, where this value is present.
     * Hint: RowId = (ChunkIndex, ChunkOffset)
     *
     * For an inner join, table_A is selected as the smaller input table. Outer joins currently keep the logical left
     * input as table_A. Semi/anti joins use their dedicated existence-only path and never call this method.
     *
     * Resulting Build Table for the aforementioned example (see top of method):
     *    1 => [(0,0)]
     *    2 => [(0,1); (1,0)]
     *    3 => [(1,2)]
     *    4 => [(1,1)]
     */
    std::unordered_multimap<ColumnDataType, RowId> build_table;

    AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "Left table: " << LeftInputTable()->RowCount()
                                                          << " ; Right Table: " << RightInputTable()->RowCount());

    if (LeftInputTable()->RowCount() > RightInputTable()->RowCount() && join_mode_ == JoinMode::kInner) {
      // if the left table turns out to be larger than the right one, then use the right table as the build side and the
      // left table as the probe side, to save memory
      // TODO: Add outer-join side-switching once both dangling-row directions are covered by tests.
      table_A_matches_left_ = false;
      AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "Switch the left and right side of the tables");
    } else {
      table_A_matches_left_ = true;
      AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "Don't switch the left and right side of the tables");
    }
    Assert(table_A_matches_left_ || join_mode_ == JoinMode::kInner,
           "Side-switch (table_A_matches_left_ == false) is currently only supported for kInner. "
           "Outer-join behavior is untested; tighten this Assert or add tests before relaxing.");

    auto const build_side_join_column_id =
        table_A_matches_left_ ? predicate_->column_id_left : predicate_->column_id_right;
    auto const probe_side_join_column_id =
        table_A_matches_left_ ? predicate_->column_id_right : predicate_->column_id_left;
    auto const build_side_table = table_A_ = table_A_matches_left_ ? LeftInputTable() : RightInputTable();
    auto const probe_side_table = table_B_ = table_A_matches_left_ ? RightInputTable() : LeftInputTable();

    position_lists_.resize(probe_side_table->ChunkCount());

    dangling_tuples_table_A_count_ = build_side_table->RowCount();
    dangling_tuples_table_A_.reserve(build_side_table->ChunkCount());
    dangling_tuples_table_B_count_ = 0;
    dangling_tuples_table_B_offsets_.reserve(probe_side_table->ChunkCount());

    for (ChunkId i = 0; i < build_side_table->ChunkCount(); ++i) {
      const auto input_chunk = build_side_table->GetChunk(i);
      const auto abstract_segment = input_chunk->GetSegment(build_side_join_column_id);
      const auto typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(abstract_segment);
      const auto segment_values = typed_segment->Values();

      dangling_tuples_table_A_.emplace_back(input_chunk->Size(), true);

      for (ChunkOffset j = 0; j < segment_values.size(); ++j) {
        build_table.emplace(segment_values[j], RowId{.chunk_id = i, .chunk_offset = j});
      }
    }

    /*
     * In the probe phase, the join matches are identified and thus the position lists are created.
     * This is achieved by iterating over the rows of the table_B. For each row r, the following
     * algorithm looks up in the build table which RowIds of the table_A are associated with the
     * value of the join column in r.
     *
     * In addition, all rows of the table A are marked as true if they have at least one join
     * match.
     */
    for (ChunkId i = 0; i < probe_side_table->ChunkCount(); ++i) {
      const auto input_chunk = probe_side_table->GetChunk(i);
      const auto abstract_segment = input_chunk->GetSegment(probe_side_join_column_id);
      const auto typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(abstract_segment);
      const auto segment_values = typed_segment->Values();

      std::vector<ChunkOffset> dangling_offsets_in_segment;

      for (ChunkOffset j = 0; j < segment_values.size(); ++j) {
        const auto matches = build_table.equal_range(segment_values[j]);

        if (matches.first == matches.second) {
          // No matches for tuple with RowId (i,j) of the table_B were found.
          dangling_offsets_in_segment.emplace_back(j);
          dangling_tuples_table_B_count_++;
          continue;
        }

        for (auto it = matches.first; it != matches.second; ++it) {
          if (dangling_tuples_table_A_[it->second.chunk_id][it->second.chunk_offset]) {
            dangling_tuples_table_A_count_--;
            // Mark corresponding tuple of table_A as matched.
            dangling_tuples_table_A_[it->second.chunk_id][it->second.chunk_offset] = false;
          }
          position_lists_[i].emplace_back(RowId{it->second.chunk_id, it->second.chunk_offset}, j);
        }
      }

      // Add ChunkOffsets to ChunkIndex=i to indicate which tuples had no match.
      dangling_tuples_table_B_offsets_.emplace_back(dangling_offsets_in_segment);
    }
  });
}

}  // namespace skyrise
