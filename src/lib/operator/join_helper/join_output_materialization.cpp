#include "operator/join_helper/join_output_materialization.hpp"

#include <numeric>

#include "all_type_variant.hpp"
#include "operator/abstract_join_operator.hpp"
#include "storage/table/table_column_definition.hpp"
#include "storage/table/value_segment.hpp"
#include "utils/assert.hpp"

namespace skyrise {

namespace {

// Materialize columns of table_A for matched tuples (using position_list[*].first).
void MaterializeTableASideOfMatchedTuples(const std::shared_ptr<const Table>& table_A,
                                          const PositionLists& position_lists, size_t result_row_count,
                                          Segments& output_segments) {
  for (ColumnCount i = 0; i < table_A->GetColumnCount(); ++i) {
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    ResolveDataType(table_A->ColumnDataType(i), [&](auto data_type) {
      using ColumnDataType = decltype(data_type);

      std::vector<std::vector<ColumnDataType>*> input_segments;
      input_segments.reserve(table_A->ChunkCount());

      for (ChunkId j = 0; j < table_A->ChunkCount(); ++j) {
        const auto abstract_segment = table_A->GetChunk(j)->GetSegment(i);
        const auto typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(abstract_segment);
        input_segments.push_back(&typed_segment->Values());
      }

      std::vector<ColumnDataType> output_segment_values;
      output_segment_values.reserve(result_row_count);

      for (const auto& position_list : position_lists) {
        for (const auto& position : position_list) {
          const auto& input_segment = *input_segments[position.first.chunk_id];
          output_segment_values.push_back(input_segment[position.first.chunk_offset]);
        }
      }

      output_segments.push_back(std::make_shared<ValueSegment<ColumnDataType>>(std::move(output_segment_values)));
    });
  }
}

// Materialize columns of table_B for matched tuples (using position_list[*].second per chunk).
void MaterializeTableBSideOfMatchedTuples(const std::shared_ptr<const Table>& table_B,
                                          const PositionLists& position_lists, size_t result_row_count,
                                          Segments& output_segments) {
  for (ColumnCount i = 0; i < table_B->GetColumnCount(); ++i) {
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    ResolveDataType(table_B->ColumnDataType(i), [&](auto data_type) {
      using ColumnDataType = decltype(data_type);

      std::vector<ColumnDataType> output_segment_values;
      output_segment_values.reserve(result_row_count);

      for (ChunkId j = 0; j < table_B->ChunkCount(); ++j) {
        const auto abstract_segment = table_B->GetChunk(j)->GetSegment(i);
        const auto typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(abstract_segment);
        const auto& segment_values = typed_segment->Values();

        for (const auto& position : position_lists[j]) {
          output_segment_values.push_back(segment_values[position.second]);
        }
      }

      output_segments.push_back(std::make_shared<ValueSegment<ColumnDataType>>(std::move(output_segment_values)));
    });
  }
}

// Emit a chunk of dangling tuples drawn from table_A (build side bitmap).
//
// Note: this iterates table_A->ChunkCount()/GetColumnCount(), NOT
// LeftInputTable() (the original code on the
// AbstractJoinOperator iterated LeftInputTable() even when table_A was the
// right input due to side-switch).
void MaterializeDanglingTuplesOfTableA(const std::shared_ptr<const Table>& table_A,
                                       const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                       const std::vector<std::vector<bool>>& dangling_tuples_table_A,
                                       size_t dangling_tuples_table_A_count, size_t result_column_count,
                                       std::vector<std::shared_ptr<Chunk>>& output_chunks) {
  Segments segments;
  segments.reserve(result_column_count);

  if (!table_A_matches_left) {
    AbstractJoinOperator::AppendNullFilledSegmentsForRowsOfTable(segments, table_B, dangling_tuples_table_A_count);
  }

  for (ColumnCount i = 0; i < table_A->GetColumnCount(); ++i) {
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    ResolveDataType(table_A->ColumnDataType(i), [&](auto data_type) {
      using ColumnDataType = decltype(data_type);

      std::vector<ColumnDataType> dangling_segment_values;
      dangling_segment_values.reserve(dangling_tuples_table_A_count);

      for (ChunkId j = 0; j < table_A->ChunkCount(); ++j) {
        const auto& abstract_segment = table_A->GetChunk(j)->GetSegment(i);
        const auto typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(abstract_segment);
        const auto& segment_values = typed_segment->Values();

        for (ChunkOffset k = 0; k < table_A->GetChunk(j)->Size(); ++k) {
          if (dangling_tuples_table_A[j][k]) {
            dangling_segment_values.push_back(segment_values[k]);
          }
        }
      }

      segments.push_back(std::make_shared<ValueSegment<ColumnDataType>>(std::move(dangling_segment_values)));
    });
  }

  if (table_A_matches_left) {
    AbstractJoinOperator::AppendNullFilledSegmentsForRowsOfTable(segments, table_B, dangling_tuples_table_A_count);
  }

  output_chunks.emplace_back(std::make_shared<Chunk>(std::move(segments)));
}

// Emit a chunk of dangling tuples drawn from table_B (probe side offsets).
//
// Note: iterates table_B->ChunkCount()/GetColumnCount()
// (the original code iterated RightInputTable() but the offsets list was
// sized against the probe side, which under side-switch is LeftInputTable()).
void MaterializeDanglingTuplesOfTableB(const std::shared_ptr<const Table>& table_A,
                                       const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                       const std::vector<std::vector<ChunkOffset>>& dangling_tuples_table_B_offsets,
                                       size_t dangling_tuples_table_B_count, size_t result_column_count,
                                       std::vector<std::shared_ptr<Chunk>>& output_chunks) {
  Segments segments;
  segments.reserve(result_column_count);

  if (table_A_matches_left) {
    AbstractJoinOperator::AppendNullFilledSegmentsForRowsOfTable(segments, table_A, dangling_tuples_table_B_count);
  }

  for (ColumnCount i = 0; i < table_B->GetColumnCount(); ++i) {
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    ResolveDataType(table_B->ColumnDataType(i), [&](auto data_type) {
      using ColumnDataType = decltype(data_type);

      std::vector<ColumnDataType> dangling_segment_values;

      for (ChunkId k = 0; k < table_B->ChunkCount(); ++k) {
        const auto& abstract_segment = table_B->GetChunk(k)->GetSegment(i);
        const auto typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(abstract_segment);
        const auto& segment_values = typed_segment->Values();

        for (const auto offset : dangling_tuples_table_B_offsets[k]) {
          dangling_segment_values.push_back(segment_values[offset]);
        }
      }

      segments.push_back(std::make_shared<ValueSegment<ColumnDataType>>(std::move(dangling_segment_values)));
    });
  }

  if (!table_A_matches_left) {
    AbstractJoinOperator::AppendNullFilledSegmentsForRowsOfTable(segments, table_A, dangling_tuples_table_B_count);
  }

  output_chunks.emplace_back(std::make_shared<Chunk>(std::move(segments)));
}

}  // namespace

size_t ComputeResultRowCount(const PositionLists& position_lists) {
  return std::accumulate(position_lists.cbegin(), position_lists.cend(), size_t{0},
                         [](const size_t sum, const auto& position_list) { return sum + position_list.size(); });
}

int DetermineOutputChunkCount(JoinMode join_mode) {
  switch (join_mode) {
    case JoinMode::kInner:
      return 1;
    case JoinMode::kLeftOuter:
    case JoinMode::kRightOuter:
      return 2;
    case JoinMode::kFullOuter:
      return 3;
    case JoinMode::kSemi:
    case JoinMode::kAntiNullAsFalse:
    case JoinMode::kAntiNullAsTrue:
      // Semi/anti joins emit a single chunk of selected left-input rows.
      return 1;
    default:
      Fail(
          "Unsupported join mode. Implemented join modes are Inner, LeftOuter, RightOuter, FullOuter, Semi, and Anti.");
  }
}

void MaterializePositionListMatches(const std::shared_ptr<const Table>& table_A,
                                    const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                    const PositionLists& position_lists, size_t result_column_count,
                                    size_t result_row_count, std::vector<std::shared_ptr<Chunk>>& output_chunks) {
  Segments output_segments;
  output_segments.reserve(result_column_count);

  // The output schema is always [left columns | right columns]. If table_A is
  // the left input, materialize A first; otherwise materialize B first.
  if (table_A_matches_left) {
    MaterializeTableASideOfMatchedTuples(table_A, position_lists, result_row_count, output_segments);
    MaterializeTableBSideOfMatchedTuples(table_B, position_lists, result_row_count, output_segments);
  } else {
    MaterializeTableBSideOfMatchedTuples(table_B, position_lists, result_row_count, output_segments);
    MaterializeTableASideOfMatchedTuples(table_A, position_lists, result_row_count, output_segments);
  }

  output_chunks.emplace_back(std::make_shared<Chunk>(std::move(output_segments)));
}

void MaterializeDanglingTuplesOfLeftTable(const std::shared_ptr<const Table>& table_A,
                                          const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                          const std::vector<std::vector<bool>>& dangling_tuples_table_A,
                                          size_t dangling_tuples_table_A_count,
                                          const std::vector<std::vector<ChunkOffset>>& dangling_tuples_table_B_offsets,
                                          size_t dangling_tuples_table_B_count, size_t result_column_count,
                                          std::vector<std::shared_ptr<Chunk>>& output_chunks) {
  if (table_A_matches_left) {
    MaterializeDanglingTuplesOfTableA(table_A, table_B, table_A_matches_left, dangling_tuples_table_A,
                                      dangling_tuples_table_A_count, result_column_count, output_chunks);
  } else {
    MaterializeDanglingTuplesOfTableB(table_A, table_B, table_A_matches_left, dangling_tuples_table_B_offsets,
                                      dangling_tuples_table_B_count, result_column_count, output_chunks);
  }
}

void MaterializeDanglingTuplesOfRightTable(const std::shared_ptr<const Table>& table_A,
                                           const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                           const std::vector<std::vector<bool>>& dangling_tuples_table_A,
                                           size_t dangling_tuples_table_A_count,
                                           const std::vector<std::vector<ChunkOffset>>& dangling_tuples_table_B_offsets,
                                           size_t dangling_tuples_table_B_count, size_t result_column_count,
                                           std::vector<std::shared_ptr<Chunk>>& output_chunks) {
  if (table_A_matches_left) {
    MaterializeDanglingTuplesOfTableB(table_A, table_B, table_A_matches_left, dangling_tuples_table_B_offsets,
                                      dangling_tuples_table_B_count, result_column_count, output_chunks);
  } else {
    MaterializeDanglingTuplesOfTableA(table_A, table_B, table_A_matches_left, dangling_tuples_table_A,
                                      dangling_tuples_table_A_count, result_column_count, output_chunks);
  }
}

void MaterializeSemiOrAntiJoinOutput(const std::shared_ptr<const Table>& left_table,
                                     const std::vector<std::vector<bool>>& selected_left_bitmap,
                                     size_t result_row_count, std::vector<std::shared_ptr<Chunk>>& output_chunks) {
  Assert(selected_left_bitmap.size() == left_table->ChunkCount(),
         "The semi/anti-join selection must contain one bitmap per input chunk.");

  RowIdPositionList selected_left_rows;
  selected_left_rows.reserve(result_row_count);
  for (ChunkId chunk_id = 0; chunk_id < left_table->ChunkCount(); ++chunk_id) {
    const auto chunk = left_table->GetChunk(chunk_id);
    Assert(selected_left_bitmap[chunk_id].size() == chunk->Size(),
           "The semi/anti-join selection bitmap must match its input chunk size.");

    for (ChunkOffset chunk_offset = 0; chunk_offset < chunk->Size(); ++chunk_offset) {
      if (selected_left_bitmap[chunk_id][chunk_offset]) {
        selected_left_rows.emplace_back(RowId{.chunk_id = chunk_id, .chunk_offset = chunk_offset});
      }
    }
  }
  Assert(selected_left_rows.size() == result_row_count,
         "The semi/anti-join result row count must match the selection bitmap.");

  Segments segments;
  segments.reserve(left_table->GetColumnCount());

  for (ColumnCount i = 0; i < left_table->GetColumnCount(); ++i) {
    // NOLINTNEXTLINE(performance-unnecessary-value-param)
    ResolveDataType(left_table->ColumnDataType(i), [&](auto data_type) {
      using ColumnDataType = decltype(data_type);

      const bool column_is_nullable = left_table->ColumnIsNullable(i);
      std::vector<ColumnDataType> output_segment_values;
      output_segment_values.reserve(result_row_count);
      std::vector<bool> output_segment_null_values;
      if (column_is_nullable) {
        output_segment_null_values.reserve(result_row_count);
      }

      auto selected_row = selected_left_rows.cbegin();
      while (selected_row != selected_left_rows.cend()) {
        const auto chunk_id = selected_row->chunk_id;
        const auto abstract_segment = left_table->GetChunk(chunk_id)->GetSegment(i);
        const auto typed_segment = std::dynamic_pointer_cast<ValueSegment<ColumnDataType>>(abstract_segment);
        Assert(typed_segment != nullptr, "Semi/anti joins require ValueSegments.");
        const auto& segment_values = typed_segment->Values();
        const auto* segment_null_values = typed_segment->IsNullable() ? &typed_segment->NullValues() : nullptr;

        do {
          const auto chunk_offset = selected_row->chunk_offset;
          output_segment_values.push_back(segment_values[chunk_offset]);
          if (column_is_nullable) {
            output_segment_null_values.push_back(segment_null_values && (*segment_null_values)[chunk_offset]);
          }
          ++selected_row;
        } while (selected_row != selected_left_rows.cend() && selected_row->chunk_id == chunk_id);
      }

      if (column_is_nullable) {
        segments.push_back(std::make_shared<ValueSegment<ColumnDataType>>(std::move(output_segment_values),
                                                                          std::move(output_segment_null_values)));
      } else {
        segments.push_back(std::make_shared<ValueSegment<ColumnDataType>>(std::move(output_segment_values)));
      }
    });
  }

  output_chunks.emplace_back(std::make_shared<Chunk>(std::move(segments)));
}

}  // namespace skyrise
