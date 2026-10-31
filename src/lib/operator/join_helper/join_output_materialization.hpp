#pragma once

#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

#include "storage/table/chunk.hpp"
#include "storage/table/table.hpp"
#include "types.hpp"

namespace skyrise {

// join_output_materialization — free-function helpers for emitting join output
// chunks from position lists and dangling-tuple bitmaps.
//
// The DIRECTION of this file (free functions, not member methods) is borrowed
// from Hyrise's join_helper/join_output_writing.{hpp,cpp}. The CONTENT diverges
// because Skyrise has no ReferenceSegment, no RowIDPosList, and no in-operator
// task scheduler at this layer; we materialize ValueSegments directly.
//
// When ReferenceSegment lands in storage, this file is the natural place to
// grow toward parity with Hyrise's helper.

// PositionLists is shared between concrete join operators and these helpers.
// Outer dimension: chunks of table_B (probe side). Inner pair:
//   .first  = RowId of the matched tuple in table_A
//   .second = ChunkOffset of the matched tuple within its table_B chunk.
using PositionLists = std::vector<std::vector<std::pair<RowId, ChunkOffset>>>;

// --- result-shape helpers ---

// Sum of inner-vector sizes across position_lists.
size_t ComputeResultRowCount(const PositionLists& position_lists);

// kInner/kSemi/kAnti* -> 1, kLeftOuter/kRightOuter -> 2, kFullOuter -> 3. Fail() otherwise.
int DetermineOutputChunkCount(JoinMode join_mode);

// --- match materialization ---

// Emits one chunk of matched tuples to output_chunks. Side-switch is explicit:
// table_A_matches_left == true means table_A is the left input.
//
// Pre-conditions:
//   - position_lists.size() == table_B->ChunkCount()
//   - For every (chunk_id, offset) pair in position_lists, chunk_id is a valid
//     ChunkId of table_A and offset is a valid ChunkOffset within the
//     corresponding chunk of table_B.
void MaterializePositionListMatches(const std::shared_ptr<const Table>& table_A,
                                    const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                    const PositionLists& position_lists, size_t result_column_count,
                                    size_t result_row_count, std::vector<std::shared_ptr<Chunk>>& output_chunks);

// --- dangling-tuple emission for outer joins ---

// Emit dangling rows from the LEFT logical input (so for left-outer / full-outer joins).
// Internally routes to dangling-of-A or dangling-of-B based on table_A_matches_left.
//
// Pre-conditions:
//   - dangling_tuples_table_A.size() == table_A->ChunkCount()
//   - dangling_tuples_table_B_offsets.size() == table_B->ChunkCount()
//   - dangling_tuples_table_A_count == count of `true` cells across the bitmap
//   - dangling_tuples_table_B_count == sum of inner-vector sizes
void MaterializeDanglingTuplesOfLeftTable(const std::shared_ptr<const Table>& table_A,
                                          const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                          const std::vector<std::vector<bool>>& dangling_tuples_table_A,
                                          size_t dangling_tuples_table_A_count,
                                          const std::vector<std::vector<ChunkOffset>>& dangling_tuples_table_B_offsets,
                                          size_t dangling_tuples_table_B_count, size_t result_column_count,
                                          std::vector<std::shared_ptr<Chunk>>& output_chunks);

// Emit dangling rows from the RIGHT logical input (so for right-outer / full-outer joins).
// Same parameter shape as MaterializeDanglingTuplesOfLeftTable.
void MaterializeDanglingTuplesOfRightTable(const std::shared_ptr<const Table>& table_A,
                                           const std::shared_ptr<const Table>& table_B, bool table_A_matches_left,
                                           const std::vector<std::vector<bool>>& dangling_tuples_table_A,
                                           size_t dangling_tuples_table_A_count,
                                           const std::vector<std::vector<ChunkOffset>>& dangling_tuples_table_B_offsets,
                                           size_t dangling_tuples_table_B_count, size_t result_column_count,
                                           std::vector<std::shared_ptr<Chunk>>& output_chunks);

// --- semi / anti join emission ---

// Emit left-input rows for a semi- or anti-join. Only the left columns are produced (semi/anti joins have no
// right-side output columns).
//
// `selected_left_bitmap[chunk][offset]` is true iff the corresponding left-input row is part of the output. Keeping
// the selection separate from a particular join mode allows the concrete operator to apply the different NULL
// semantics of semi joins and both anti-join modes before materialization.
//
// Pre-conditions:
//   - selected_left_bitmap.size() == left_table->ChunkCount()
//   - result_row_count == number of true cells across selected_left_bitmap
void MaterializeSemiOrAntiJoinOutput(const std::shared_ptr<const Table>& left_table,
                                     const std::vector<std::vector<bool>>& selected_left_bitmap,
                                     size_t result_row_count, std::vector<std::shared_ptr<Chunk>>& output_chunks);

}  // namespace skyrise
