/**
 * Taken and modified from our sister project Hyrise (https://github.com/hyrise/hyrise)
 */
#pragma once

#include <memory>
#include <string>
#include <vector>

#include "abstract_operator.hpp"
#include "all_type_variant.hpp"
#include "storage/table/value_segment.hpp"
#include "types.hpp"

namespace skyrise {

/**
 * Sorts a table by one or multiple columns.
 */
class SortOperator : public AbstractOperator {
 public:
  SortOperator(std::shared_ptr<const AbstractOperator> input_operator,
               const std::vector<SortColumnDefinition>& sort_definitions);

  const std::vector<SortColumnDefinition>& SortDefinitions() const;

  const std::string& Name() const override;

 protected:
  std::shared_ptr<const Table> OnExecute(
      const std::shared_ptr<OperatorExecutionContext>& operator_execution_context = nullptr) override;

 public:
  /**
   * Given an unsorted_table and a position_list defining the output order, this materializes all columns in the table.
   */
  static std::shared_ptr<Table> MaterializeOutputTable(const std::shared_ptr<const Table>& unsorted_table,
                                                       const RowIdPositionList& position_list,
                                                       const std::shared_ptr<FragmentScheduler>& fragment_scheduler,
                                                       bool single_chunk = false);

  template <typename SortColumnDataType>
  class SortImplementation {
   public:
    using RowIdValuePair = std::pair<RowId, SortColumnDataType>;

    SortImplementation(std::shared_ptr<const Table> input_table, const ColumnId column_id,
                       const SortMode sort_mode = SortMode::kAscending)
        : input_table_(std::move(input_table)), column_id_(column_id), sort_mode_(sort_mode) {
      const size_t row_count = input_table_->RowCount();
      row_id_value_pairs_.reserve(row_count);
      null_value_rows_.reserve(row_count);
    }

    // Sorts input_table_, potentially taking the pre-existing order of previously_sorted_position_list into account.
    // Returns a RowIdPositionList, which can be used for either an input to the next call of sort or for materializing
    // the output table.
    RowIdPositionList Sort(const RowIdPositionList& previously_sorted_position_list) {
      // (1) Prepare Sort: Creating RowId-Value-Structure.
      MaterializeSortColumn(previously_sorted_position_list);

      // (2) After we got our ValueRowId Map we sort the map by the value of the pair.
      const auto sort_with_comparator = [&](auto comparator) {
        std::stable_sort(
            row_id_value_pairs_.begin(), row_id_value_pairs_.end(),
            [&comparator](const RowIdValuePair& a, const RowIdValuePair& b) { return comparator(a.second, b.second); });
      };
      if (sort_mode_ == SortMode::kAscending) {
        sort_with_comparator(std::less<>());
      } else {
        sort_with_comparator(std::greater<>());
      }

      // (3) Insert null rows in front of all non-NULL rows.
      if (!null_value_rows_.empty()) {
        row_id_value_pairs_.insert(row_id_value_pairs_.begin(), null_value_rows_.begin(), null_value_rows_.end());
      }

      RowIdPositionList position_list;
      position_list.reserve(row_id_value_pairs_.size());
      for (const auto& [row_id, _] : row_id_value_pairs_) {
        position_list.push_back(row_id);
      }

      return position_list;
    }

   protected:
    /**
     * Completely materializes the sort column to create a vector of RowId-Value pairs.
     */
    void MaterializeSortColumn(const RowIdPositionList& previously_sorted_position_list) {
      // If there was no RowIdPositionList passed, this is the first sorting run, and we simply fill our values and
      // nulls data structures from our input table. Otherwise, we will materialize according to the PosList which is
      // the result of the last run.
      if (!previously_sorted_position_list.empty()) {
        MaterializeColumnFromPositionList(previously_sorted_position_list);
      } else {
        for (ChunkId chunk_id = 0; chunk_id < input_table_->ChunkCount(); ++chunk_id) {
          const std::shared_ptr<AbstractSegment> abstract_segment =
              input_table_->GetChunk(chunk_id)->GetSegment(column_id_);

          // Fast path: access the typed ValueSegment directly to avoid per-row AllTypeVariant construction and
          // boost::get. Falls back to the generic AllTypeVariant path for non-ValueSegment encodings.
          const auto typed_segment =
              std::dynamic_pointer_cast<const ValueSegment<SortColumnDataType>>(abstract_segment);

          if (typed_segment) {
            const auto& typed_values = typed_segment->Values();
            // Gate NULL detection on the SEGMENT's own nullability, not the table-level ColumnIsNullable: a
            // table-nullable column may hold a value-only ValueSegment (IsNullable()==false, no null vector) produced
            // by upstream Projection/Filter/Partition operators. NullValues() dereferences the null-vector optional
            // unconditionally, so gating on the table flag would be UB on such a segment. The short-circuit here
            // mirrors ValueSegment::operator[] (the slow path) and MaterializeColumnFromPositionList.
            for (ChunkOffset chunk_offset = 0; chunk_offset < static_cast<ChunkOffset>(typed_values.size());
                 ++chunk_offset) {
              if (typed_segment->IsNullable() && typed_segment->NullValues()[chunk_offset]) {
                null_value_rows_.emplace_back(RowId{.chunk_id = chunk_id, .chunk_offset = chunk_offset},
                                              SortColumnDataType());
              } else {
                row_id_value_pairs_.emplace_back(RowId{.chunk_id = chunk_id, .chunk_offset = chunk_offset},
                                                 typed_values[chunk_offset]);
              }
            }
          } else {
            for (ChunkOffset chunk_offset = 0; chunk_offset < abstract_segment->Size(); ++chunk_offset) {
              const AllTypeVariant value = (*abstract_segment)[chunk_offset];

              if (VariantIsNull(value)) {
                null_value_rows_.emplace_back(RowId{.chunk_id = chunk_id, .chunk_offset = chunk_offset},
                                              SortColumnDataType());
              } else {
                row_id_value_pairs_.emplace_back(RowId{.chunk_id = chunk_id, .chunk_offset = chunk_offset},
                                                 std::get<SortColumnDataType>(value));
              }
            }
          }
        }
      }
    }

    void MaterializeColumnFromPositionList(const RowIdPositionList& position_list) {
      // Cache typed segments per chunk to avoid repeated dynamic_pointer_cast and per-row AllTypeVariant overhead.
      std::vector<const ValueSegment<SortColumnDataType>*> typed_segments(input_table_->ChunkCount(), nullptr);
      for (ChunkId chunk_id = 0; chunk_id < input_table_->ChunkCount(); ++chunk_id) {
        const auto segment = input_table_->GetChunk(chunk_id)->GetSegment(column_id_);
        const auto typed = std::dynamic_pointer_cast<const ValueSegment<SortColumnDataType>>(segment);
        if (typed) {
          typed_segments[chunk_id] = typed.get();
        }
      }

      for (const auto& row_id : position_list) {
        const auto [chunk_id, chunk_offset] = row_id;

        if (const auto* typed_seg = typed_segments[chunk_id]) {
          const auto& values = typed_seg->Values();
          if (typed_seg->IsNullable() && typed_seg->NullValues()[chunk_offset]) {
            null_value_rows_.emplace_back(row_id, SortColumnDataType());
          } else {
            row_id_value_pairs_.emplace_back(row_id, values[chunk_offset]);
          }
        } else {
          const std::shared_ptr<AbstractSegment> segment = input_table_->GetChunk(chunk_id)->GetSegment(column_id_);
          const AllTypeVariant value = (*segment)[chunk_offset];

          if (VariantIsNull(value)) {
            null_value_rows_.emplace_back(row_id, SortColumnDataType());
          } else {
            row_id_value_pairs_.emplace_back(row_id, std::get<SortColumnDataType>(value));
          }
        }
      }
    }

    const std::shared_ptr<const Table> input_table_;

    // Column to sort by.
    const ColumnId column_id_;
    const SortMode sort_mode_;

    std::vector<RowIdValuePair> row_id_value_pairs_;

    // Stored as RowIdValuePair for better type compatibility with row_id_value_pairs_ even if the null value is unused.
    std::vector<RowIdValuePair> null_value_rows_;
  };

 protected:
  const std::vector<SortColumnDefinition> sort_definitions_;
};

}  // namespace skyrise
