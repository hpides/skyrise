#include "limit_operator.hpp"

#include <utility>

#include "expression/evaluation/expression_evaluator.hpp"
#include "storage/table/value_segment.hpp"

using namespace std::string_literals;  // NOLINT

namespace {

const std::string kName = "Limit";

}  // namespace

namespace skyrise {

LimitOperator::LimitOperator(std::shared_ptr<const AbstractOperator> input_operator,
                             std::shared_ptr<AbstractExpression> row_count)
    : AbstractOperator(OperatorType::kLimit, std::move(input_operator)), row_count_(std::move(row_count)) {}

const std::shared_ptr<AbstractExpression>& LimitOperator::RowCount() const { return row_count_; }

const std::string& LimitOperator::Name() const { return kName; }

std::shared_ptr<const Table> LimitOperator::OnExecute(const std::shared_ptr<OperatorExecutionContext>& /*context*/) {
  const std::shared_ptr<const Table>& input_table = LeftInputTable();

  auto const row_count_evaluator = std::make_shared<ExpressionEvaluator>();
  // The row-count literal may be produced as either a 32-bit (kInt) or 64-bit (kLong) integer depending on the caller
  // (e.g. TPC-H generators emit Value_(int32_t{...})). ExpressionEvaluator matches the requested type against the
  // AllTypeVariant's active alternative exactly, so requesting int64_t for an int32_t literal aborts with
  // "Cannot evaluate ValueExpression to requested type Result." Evaluate at the literal's own width and widen.
  int64_t row_count_value = 0;
  bool row_count_is_null = true;
  switch (row_count_->GetDataType()) {
    case DataType::kInt: {
      const auto result = row_count_evaluator->EvaluateExpressionToResult<int32_t>(*row_count_);
      row_count_is_null = result->IsNull(0);
      row_count_value = result->GetValues()[0];
      break;
    }
    case DataType::kLong: {
      const auto result = row_count_evaluator->EvaluateExpressionToResult<int64_t>(*row_count_);
      row_count_is_null = result->IsNull(0);
      row_count_value = result->GetValues()[0];
      break;
    }
    default:
      Fail("Limit row count must be an integer expression.");
  }

  Assert(!row_count_is_null, "The row count cannot be null.");
  Assert(row_count_value >= 0, "The row count cannot be negative.");

  auto row_count_int = static_cast<size_t>(row_count_value);

  std::vector<std::shared_ptr<Chunk>> output_chunks;
  output_chunks.reserve(std::min(static_cast<size_t>(input_table->ChunkCount()), row_count_int));

  for (ChunkId chunk_id = 0; chunk_id < input_table->ChunkCount(); ++chunk_id) {
    const auto input_chunk = input_table->GetChunk(chunk_id);
    const size_t chunk_size = input_chunk->Size();

    if (row_count_int >= chunk_size) {
      // CASE 1: Keep the entire chunk
      // We can share the pointer because we aren't modifying it.
      // const_pointer_cast is needed because the output table expects mutable chunks
      output_chunks.push_back(std::const_pointer_cast<Chunk>(input_chunk));
      row_count_int -= chunk_size;
    } else {
      // CASE 2: Slice the final chunk (keep first 'rows_to_keep' rows)
      Segments output_segments;

      for (ColumnId column_id{0}; column_id < input_table->GetColumnCount(); ++column_id) {
        ResolveDataType(input_table->ColumnDataType(column_id), [&](const auto& resolved_data_type) {
          using DataType = std::decay_t<decltype(resolved_data_type)>;

          std::vector<DataType> segment_values;
          std::vector<bool> segment_nulls;  // 1. Create a null vector
          segment_values.reserve(row_count_int);
          segment_nulls.reserve(row_count_int);

          const auto input_segment = input_chunk->GetSegment(column_id);

          for (ChunkOffset i = 0; i < row_count_int; ++i) {
            auto value = (*input_segment)[i];

            // 2. Check for NULL before access
            if (VariantIsNull(value)) {
              segment_values.push_back(DataType{});  // Default construct (value ignored)
              segment_nulls.push_back(true);         // Mark as NULL
            } else {
              segment_values.push_back(std::get<DataType>(value));
              segment_nulls.push_back(false);
            }
          }

          // 3. Pass both vectors to the constructor to preserve nullability
          output_segments.push_back(
              std::make_shared<ValueSegment<DataType>>(std::move(segment_values), std::move(segment_nulls)));
        });
      }

      output_chunks.push_back(std::make_shared<Chunk>(output_segments));
      row_count_int = 0;
      break;
    }
  }

  return std::make_shared<Table>(input_table->ColumnDefinitions(), std::move(output_chunks));
}

}  // namespace skyrise
