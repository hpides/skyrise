#include "import_operator.hpp"

#include "scheduler/worker/generic_task.hpp"
#include "storage/backend/abstract_storage.hpp"
#include "storage/io_handle/input_handler.hpp"
#include "storage/table/table.hpp"

namespace {

const std::string kName = "Import";

}  // namespace

namespace skyrise {

ImportOperator::ImportOperator(const std::vector<ObjectReference>& object_references,
                               const std::vector<ColumnId>& column_ids,
                               const std::shared_ptr<AbstractChunkReaderFactory>& factory,
                               const ImportFormat import_format)
    : AbstractOperator(OperatorType::kImport),
      object_references_(object_references),
      column_ids_(column_ids),
      factory_(factory),
      import_format_(import_format) {}

std::shared_ptr<const TableColumnDefinitions> ImportOperator::ExtractSchema(
    const std::shared_ptr<const skyrise::TableColumnDefinitions>& reader_schema) {
  Assert(reader_schema != nullptr, "The ChunkReader does not provide any table column information.");

  const size_t reader_schema_size = reader_schema->size();
  const size_t included_column_ids_size = column_ids_.size();
  Assert(!column_ids_.empty() && reader_schema_size >= included_column_ids_size,
         "The number of ColumnIds is empty or exceeds the amount of columns within a table.");

  if (included_column_ids_size == reader_schema_size) {
    return reader_schema;
  }

  TableColumnDefinitions schema;
  schema.reserve(included_column_ids_size);
  for (const auto& column_id : column_ids_) {
    schema.push_back((*reader_schema)[column_id]);
  }

  return std::make_shared<TableColumnDefinitions>(schema);
}

std::shared_ptr<Chunk> ImportOperator::GetNextChunk(const std::shared_ptr<AbstractChunkReader>& reader) {
  if (!reader->HasNext()) {
    return nullptr;
  }

  std::shared_ptr<Chunk> reader_chunk = reader->Next();
  if (reader_chunk == nullptr || reader_chunk->GetColumnCount() == column_ids_.size()) {
    return reader_chunk;
  } else {
    Segments segments;
    segments.reserve(column_ids_.size());

    for (const auto& column_id : column_ids_) {
      segments.push_back(reader_chunk->GetSegment(column_id));
    }
    return std::make_shared<Chunk>(segments);
  }
}

std::shared_ptr<const Table> ImportOperator::OnExecute(
    const std::shared_ptr<OperatorExecutionContext>& operator_execution_context) {
  // Create one reader factory per object. The data for the reader will already be available in-memory.
  AWS_LOGSTREAM_INFO(kWorkerTag.c_str(), "Executing import operator for "
                                             << object_references_[0].bucket_name << " "
                                             << object_references_[0].identifier << " for #partitions: "
                                             << object_references_[0].partitions.value_or(std::vector<int>({})).size());

  const auto input_handler = std::make_shared<InputHandler>();
  const auto reader_factories = input_handler->CreateBufferedFormatReaders(
      operator_execution_context, object_references_, factory_, import_format_, column_ids_);

  std::shared_ptr<const skyrise::TableColumnDefinitions> loaded_table_schema;
  std::shared_ptr<const skyrise::TableColumnDefinitions> base_table_schema;

  std::vector<std::shared_ptr<AbstractTask>> reader_jobs;
  reader_jobs.reserve(reader_factories->size());

  std::vector<std::shared_ptr<Chunk>> chunks;
  chunks.reserve(object_references_.size());
  std::mutex chunk_store_mutex;

  while (!reader_factories->empty()) {
    auto reader_constructor = std::move(reader_factories->front());
    reader_factories->pop();

    if (!base_table_schema) {
      auto reader = reader_constructor();
      Assert(!reader->HasError(), reader->GetError().GetMessage());
      base_table_schema = reader->GetSchema();
      loaded_table_schema = ExtractSchema(base_table_schema);
      reader_constructor = [reader = std::move(reader)] mutable { return std::move(reader); };
    }

    // Construct decoders only for running tasks. Retaining a decoder for every object multiplies their temporary
    // memory by the partition count. Release the constructor's input buffer once the reader owns it.
    auto const reader_job = [this, reader_constructor = std::move(reader_constructor), &base_table_schema,
                             &chunk_store_mutex, &chunks] mutable {
      const auto reader = reader_constructor();
      reader_constructor = {};
      Assert(!reader->HasError(), reader->GetError().GetMessage());
      const auto& reader_schema = reader->GetSchema();
      Assert(reader_schema != nullptr, "The ChunkReader does not provide any table column information.");
      Assert(*base_table_schema == *reader_schema, "Schema does not match between partitions.");

      std::shared_ptr<Chunk> chunk;

      while ((chunk = GetNextChunk(reader)) != nullptr) {
        Assert(!reader->HasError(), reader->GetError().GetMessage());
        const std::scoped_lock<std::mutex> lock(chunk_store_mutex);
        chunks.push_back(std::move(chunk));
      }

      Assert(!reader->HasError(), reader->GetError().GetMessage());
    };

    reader_jobs.push_back(std::make_shared<GenericTask>(reader_job));
  }

  operator_execution_context->GetScheduler()->ScheduleAndWaitForTasks(reader_jobs);

  bytes_consumed_ = input_handler->GetBytesReadCount();

  return std::make_shared<Table>(*loaded_table_schema, std::move(chunks));
}

const std::string& ImportOperator::Name() const { return kName; }

size_t ImportOperator::BytesConsumed() const { return bytes_consumed_; }

}  // namespace skyrise
