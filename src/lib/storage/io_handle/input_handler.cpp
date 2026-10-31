#include "input_handler.hpp"

#include <algorithm>
#include <numeric>
#include <utility>

#include "configuration.hpp"
#include "scheduler/worker/generic_task.hpp"
#include "storage/formats/parquet_metadata.hpp"
#include "storage/formats/parquet_metadata_reader.hpp"
#include "storage/formats/parquet_reader.hpp"

namespace skyrise {

std::shared_ptr<std::queue<LazyReaderConstructor>> InputHandler::CreateBufferedFormatReaders(
    const std::shared_ptr<const OperatorExecutionContext>& execution_context,
    const std::vector<ObjectReference>& object_references, const std::shared_ptr<AbstractChunkReaderFactory>& factory,
    const ImportFormat import_format, const std::optional<const std::vector<ColumnId>>& columns) {
  auto format_readers = std::make_shared<std::queue<LazyReaderConstructor>>();
  std::vector<std::shared_ptr<AbstractTask>> get_object_tasks;
  get_object_tasks.reserve(object_references.size());

  const auto object_readers = InitializeObjectReaders(execution_context, object_references);

  for (const auto& object_reference : object_references) {
    const auto [object_size, object_reader] = object_readers.find(object_reference.identifier)->second;
    auto object_factory = factory;
    auto partitions = object_reference.partitions;
    bool has_producer_metadata = false;
    if (import_format == ImportFormat::kParquet && !object_reference.parquet_metadata.empty()) {
      const auto parquet_factory = std::dynamic_pointer_cast<FormatReaderFactory<ParquetFormatReader>>(factory);
      if (parquet_factory && parquet_factory->Configuration().row_group_ids == partitions) {
        auto options = parquet_factory->Configuration();
        options.file_metadata = DeserializeParquetMetadata(object_reference.parquet_metadata);
        if (partitions.has_value()) {
          Assert(std::cmp_equal(options.file_metadata->num_row_groups(), partitions->size()),
                 "Producer metadata does not match the requested row groups.");
          std::iota(partitions->begin(), partitions->end(), 0);
          options.row_group_ids = partitions;
        }
        object_factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
        has_producer_metadata = true;
      }
    }

    // Small objects are read in a single request, unless specific partitions (row groups) were requested: then only
    // those are read, whatever the object size. Reading small objects whole made every consumer of a partitioned
    // intermediate result fetch the entire upstream output (each worker read all objects in full, see TPC-H Q9).
    if (object_size < kS3ReadRequestSizeBytes && !partitions.has_value() && !has_producer_metadata) {
      // Create a task to read the object in a single request.
      get_object_tasks.push_back(std::make_shared<GenericTask>(
          [object_reader, object_size, object_reference, format_readers, object_factory, this] {
            ReadObjectSyncTask(object_reader, object_size, object_reference, format_readers, object_factory);
          }));
    } else {
      // Create a task to read the object async.
      get_object_tasks.push_back(
          std::make_shared<GenericTask>([object_reader, import_format, object_size, object_reference, format_readers,
                                         object_factory, columns, partitions, this] {
            ReadObjectAsyncTask(object_reader, import_format, object_size, object_reference, format_readers,
                                object_factory, columns, partitions);
          }));
    }
  }

  execution_context->GetScheduler()->ScheduleAndWaitForTasks(get_object_tasks);

  return format_readers;
}

size_t InputHandler::GetBytesReadCount() const { return bytes_read_.load(std::memory_order_relaxed); }

std::optional<std::shared_ptr<ObjectBuffer>> InputHandler::PrecomputeByteRanges(
    const std::shared_ptr<ObjectReader>& object_reader, const ImportFormat import_format, const size_t object_size,
    const std::shared_ptr<AbstractChunkReaderFactory>& factory,
    const std::optional<const std::vector<ColumnId>>& columns, const std::optional<std::vector<int32_t>>& partitions) {
  switch (import_format) {
    case ImportFormat::kCsv:
    case ImportFormat::kOrc: {
      // TODO(tobodner): Provide an implementation for projection pushdown in ORC formatted files.
      return std::nullopt;
    }
    case ImportFormat::kParquet: {
      const auto parquet_factory = std::dynamic_pointer_cast<FormatReaderFactory<ParquetFormatReader>>(factory);
      if (!parquet_factory) {
        // A custom factory may read different columns or row groups, so its byte requirements are unknown.
        return std::nullopt;
      }
      auto options = parquet_factory->Configuration();
      if (partitions.has_value() && options.row_group_ids != partitions) {
        // Fetching just the object's partitions is unsafe if the configured scanner reads another selection.
        return std::nullopt;
      }
      if (options.include_columns.has_value() && columns.has_value()) {
        for (const ColumnId column : *columns) {
          if (std::ranges::find(*options.include_columns, column) == options.include_columns->end()) {
            options.include_columns->push_back(column);
          }
        }
      }

      return ParquetFormatMetadataReader::CalculatePageOffsets(object_reader, object_size, options);
    }
    default: {
      return std::nullopt;
    }
  }
}

void InputHandler::ReadObjectAsyncTask(const std::shared_ptr<ObjectReader>& object_reader,
                                       const ImportFormat import_format, const size_t object_size,
                                       const ObjectReference& object_reference,
                                       const std::shared_ptr<std::queue<LazyReaderConstructor>>& format_readers,
                                       const std::shared_ptr<AbstractChunkReaderFactory>& factory,
                                       const std::optional<const std::vector<ColumnId>>& columns,
                                       const std::optional<std::vector<int32_t>>& partitions) {
  const auto object_buffer =
      PrecomputeByteRanges(object_reader, import_format, object_size, factory, columns, partitions);

  if (!object_buffer.has_value()) {
    ReadObjectSyncTask(object_reader, object_size, object_reference, format_readers, factory);
    return;
  }

  // TODO(tobodner): Add instrumentation for throughput measurements.
  size_t read_size = 0;
  for (const auto& range : object_buffer.value()->GetOrderedRangesView()) {
    read_size += (range.second - range.first);
  }
  AWS_LOGSTREAM_INFO("OPERATOR_BYTES_CONSUMED", read_size);
  bytes_read_.fetch_add(read_size, std::memory_order_relaxed);

  const auto result = object_reader->ReadObjectAsync(object_buffer.value());
  Assert(!result.IsError(), "Error while loading object " + object_reference.identifier);

  std::scoped_lock const lock_guard(queue_mutex_);
  format_readers->emplace([factory, object_buffer, object_size, object_reference] {
    return factory->Get(object_buffer.value(), object_size);
  });
}

void InputHandler::ReadObjectSyncTask(const std::shared_ptr<ObjectReader>& object_reader, const size_t object_size,
                                      const ObjectReference& object_reference,
                                      const std::shared_ptr<std::queue<LazyReaderConstructor>>& format_readers,
                                      const std::shared_ptr<AbstractChunkReaderFactory>& factory) {
  const auto byte_buffer = std::make_shared<ByteBuffer>(object_size);
  const auto object_buffer = std::make_shared<ObjectBuffer>();
  object_buffer->AddBuffer({{0, object_size}, byte_buffer});
  const auto result = object_reader->Read(0, ObjectReader::kLastByteInFile, byte_buffer.get());
  Assert(!result.IsError(), "Error while loading object " + object_reference.identifier);

  // TODO(tobodner): Add instrumentation for throughput measurements.
  AWS_LOGSTREAM_INFO("OPERATOR_BYTES_CONSUMED", object_size);
  bytes_read_.fetch_add(object_size, std::memory_order_relaxed);
  std::scoped_lock const lock_guard(queue_mutex_);
  format_readers->emplace(
      [factory, object_buffer, object_size, object_reference] { return factory->Get(object_buffer, object_size); });
}

std::unordered_map<std::string, std::pair<size_t, const std::shared_ptr<ObjectReader>>>
InputHandler::InitializeObjectReaders(const std::shared_ptr<const OperatorExecutionContext>& execution_context,
                                      const std::vector<ObjectReference>& object_references) {
  std::vector<std::shared_ptr<AbstractTask>> get_object_size_tasks;
  get_object_size_tasks.reserve(object_references.size());
  std::unordered_map<std::string, std::pair<size_t, const std::shared_ptr<ObjectReader>>> size_and_reader_map;
  size_and_reader_map.reserve(object_references.size());

  for (const auto& object_reference : object_references) {
    AWS_LOGSTREAM_INFO("input_handler",
                       "Trying to read " << object_reference.bucket_name << " " << object_reference.identifier);
    get_object_size_tasks.push_back(
        std::make_shared<GenericTask>([&size_and_reader_map, &execution_context, &object_reference, this] {
          const std::shared_ptr<ObjectReader> object_reader =
              execution_context->GetStorage(object_reference.bucket_name)->OpenForReading(object_reference.identifier);
          AWS_LOGSTREAM_INFO("input_handler", "Object reader  " << object_reader);

          size_t object_size = 0;
          const std::string& expected_etag = object_reference.etag;
          if (object_reference.size_bytes.has_value() && expected_etag.empty()) {
            object_size = *object_reference.size_bytes;
          } else {
            const auto& status = object_reader->GetStatus();
            Assert(!status.GetError().IsError(), status.GetError().GetMessage());
            if (!expected_etag.empty()) {
              Assert(status.GetChecksum() == expected_etag,
                     "The Etag does not match for object " + object_reference.identifier + ".");
            }
            object_size = status.GetSize();
          }
          AWS_LOGSTREAM_INFO("input_handler", "Object size " << object_size);

          const std::scoped_lock<std::mutex> lock_guard(queue_mutex_);
          size_and_reader_map.insert({object_reference.identifier, {object_size, object_reader}});
        }));
  }

  execution_context->GetScheduler()->ScheduleAndWaitForTasks(get_object_size_tasks);

  return size_and_reader_map;
}

}  // namespace skyrise
