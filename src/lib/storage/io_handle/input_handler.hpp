#pragma once

#include <atomic>

#include "compiler/physical_query_plan/operator_proxy/import_options.hpp"
#include "operator/execution_context.hpp"
#include "storage/backend/s3_storage.hpp"
#include "storage/formats/abstract_chunk_reader.hpp"

namespace skyrise {

using LazyReaderConstructor = std::function<std::shared_ptr<AbstractChunkReader>()>;

/**
 * The input handler receives a number of objects to be loaded and optionally the required columns. For each object, the
 * input handler creates a chunk reader factory and provides the in-memory resident data for the chunk reader. This
 * class utilizes multiple threads at various points to hide I/O latency and optimize access to remote cloud storage.
 */
class InputHandler {
 public:
  std::shared_ptr<std::queue<LazyReaderConstructor>> CreateBufferedFormatReaders(
      const std::shared_ptr<const OperatorExecutionContext>& execution_context,
      const std::vector<ObjectReference>& object_references, const std::shared_ptr<AbstractChunkReaderFactory>& factory,
      const ImportFormat import_format, const std::optional<const std::vector<ColumnId>>& columns = std::nullopt);

  size_t GetBytesReadCount() const;

 private:
  /*
   * Projection push down on storage backend, e.g., S3 level. It determines the required byte ranges for the given
   * columns from the metadata of a given format (e.g., Parquet).
   *
   * It returns an ObjectBuffer with each range added and a ByteBuffer with the required capacity reserved for each.
   * Note that some of the ranges may already have their ByteBuffer filled: these do not need to be read again.
   * You only need to fill the ranges whose ByteBuffer has size 0.
   * (Example: for parquet files, the range corresponding to the footer will already be filled upon return, as reading
   * this is necessary for specifying the other byte ranges).
   */
  static std::optional<std::shared_ptr<ObjectBuffer>> PrecomputeByteRanges(
      const std::shared_ptr<ObjectReader>& object_reader, const ImportFormat import_format, const size_t object_size,
      const std::shared_ptr<AbstractChunkReaderFactory>& factory,
      const std::optional<const std::vector<ColumnId>>& columns, const std::optional<std::vector<int32_t>>& partitions);
  /*
   * Opens object readers concurrently. Uses producer sizes when available; otherwise retrieves sizes from storage.
   * References with an expected ETag still retrieve and validate the status. Returns each reader and its object size.
   */
  std::unordered_map<std::string, std::pair<size_t, const std::shared_ptr<ObjectReader>>> InitializeObjectReaders(
      const std::shared_ptr<const OperatorExecutionContext>& execution_context,
      const std::vector<ObjectReference>& object_references);
  /*
   * Creates a task that reads an object with multiple simultaneously running range requests.
   */
  void ReadObjectAsyncTask(const std::shared_ptr<ObjectReader>& object_reader, const ImportFormat import_format,
                           const size_t object_size, const ObjectReference& object_reference,
                           const std::shared_ptr<std::queue<LazyReaderConstructor>>& format_readers,
                           const std::shared_ptr<AbstractChunkReaderFactory>& factory,
                           const std::optional<const std::vector<ColumnId>>& columns,
                           const std::optional<std::vector<int32_t>>& partitions);
  /*
   * Creates a task that reads an object in a single request.
   */
  void ReadObjectSyncTask(const std::shared_ptr<ObjectReader>& object_reader, const size_t object_size,
                          const ObjectReference& object_reference,
                          const std::shared_ptr<std::queue<LazyReaderConstructor>>& format_readers,
                          const std::shared_ptr<AbstractChunkReaderFactory>& factory);

  std::mutex queue_mutex_;
  std::atomic<size_t> bytes_read_ = 0;
};

}  // namespace skyrise
