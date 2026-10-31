#include "storage/io_handle/input_handler.hpp"

#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "configuration.hpp"
#include "scheduler/worker/fragment_scheduler.hpp"
#include "storage/backend/mock_storage.hpp"
#include "storage/formats/abstract_chunk_reader.hpp"
#include "storage/formats/mock_chunk_reader.hpp"
#include "types.hpp"

namespace skyrise {

namespace {

// Builds a MockStorage pre-populated with `count` objects, each containing
// `object_bytes` bytes of data. Returns the storage and the list of
// ObjectReferences that point into it.
std::pair<std::shared_ptr<MockStorage>, std::vector<ObjectReference>> BuildMockStorage(const size_t count,
                                                                                       const size_t object_bytes) {
  auto const storage = std::make_shared<MockStorage>();
  std::vector<ObjectReference> refs;
  refs.reserve(count);

  const std::string payload(object_bytes, 'x');
  for (size_t i = 0; i < count; ++i) {
    const std::string key = "obj" + std::to_string(i);
    auto writer = storage->OpenForWriting(key);
    writer->Write(payload.data(), payload.size());
    writer->Close();
    refs.emplace_back("MockStorage", key, /*etag=*/"");
  }
  return {storage, refs};
}

}  // namespace

// Uses a real FragmentScheduler + MockStorage, calling CreateBufferedFormatReaders
// against several small objects (< kS3ReadRequestSizeBytes so the sync path is
// exercised). After the call completes, GetBytesReadCount() must equal the sum of
// all object sizes.
//
// Note: whether tasks run truly concurrently depends on the number of worker threads
// the scheduler spins up in this test environment. The atomic fix is correct
// regardless; the test exercises the accumulator invariant.
TEST(InputHandlerTest, GetBytesReadCountEqualsSum) {
  const size_t k_num_objects = 7;
  // Each object is small enough (100 bytes) to take the sync path (<< 16 MB).
  const size_t k_object_bytes = 100;

  auto [mock_storage, refs] = BuildMockStorage(k_num_objects, k_object_bytes);

  auto scheduler = std::make_shared<FragmentScheduler>();
  auto const execution_context = std::make_shared<OperatorExecutionContext>(
      nullptr,
      [&mock_storage](const std::string& /*storage_name*/) -> std::shared_ptr<Storage> { return mock_storage; },
      [&scheduler] { return scheduler; });

  auto const factory = std::make_shared<FormatReaderFactory<MockChunkReader>>();

  InputHandler input_handler;
  input_handler.CreateBufferedFormatReaders(execution_context, refs, factory, ImportFormat::kParquet);

  EXPECT_EQ(input_handler.GetBytesReadCount(), k_num_objects * k_object_bytes);
}

// Two sequential calls must accumulate across both rounds.
TEST(InputHandlerTest, GetBytesReadCountAccumulatesAcrossCalls) {
  const size_t k_num_objects = 3;
  const size_t k_object_bytes = 50;

  auto [mock_storage, refs] = BuildMockStorage(k_num_objects, k_object_bytes);

  auto scheduler = std::make_shared<FragmentScheduler>();
  auto const execution_context = std::make_shared<OperatorExecutionContext>(
      nullptr,
      [&mock_storage](const std::string& /*storage_name*/) -> std::shared_ptr<Storage> { return mock_storage; },
      [&scheduler] { return scheduler; });

  auto const factory = std::make_shared<FormatReaderFactory<MockChunkReader>>();

  InputHandler input_handler;
  input_handler.CreateBufferedFormatReaders(execution_context, refs, factory, ImportFormat::kParquet);
  input_handler.CreateBufferedFormatReaders(execution_context, refs, factory, ImportFormat::kParquet);

  EXPECT_EQ(input_handler.GetBytesReadCount(), 2 * k_num_objects * k_object_bytes);
}

// Plan 3: Async path exercises (objects larger than kS3ReadRequestSizeBytes).
// For kCsv and kOrc, PrecomputeByteRanges returns nullopt so ReadObjectAsyncTask
// falls back to ReadObjectSyncTask. Bytes-read accumulator must equal total size.

TEST(InputHandlerTest, AsyncPathFallsBackToSyncForCsv) {
  // Object size must be > kS3ReadRequestSizeBytes to trigger the async dispatch branch.
  const size_t k_object_bytes = static_cast<size_t>(kS3ReadRequestSizeBytes) + 1;

  auto [mock_storage, refs] = BuildMockStorage(1, k_object_bytes);

  auto scheduler = std::make_shared<FragmentScheduler>();
  auto const execution_context = std::make_shared<OperatorExecutionContext>(
      nullptr,
      [&mock_storage](const std::string& /*storage_name*/) -> std::shared_ptr<Storage> { return mock_storage; },
      [&scheduler] { return scheduler; });

  auto const factory = std::make_shared<FormatReaderFactory<MockChunkReader>>();

  InputHandler input_handler;
  input_handler.CreateBufferedFormatReaders(execution_context, refs, factory, ImportFormat::kCsv);

  // CSV has no range-based read; full object bytes should be read.
  EXPECT_EQ(input_handler.GetBytesReadCount(), k_object_bytes);
}

TEST(InputHandlerTest, AsyncPathFallsBackToSyncForOrc) {
  const size_t k_object_bytes = static_cast<size_t>(kS3ReadRequestSizeBytes) + 1;

  auto [mock_storage, refs] = BuildMockStorage(1, k_object_bytes);

  auto scheduler = std::make_shared<FragmentScheduler>();
  auto const execution_context = std::make_shared<OperatorExecutionContext>(
      nullptr,
      [&mock_storage](const std::string& /*storage_name*/) -> std::shared_ptr<Storage> { return mock_storage; },
      [&scheduler] { return scheduler; });

  auto const factory = std::make_shared<FormatReaderFactory<MockChunkReader>>();

  InputHandler input_handler;
  input_handler.CreateBufferedFormatReaders(execution_context, refs, factory, ImportFormat::kOrc);

  EXPECT_EQ(input_handler.GetBytesReadCount(), k_object_bytes);
}

}  // namespace skyrise
