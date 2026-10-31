#include <atomic>

#include <gtest/gtest.h>

#include "compiler/physical_query_plan/pqp_pipeline.hpp"
#include "function/worker_invocation.hpp"
#include "operator/export_operator.hpp"
#include "operator/table_wrapper.hpp"
#include "scheduler/coordinator/mock_executor.hpp"
#include "scheduler/coordinator/pqp_pipeline_scheduler.hpp"
#include "scheduler/worker/fragment_scheduler.hpp"
#include "storage/backend/mock_storage.hpp"
#include "storage/formats/parquet_metadata.hpp"
#include "storage/formats/parquet_reader.hpp"
#include "storage/io_handle/input_handler.hpp"
#include "storage/table/value_segment.hpp"
#include "testing/aws_test.hpp"

namespace skyrise {
namespace {

struct ReadCounts {
  std::atomic_size_t statuses{0};
  std::atomic_size_t tails{0};
  std::atomic_size_t bytes{0};
};

class CountingReader : public ObjectReader {
 public:
  CountingReader(std::unique_ptr<ObjectReader> reader, std::shared_ptr<ReadCounts> counts)
      : reader_(std::move(reader)), counts_(std::move(counts)) {}

  StorageError Read(size_t first, size_t last, ByteBuffer* buffer) override {
    auto error = reader_->Read(first, last, buffer);
    counts_->bytes += buffer->Size();
    return error;
  }
  StorageError ReadTail(size_t size, ByteBuffer* buffer) override {
    ++counts_->tails;
    return ObjectReader::ReadTail(size, buffer);
  }
  const ObjectStatus& GetStatus() override {
    ++counts_->statuses;
    return reader_->GetStatus();
  }
  StorageError Close() override { return reader_->Close(); }

 private:
  std::unique_ptr<ObjectReader> reader_;
  std::shared_ptr<ReadCounts> counts_;
};

class CountingStorage : public MockStorage {
 public:
  std::unique_ptr<ObjectReader> OpenForReading(const std::string& identifier) override {
    return std::make_unique<CountingReader>(MockStorage::OpenForReading(identifier), counts);
  }
  const std::shared_ptr<ReadCounts> counts = std::make_shared<ReadCounts>();
};

}  // namespace

class ParquetProducerMetadataTest : public ::testing::Test {
 protected:
  static constexpr size_t kRows = 20000;

  void SetUp() override {
    storage_ = std::make_shared<CountingStorage>();
    scheduler_ = std::make_shared<FragmentScheduler>();
    context_ = std::make_shared<OperatorExecutionContext>(
        nullptr, [this](const std::string&) { return storage_; }, [this] { return scheduler_; });

    std::vector<std::shared_ptr<Chunk>> chunks;
    for (int32_t group = 0; group < 4; ++group) {
      const size_t rows = group % 2 == 1 ? kRows : 0;
      std::vector<int32_t> keys(rows);
      std::vector<int32_t> values(rows);
      std::vector<bool> nulls(rows);
      for (size_t row = 0; row < rows; ++row) {
        keys[row] = static_cast<int32_t>((group * kRows) + row);
        values[row] = static_cast<int32_t>(row);
        nulls[row] = row % 7 == 0;
      }
      chunks.push_back(std::make_shared<Chunk>(Segments{
          std::make_shared<ValueSegment<int32_t>>(std::move(keys)),
          std::make_shared<ValueSegment<int32_t>>(std::move(values), std::move(nulls)),
      }));
    }
    const TableColumnDefinitions schema = {{"key", DataType::kInt, false}, {"value", DataType::kInt, true}};
    const auto input = std::make_shared<TableWrapper>(std::make_shared<Table>(schema, std::move(chunks)));
    input->Execute(context_);
    ExportOperator exporter(input, producer_.bucket_name, producer_.identifier, FileFormat::kParquet, false);
    exporter.Execute(context_);
    producer_.parquet_metadata = exporter.GetParquetMetadata();
    producer_.size_bytes = exporter.GetBytesWritten();
    ASSERT_FALSE(producer_.parquet_metadata.empty());
    ASSERT_EQ(DeserializeParquetMetadata(producer_.parquet_metadata)->num_row_groups(), 4);
  }

  ObjectReference ConsumerObject(const std::optional<std::vector<int32_t>>& partitions) {
    ObjectReference input(producer_.bucket_name, producer_.identifier, "", partitions);
    const auto import = ImportOperatorProxy::Make(std::vector<ObjectReference>{input}, std::vector<ColumnId>{0, 1});
    PqpPipeline pipeline("consumer", ExportOperatorProxy::Dummy(import));
    pipeline.AddFragmentDefinition(
        {{{import->Identity(), {input}}}, ObjectReference("bucket", "result/out.csv"), FileFormat::kCsv});
    // Exercise both worker completion serialization and the compact fragment serialization used for invocations.
    pipeline.SetInputObjectMetadata({{producer_.S3Uri(), ObjectReference::FromJson(producer_.ToJson().View())}});
    const auto& fragment = pipeline.FragmentDefinitions().front();
    const auto restored = PipelineFragmentDefinition::FromJson(fragment.ToJson().View());
    EXPECT_EQ(restored, fragment);
    return restored.identity_to_objects.at(import->Identity()).front();
  }

  std::vector<std::pair<int32_t, std::optional<int32_t>>> Read(const ObjectReference& object, const bool project,
                                                               const bool predicate) {
    ParquetFormatReaderOptions options;
    options.row_group_ids = object.partitions;
    if (project) {
      options.include_columns = std::vector<ColumnId>{0};
    }
    if (predicate) {
      options.arrow_expression =
          arrow::compute::greater(arrow::compute::field_ref("value"), arrow::compute::literal(10000));
    }
    const auto factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
    InputHandler handler;
    const auto readers = handler.CreateBufferedFormatReaders(context_, {object}, factory, ImportFormat::kParquet);
    EXPECT_EQ(readers->size(), 1u);
    const auto reader = readers->front()();
    EXPECT_FALSE(reader->HasError()) << reader->GetError().GetMessage();
    std::vector<std::pair<int32_t, std::optional<int32_t>>> rows;
    while (reader->HasNext()) {
      const auto chunk = reader->Next();
      EXPECT_EQ(chunk->GetColumnCount(), project ? 1u : 2u);
      const auto segment = std::static_pointer_cast<ValueSegment<int32_t>>(chunk->GetSegment(0));
      for (ChunkOffset row = 0; row < chunk->Size(); ++row) {
        std::optional<int32_t> value;
        if (!project) {
          value = std::static_pointer_cast<ValueSegment<int32_t>>(chunk->GetSegment(1))->GetTypedValue(row);
          const auto expected_value = segment->GetTypedValue(row).value() % kRows;
          EXPECT_EQ(value.has_value(), expected_value % 7 != 0);
          if (value) {
            EXPECT_EQ(*value, expected_value);
          }
        }
        rows.emplace_back(segment->GetTypedValue(row).value(), value);
      }
    }
    EXPECT_EQ(handler.GetBytesReadCount(), storage_->counts->bytes.load());
    return rows;
  }

  const AwsApi aws_api_;
  ObjectReference producer_{"bucket", "prefix/producer/object.parquet"};
  std::shared_ptr<CountingStorage> storage_;
  std::shared_ptr<FragmentScheduler> scheduler_;
  std::shared_ptr<OperatorExecutionContext> context_;
};

TEST_F(ParquetProducerMetadataTest, SelectedRowGroupsSkipFooterAndPreserveResultsAndByteSavings) {
  const std::vector<std::optional<std::vector<int32_t>>> selections = {
      std::vector<int32_t>{3},
      std::vector<int32_t>{0, 2},
      std::vector<int32_t>{3, 0, 1},
      std::vector<int32_t>{},
      std::nullopt,
  };
  for (const auto& selection : selections) {
    for (const bool project : {false, true}) {
      for (const bool predicate : {false, true}) {
        auto object = ConsumerObject(selection);
        const auto metadata = DeserializeParquetMetadata(object.parquet_metadata);
        EXPECT_EQ(metadata->num_row_groups(), selection ? selection->size() : 4u);
        storage_->counts->bytes = 0;
        storage_->counts->tails = 0;
        storage_->counts->statuses = 0;
        const auto actual = Read(object, project, predicate);
        EXPECT_EQ(storage_->counts->statuses, 0u);
        EXPECT_EQ(storage_->counts->tails, 0u);
        const auto optimized_bytes = storage_->counts->bytes.load();

        object.parquet_metadata.clear();
        object.size_bytes.reset();
        storage_->counts->bytes = 0;
        const auto expected = Read(object, project, predicate);
        EXPECT_GT(storage_->counts->statuses, 0u);
        EXPECT_EQ(actual, expected);
        EXPECT_LE(optimized_bytes, storage_->counts->bytes);
        if (selection) {
          EXPECT_EQ(storage_->counts->tails, 1u);
          EXPECT_LT(optimized_bytes, storage_->counts->bytes);
        }
        if (selection && *selection == std::vector<int32_t>{3}) {
          ASSERT_FALSE(actual.empty());
          EXPECT_GE(actual.front().first, 3 * kRows);
          if (!predicate) {
            EXPECT_EQ(actual.size(), kRows);
          }
        }
      }
    }
  }
}

TEST_F(ParquetProducerMetadataTest, SizeWithoutParquetMetadataStillReachesConsumers) {
  producer_.parquet_metadata.clear();
  const auto object = ConsumerObject(std::vector<int32_t>{3});
  EXPECT_EQ(object.size_bytes, producer_.size_bytes);
  EXPECT_TRUE(object.parquet_metadata.empty());
  EXPECT_EQ(Read(object, false, false).size(), kRows);
  EXPECT_EQ(storage_->counts->tails, 1u);
}

TEST_F(ParquetProducerMetadataTest, MissingSizeAndExpectedEtagsStillFetchStatus) {
  auto object = ConsumerObject(std::vector<int32_t>{3});
  object.size_bytes.reset();
  EXPECT_EQ(Read(object, false, false).size(), kRows);
  EXPECT_EQ(storage_->counts->statuses, 1u);

  object.etag = storage_->OpenForReading(object.identifier)->GetStatus().GetChecksum();
  ASSERT_FALSE(object.etag.empty());
  // The status must supply the actual size even when the hint is stale, and the ETag must still be checked.
  object.size_bytes = 0;
  storage_->counts->statuses = 0;
  storage_->counts->bytes = 0;
  EXPECT_EQ(Read(object, false, false).size(), kRows);
  EXPECT_EQ(storage_->counts->statuses, 1u);

  object.etag = "mismatched-etag";
  EXPECT_THROW(Read(object, false, false), std::logic_error);
}

TEST_F(ParquetProducerMetadataTest, MissingObjectStillFailsWithoutStatusLookup) {
  const auto object = ConsumerObject(std::vector<int32_t>{3});
  ASSERT_FALSE(storage_->Delete(object.identifier).IsError());
  EXPECT_THROW(Read(object, false, false), std::logic_error);
  EXPECT_EQ(storage_->counts->statuses, 0u);
}

TEST_F(ParquetProducerMetadataTest, DuplicateProducerCannotInvalidateAcceptedRowGroupOffsets) {
  const ObjectReference target("bucket", "shuffle/target.parquet");
  auto accepted = MakeWorkerOutputObject(target, FileFormat::kParquet);
  const auto duplicate = MakeWorkerOutputObject(target, FileFormat::kParquet);

  ByteBuffer bytes(*producer_.size_bytes);
  ASSERT_FALSE(
      storage_->OpenForReading(producer_.identifier)->Read(0, ObjectReader::kLastByteInFile, &bytes).IsError());
  const auto writer = storage_->OpenForWriting(accepted.identifier);
  ASSERT_FALSE(writer->Write(bytes.CharData(), bytes.Size()).IsError());
  ASSERT_FALSE(writer->Close().IsError());
  accepted.parquet_metadata = producer_.parquet_metadata;
  accepted.size_bytes = producer_.size_bytes;

  // A later duplicate may have a different row order and Parquet layout. Its export must leave the accepted
  // execution's bytes intact; using the planned key for both exports previously invalidated the shared offsets.
  const auto chunk = std::make_shared<Chunk>(Segments{
      std::make_shared<ValueSegment<int32_t>>(std::vector<int32_t>{1, 2}),
      std::make_shared<ValueSegment<int32_t>>(std::vector<int32_t>{3, 4}, std::vector<bool>{false, true}),
  });
  const auto input = std::make_shared<TableWrapper>(
      std::make_shared<Table>(TableColumnDefinitions{{"key", DataType::kInt, false}, {"value", DataType::kInt, true}},
                              std::vector<std::shared_ptr<Chunk>>{chunk}));
  input->Execute(context_);
  ExportOperator duplicate_export(input, duplicate.bucket_name, duplicate.identifier, FileFormat::kParquet, false);
  duplicate_export.Execute(context_);
  EXPECT_NE(duplicate_export.GetBytesWritten(), *accepted.size_bytes);

  for (const bool include_metadata : {true, false}) {
    ObjectReference selection(target.bucket_name, target.identifier, "", std::vector<int32_t>{3}, "stale-metadata");
    const auto import = ImportOperatorProxy::Make(std::vector<ObjectReference>{selection}, std::vector<ColumnId>{0, 1});
    PqpPipeline consumer("consumer", ExportOperatorProxy::Dummy(import));
    consumer.AddFragmentDefinition(
        {{{import->Identity(), {selection}}}, ObjectReference("bucket", "result.csv"), FileFormat::kCsv});
    if (!include_metadata) {
      accepted.parquet_metadata.clear();
    }
    consumer.SetInputObjectMetadata({{target.S3Uri(), accepted}});
    const auto restored = PipelineFragmentDefinition::FromJson(consumer.FragmentDefinitions().front().ToJson().View());
    const auto& object = restored.identity_to_objects.at(import->Identity()).front();
    EXPECT_EQ(object.identifier, accepted.identifier);
    EXPECT_EQ(object.size_bytes, accepted.size_bytes);
    EXPECT_EQ(object.partitions, selection.partitions);
    storage_->counts->bytes = 0;
    const auto rows = Read(object, false, false);
    ASSERT_EQ(rows.size(), kRows);
    EXPECT_EQ(rows.front().first, 3 * kRows);
  }
}

TEST_F(ParquetProducerMetadataTest, RejectsInvalidProducerPartition) {
  EXPECT_THROW(ConsumerObject(std::vector<int32_t>{4}), std::logic_error);
  EXPECT_THROW(ConsumerObject(std::vector<int32_t>{-1}), std::logic_error);
}

TEST_F(ParquetProducerMetadataTest, SchedulerPassesProducerMetadataAndReportsInvalidMetadata) {
  for (const bool valid_metadata : {true, false}) {
    const auto producer_import =
        ImportOperatorProxy::Make(std::vector<ObjectReference>{producer_}, std::vector<ColumnId>{0});
    const auto producer_pipeline =
        std::make_shared<PqpPipeline>("producer", ExportOperatorProxy::Dummy(producer_import));
    producer_pipeline->AddFragmentDefinition(
        {{{producer_import->Identity(), {producer_}}}, producer_, FileFormat::kParquet});
    ObjectReference input(producer_.bucket_name, producer_.identifier, "", std::vector<int32_t>{3});
    const auto consumer_import =
        ImportOperatorProxy::Make(std::vector<ObjectReference>{input}, std::vector<ColumnId>{0});
    const auto consumer_pipeline =
        std::make_shared<PqpPipeline>("consumer", ExportOperatorProxy::Dummy(consumer_import));
    consumer_pipeline->AddFragmentDefinition(
        {{{consumer_import->Identity(), {input}}}, ObjectReference("bucket", "out/result.csv"), FileFormat::kCsv});
    producer_pipeline->SetAsPredecessorOf(consumer_pipeline);
    const auto executor = std::make_shared<MockExecutor>();
    auto output = producer_;
    output.identifier += ".accepted-execution";
    if (!valid_metadata) {
      // Valid base64, invalid Thrift metadata.
      output.parquet_metadata = "eA==";
    }
    executor->output_objects.emplace("producer", output);
    PqpPipelineScheduler scheduler(executor, {producer_pipeline, consumer_pipeline});
    scheduler.Execute();
    EXPECT_EQ(scheduler.HasError(), !valid_metadata);
    if (valid_metadata) {
      const auto& reference =
          consumer_pipeline->FragmentDefinitions().front().identity_to_objects.at(consumer_import->Identity()).front();
      const auto metadata = DeserializeParquetMetadata(reference.parquet_metadata);
      EXPECT_EQ(metadata->num_row_groups(), 1);
      EXPECT_EQ(metadata->num_rows(), kRows);
      EXPECT_EQ(reference.size_bytes, producer_.size_bytes);
      EXPECT_EQ(reference.identifier, output.identifier);
      EXPECT_EQ(executor->GetExecutionOrder(), (std::vector<std::string>{"producer", "consumer"}));
    } else {
      EXPECT_EQ(executor->GetExecutionOrder(), (std::vector<std::string>{"producer"}));
      EXPECT_NE(scheduler.GetError().find("Could not submit pipeline consumer"), std::string::npos);
    }
  }
}

}  // namespace skyrise
