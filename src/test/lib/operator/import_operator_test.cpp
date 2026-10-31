#include "operator/import_operator.hpp"

#include <atomic>
#include <string_view>

#include <gtest/gtest.h>

#include "expression/expression_functional.hpp"
#include "operator/export_operator.hpp"
#include "operator/projection_operator.hpp"
#include "scheduler/worker/fragment_scheduler.hpp"
#include "storage/backend/mock_storage.hpp"
#include "storage/backend/test_storage.hpp"
#include "storage/formats/csv_reader.hpp"
#include "storage/formats/mock_chunk_reader.hpp"
#include "storage/formats/orc_reader.hpp"
#include "storage/formats/parquet_reader.hpp"
#include "storage/formats/parquet_writer.hpp"
#include "storage/io_handle/input_handler.hpp"
#include "storage/table/value_segment.hpp"
#include "types.hpp"

namespace {

const size_t kNumChunksMockFormatter = 3;
const size_t kSizeSegments = 100;
const std::string kCsvTypesPath = "csv/with_types.csv";
const std::string kOrcTypesPath = "orc/with_types.orc";
const std::string kParquetTypesPath = "parquet/with_types.parquet";
const std::string kSparsePartitionsKey = "sparse_partitions";

}  // namespace

namespace skyrise {
namespace {

struct ReaderLifetimes {
  std::atomic_size_t live{0};
  std::atomic_size_t peak{0};
  std::atomic_size_t created{0};
};

class TrackedParquetReader : public ParquetFormatReader {
 public:
  TrackedParquetReader(std::shared_ptr<ObjectBuffer> source, size_t object_size,
                       std::shared_ptr<ReaderLifetimes> lifetimes)
      : ParquetFormatReader(std::move(source), object_size), lifetimes_(std::move(lifetimes)) {
    ++lifetimes_->created;
    const auto live = ++lifetimes_->live;
    auto peak = lifetimes_->peak.load();
    while (peak < live && !lifetimes_->peak.compare_exchange_weak(peak, live)) {
    }
  }

  TrackedParquetReader(const TrackedParquetReader&) = delete;
  TrackedParquetReader& operator=(const TrackedParquetReader&) = delete;
  TrackedParquetReader(TrackedParquetReader&&) = delete;
  TrackedParquetReader& operator=(TrackedParquetReader&&) = delete;
  ~TrackedParquetReader() override { --lifetimes_->live; }

 private:
  const std::shared_ptr<ReaderLifetimes> lifetimes_;
};

class TrackingReaderFactory : public AbstractChunkReaderFactory {
 public:
  explicit TrackingReaderFactory(std::shared_ptr<ReaderLifetimes> lifetimes) : lifetimes_(std::move(lifetimes)) {}

  std::shared_ptr<AbstractChunkReader> Get(std::shared_ptr<ObjectBuffer> source, size_t object_size) override {
    return std::make_shared<TrackedParquetReader>(std::move(source), object_size, lifetimes_);
  }

 private:
  const std::shared_ptr<ReaderLifetimes> lifetimes_;
};

class ConfiguredReaderFactory : public AbstractChunkReaderFactory {
 public:
  explicit ConfiguredReaderFactory(std::vector<MockChunkReaderConfiguration> configurations)
      : configurations_(std::move(configurations)) {}

  std::shared_ptr<AbstractChunkReader> Get(std::shared_ptr<ObjectBuffer> source, size_t object_size) override {
    return std::make_shared<MockChunkReader>(std::move(source), object_size, configurations_.at(next_reader_++));
  }

 private:
  const std::vector<MockChunkReaderConfiguration> configurations_;
  std::atomic_size_t next_reader_{0};
};

}  // namespace

class ImportOperatorTest : public ::testing::Test {
 protected:
  static constexpr size_t kRowsPerFilledPartition = 20000;

  size_t WriteSparseParquetPartitions() {
    const TableColumnDefinitions schema = {
        {"key", DataType::kInt, false},
        {"value", DataType::kInt, false},
        {"cost", DataType::kFloat, false},
    };
    auto writer_options = ParquetFormatWriterOptions(false);
    writer_options.compression = parquet::Compression::UNCOMPRESSED;
    std::stringstream output;
    ParquetFormatWriter formatter(writer_options);
    formatter.SetOutputHandler([&output](const char* data, size_t size) { output.write(data, size); });
    formatter.Initialize(schema);
    for (size_t partition = 0; partition < 4; ++partition) {
      const size_t rows = partition % 2 == 1 ? kRowsPerFilledPartition : 0;
      std::vector<int32_t> keys(rows);
      std::vector<int32_t> values(rows);
      std::vector<float> costs(rows);
      for (size_t row = 0; row < rows; ++row) {
        keys[row] = static_cast<int32_t>((partition * kRowsPerFilledPartition) + row);
        values[row] = static_cast<int32_t>(row);
        costs[row] = static_cast<float>(row) * 1.5f;
      }
      formatter.ProcessChunk(std::make_shared<Chunk>(Segments{
          std::make_shared<ValueSegment<int32_t>>(std::move(keys)),
          std::make_shared<ValueSegment<int32_t>>(std::move(values)),
          std::make_shared<ValueSegment<float>>(std::move(costs)),
      }));
    }
    formatter.Finalize();
    const std::string object = output.str();
    // A footer read must not supply all column data, and the object must exercise the small-object ranged path.
    EXPECT_GT(object.size(), kParquetFooterSizeBytes);
    EXPECT_LT(object.size(), kS3ReadRequestSizeBytes);
    auto writer = mock_storage_->OpenForWriting(kSparsePartitionsKey);
    EXPECT_FALSE(writer->Write(object.data(), object.size()).IsError());
    EXPECT_FALSE(writer->Close().IsError());
    return object.size();
  }

  void SetupMockStorage(const size_t number_chunks = kNumChunksMockFormatter,
                        const size_t segment_size = kSizeSegments) {
    mock_schema_ = std::make_shared<TableColumnDefinitions>();
    mock_schema_->emplace_back("mock_schema", DataType::kString, false);
    mock_schema_->emplace_back("mock_schema_two", DataType::kString, false);
    mock_schema_->emplace_back("mock_schema_three", DataType::kString, false);

    auto const string_segment =
        std::make_shared<ValueSegment<std::string>>(std::vector<std::string>(segment_size, "Test"));
    auto const chunk = std::make_shared<Chunk>(Segments({string_segment, string_segment, string_segment}));

    std::stringstream output;
    std::shared_ptr<std::stringstream> output_ptr(&output, [](auto /*unused*/) {});
    ParquetFormatWriter formatter(ParquetFormatWriterOptions(false));
    formatter.SetOutputHandler([&output_ptr](const char* data, size_t size) { output_ptr->write(data, size); });
    formatter.Initialize(*mock_schema_);
    for (size_t i = 0; i < number_chunks; ++i) {
      formatter.ProcessChunk(chunk);
    }
    formatter.Finalize();
    output.seekg(0, std::ios::end);
    const int size = output.tellg();
    output.seekg(0, std::ios::beg);

    mock_storage_ = std::make_shared<MockStorage>();
    auto writer_a = mock_storage_->OpenForWriting("a");
    auto writer_b = mock_storage_->OpenForWriting("b");
    auto writer_c = mock_storage_->OpenForWriting("c");
    writer_a->Write(output.str().c_str(), size);
    writer_b->Write(output.str().c_str(), size);
    writer_c->Write(output.str().c_str(), size);
    writer_a->Close();
    writer_b->Close();
    writer_c->Close();
  }

  void SetUp() override {
    SetupMockStorage();
    orc_options_.parse_dates_as_string = true;

    csv_options_.has_header = true;
    csv_options_.has_types = true;

    test_storage_ = std::make_shared<TestStorage>();

    test_schema_ = std::make_shared<TableColumnDefinitions>();
    test_schema_->emplace_back("a_int", DataType::kInt, false);
    test_schema_->emplace_back("a_long", DataType::kLong, false);
    test_schema_->emplace_back("a_float", DataType::kFloat, false);
    test_schema_->emplace_back("a_double", DataType::kDouble, false);
    test_schema_->emplace_back("a_string", DataType::kString, false);
    scheduler_ = std::make_shared<FragmentScheduler>();
    operator_execution_context_ = std::make_shared<OperatorExecutionContext>(
        nullptr,
        [this](const std::string& storage_name) -> std::shared_ptr<Storage> {
          if (storage_name == "MockStorage") {
            return mock_storage_;
          } else if (storage_name == "TestStorage") {
            return test_storage_;
          }
          Fail("Storage type is unknown in this context: " + storage_name);
        },
        [this] { return scheduler_; });
  }

  static void TestImportOperator(ImportOperator* import_operator, const TableColumnDefinitions& schema,
                                 size_t num_chunks, size_t row_count, std::vector<ColumnId>* included_column_ids,
                                 const std::shared_ptr<OperatorExecutionContext>& operator_execution_context,
                                 bool check_schema_nullability = true) {
    import_operator->Execute(operator_execution_context);
    auto const table = import_operator->GetOutput();

    ASSERT_NE(table, nullptr);
    EXPECT_EQ(table->ChunkCount(), num_chunks);
    EXPECT_EQ(table->RowCount(), row_count);

    const std::optional<std::string> name = import_operator->Name();
    EXPECT_TRUE(name.has_value());
    // NOLINTNEXTLINE(modernize-use-ranges)
    std::sort(included_column_ids->begin(), included_column_ids->end());

    std::vector<ColumnId> pruned_column_ids;
    ExtractColumns(schema, *included_column_ids, &pruned_column_ids);
    for (const auto& column_id : pruned_column_ids) {
      EXPECT_ANY_THROW(table->ColumnIdByName(schema[column_id].name));
    }

    for (size_t counter = 0; counter < included_column_ids->size(); ++counter) {
      EXPECT_EQ(schema[(*included_column_ids)[counter]].data_type, table->ColumnDataType(counter));
      if (check_schema_nullability) {
        EXPECT_EQ(schema[(*included_column_ids)[counter]].nullable, table->ColumnIsNullable(counter));
      }
    }

    for (ChunkId chunk_counter = 0; chunk_counter < num_chunks; ++chunk_counter) {
      const auto chunk = table->GetChunk(chunk_counter);
      EXPECT_EQ(chunk->GetColumnCount(), included_column_ids->size());
    }
  }

  static void ExtractColumns(const TableColumnDefinitions& schema, const std::vector<ColumnId>& included_column_ids,
                             std::vector<ColumnId>* pruned_column_ids) {
    auto iter = included_column_ids.begin();

    for (ColumnId column_id = 0; column_id < schema.size(); ++column_id) {
      if (iter != included_column_ids.end() && column_id == *iter) {
        ++iter;
      } else {
        pruned_column_ids->push_back(column_id);
      }
    }
  }

  //  NOLINTNEXTLINE(cppcoreguidelines-rvalue-reference-param-not-moved)
  void SetupMockedImportOperator(std::vector<std::string>&& object_keys, std::vector<ColumnId>&& included_column_ids) {
    auto const format_factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>();
    std::vector<ObjectReference> object_references;
    object_references.reserve(object_keys.size());
    for (const std::string& object_key : object_keys) {
      object_references.emplace_back("MockStorage", object_key, "");
    }

    ImportOperator import_operator(object_references, included_column_ids, format_factory, ImportFormat::kParquet);

    const size_t num_chunks = kNumChunksMockFormatter * object_keys.size();
    const size_t row_count = kSizeSegments * num_chunks;
    TestImportOperator(&import_operator, *mock_schema_, num_chunks, row_count, &included_column_ids,
                       operator_execution_context_);
  }

  CsvFormatReaderOptions csv_options_;
  OrcFormatReaderOptions orc_options_;
  ParquetFormatReaderOptions parquet_options_;

  std::shared_ptr<TableColumnDefinitions> test_schema_;
  std::shared_ptr<TestStorage> test_storage_;

  std::shared_ptr<OperatorExecutionContext> operator_execution_context_;

  MockChunkReaderConfiguration mock_formatter_configuration_;
  std::shared_ptr<MockStorage> mock_storage_;
  std::shared_ptr<TableColumnDefinitions> mock_schema_;
  std::shared_ptr<FragmentScheduler> scheduler_;
};

TEST_F(ImportOperatorTest, PrunedImport) {
  SetupMockedImportOperator({"a", "b"}, {ColumnId{0}, ColumnId{1}, ColumnId{2}});
  SetupMockedImportOperator({"a", "b"}, {ColumnId{0}, ColumnId{2}});
  SetupMockedImportOperator({"a"}, {ColumnId{1}});
}

TEST_F(ImportOperatorTest, LiveReadersAreBoundedByWorkerThreads) {
  constexpr size_t kObjectCount = 32;
  constexpr size_t kThreadCount = 2;
  scheduler_ = std::make_shared<FragmentScheduler>(kThreadCount);
  const auto lifetimes = std::make_shared<ReaderLifetimes>();
  const auto factory = std::make_shared<TrackingReaderFactory>(lifetimes);
  const auto source = mock_storage_->OpenForReading("a");
  ByteBuffer data;
  ASSERT_FALSE(source->Read(0, ObjectReader::kLastByteInFile, &data).IsError());
  std::vector<ObjectReference> objects;
  for (size_t i = 0; i < kObjectCount; ++i) {
    const auto key = "partition-" + std::to_string(i);
    const auto writer = mock_storage_->OpenForWriting(key);
    ASSERT_FALSE(writer->Write(data.CharData(), data.Size()).IsError());
    ASSERT_FALSE(writer->Close().IsError());
    objects.emplace_back("MockStorage", key, "");
  }

  ImportOperator import_operator(objects, {ColumnId{0}, ColumnId{1}, ColumnId{2}}, factory, ImportFormat::kParquet);
  import_operator.Execute(operator_execution_context_);
  scheduler_->WaitForAllTasks();
  scheduler_.reset();

  ASSERT_NE(import_operator.GetOutput(), nullptr);
  EXPECT_EQ(import_operator.GetOutput()->RowCount(), kObjectCount * kNumChunksMockFormatter * kSizeSegments);
  EXPECT_EQ(lifetimes->created, kObjectCount);
  EXPECT_EQ(lifetimes->live, 0);
  // The schema reader is retained, while each worker owns at most one additional reader.
  EXPECT_LE(lifetimes->peak, kThreadCount + 1);
}

TEST_F(ImportOperatorTest, ReportsReaderInitializationErrors) {
  const std::vector<ObjectReference> objects = {
      ObjectReference{"MockStorage", "a"},
      ObjectReference{"MockStorage", "b"},
      ObjectReference{"MockStorage", "c"},
  };
  for (const size_t failing_reader : {0u, 1u}) {
    SCOPED_TRACE(failing_reader);
    std::vector<MockChunkReaderConfiguration> configurations(objects.size());
    for (auto& configuration : configurations) {
      configuration.schema = mock_schema_;
      configuration.num_chunks = 0;
    }
    configurations[failing_reader].error = true;
    const auto factory = std::make_shared<ConfiguredReaderFactory>(std::move(configurations));
    ImportOperator import_operator(objects, {0, 1, 2}, factory, ImportFormat::kCsv);
    try {
      import_operator.Execute(operator_execution_context_);
      FAIL() << "Expected a reader initialization error.";
    } catch (const std::logic_error& error) {
      EXPECT_NE(std::string(error.what()).find("Error during initialization."), std::string::npos);
    }
  }
}

TEST_F(ImportOperatorTest, ReportsConcurrentReaderErrors) {
  MockChunkReaderConfiguration configuration;
  configuration.schema = mock_schema_;
  configuration.error = true;
  configuration.num_chunks_until_error = 2;
  for (size_t column = 0; column < mock_schema_->size(); ++column) {
    configuration.generators.emplace_back(
        [] { return std::make_shared<ValueSegment<std::string>>(std::vector<std::string>{"value"}); });
  }
  const auto factory = std::make_shared<FormatReaderFactory<MockChunkReader>>(configuration);
  const std::vector<ObjectReference> objects = {
      ObjectReference{"MockStorage", "a"},
      ObjectReference{"MockStorage", "b"},
      ObjectReference{"MockStorage", "c"},
  };
  ImportOperator import_operator(objects, {0, 1, 2}, factory, ImportFormat::kCsv);
  EXPECT_THROW(import_operator.Execute(operator_execution_context_), std::logic_error);
}

TEST_F(ImportOperatorTest, ReportsMismatchingReaderSchemas) {
  MockChunkReaderConfiguration first_configuration;
  first_configuration.schema = mock_schema_;
  first_configuration.num_chunks = 0;
  auto second_configuration = first_configuration;
  second_configuration.schema = test_schema_;
  const auto factory = std::make_shared<ConfiguredReaderFactory>(
      std::vector<MockChunkReaderConfiguration>{first_configuration, second_configuration});
  const std::vector<ObjectReference> objects = {
      ObjectReference{"MockStorage", "a"},
      ObjectReference{"MockStorage", "b"},
  };
  ImportOperator import_operator(objects, {0, 1, 2}, factory, ImportFormat::kCsv);
  EXPECT_THROW(import_operator.Execute(operator_execution_context_), std::logic_error);
}

TEST_F(ImportOperatorTest, LargeIncludedColumnIdsList) {
  auto const format_factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>();
  const std::vector<ObjectReference> object_references = {ObjectReference{"MockStorage", "a", ""}};
  const std::vector<ColumnId> included_column_ids = {ColumnId{0}, ColumnId{1}, ColumnId{2}, ColumnId{3}};
  ImportOperator import_operator(object_references, included_column_ids, format_factory, ImportFormat::kParquet);

  EXPECT_ANY_THROW(import_operator.Execute(operator_execution_context_));
}

TEST_F(ImportOperatorTest, EmptyIncludedColumnIdsList) {
  auto const format_factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>();
  const std::vector<ObjectReference> object_references = {ObjectReference{"MockStorage", "a", ""}};
  ImportOperator import_operator(object_references, {}, format_factory, ImportFormat::kParquet);

  EXPECT_ANY_THROW(import_operator.Execute(operator_execution_context_));
}

TEST_F(ImportOperatorTest, ImportEmptyChunks) {
  const size_t number_chunks = 1;
  SetupMockStorage(number_chunks, 0);
  auto const format_factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>();
  const std::vector<ObjectReference> object_references = {
      ObjectReference{"MockStorage", "a", ""},
      ObjectReference{"MockStorage", "b", ""},
  };
  std::vector<ColumnId> included_column_ids = {ColumnId{0}};
  ImportOperator import_operator(object_references, included_column_ids, format_factory, ImportFormat::kParquet);

  // Empty row groups are excluded from the scanner while their schema is retained.
  const size_t num_chunks = 0;
  const size_t row_count = 0;
  TestImportOperator(&import_operator, *mock_schema_, num_chunks, row_count, &included_column_ids,
                     operator_execution_context_);
}

TEST_F(ImportOperatorTest, ImportCsv) {
  auto const csv_factory = std::make_shared<FormatReaderFactory<CsvFormatReader>>(csv_options_);

  const std::vector<ObjectReference> object_references = {ObjectReference{"TestStorage", kCsvTypesPath, ""}};
  std::vector<ColumnId> included_column_ids = {ColumnId{0}, ColumnId{1}, ColumnId{3}, ColumnId{4}};
  ImportOperator import_operator(object_references, included_column_ids, csv_factory, ImportFormat::kCsv);

  TestImportOperator(&import_operator, *test_schema_, 1, 1, &included_column_ids, operator_execution_context_);
}

TEST_F(ImportOperatorTest, ImportOrc) {
  auto const orc_factory = std::make_shared<FormatReaderFactory<OrcFormatReader>>(orc_options_);

  const std::vector<ObjectReference> object_references = {ObjectReference{"TestStorage", kOrcTypesPath, ""}};
  std::vector<ColumnId> included_column_ids = {ColumnId{0}, ColumnId{1}, ColumnId{2}, ColumnId{3}, ColumnId{4}};
  ImportOperator import_operator(object_references, included_column_ids, orc_factory, ImportFormat::kOrc);

  // Arrow ORC does not support writing schema nullability.
  const bool check_schema_nullability = false;
  TestImportOperator(&import_operator, *test_schema_, 1, 1, &included_column_ids, operator_execution_context_,
                     check_schema_nullability);
}

TEST_F(ImportOperatorTest, ImportParquet) {
  auto const parquet_factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(parquet_options_);

  const std::vector<ObjectReference> object_references = {ObjectReference{"TestStorage", kParquetTypesPath, ""}};
  std::vector<ColumnId> included_column_ids = {ColumnId{0}, ColumnId{1}, ColumnId{2}, ColumnId{3}, ColumnId{4}};
  ImportOperator import_operator(object_references, included_column_ids, parquet_factory, ImportFormat::kParquet);

  // Arrow Parquet assumes schema nullability if it is not explicitly deactivated.
  const bool check_schema_nullability = false;
  TestImportOperator(&import_operator, *test_schema_, 1, 1, &included_column_ids, operator_execution_context_,
                     check_schema_nullability);
}

TEST_F(ImportOperatorTest, OrcProjectionPushdown) {
  std::vector<ColumnId> included_column_ids = {ColumnId{0}, ColumnId{2}, ColumnId{3}};
  orc_options_.include_columns = std::vector<ColumnId>{0, 2, 3};
  auto const orc_factory = std::make_shared<FormatReaderFactory<OrcFormatReader>>(orc_options_);

  const std::vector<ObjectReference> object_references = {ObjectReference{"TestStorage", kOrcTypesPath, ""}};
  ImportOperator import_operator(object_references, included_column_ids, orc_factory, ImportFormat::kOrc);

  // Arrow ORC does not support writing schema nullability.
  const bool check_schema_nullability = false;
  TestImportOperator(&import_operator, *test_schema_, 1, 1, &included_column_ids, operator_execution_context_,
                     check_schema_nullability);
}

// Reads every partition (row group) of an object written like a partitioned intermediate result, where most row
// groups are empty (no rows hashed to that partition), with all columns requested and with a subset. Empty column
// chunks consist of a dictionary page only and report data_page_offset 0; both the byte-range computation and the
// Arrow scan must cope with them (TPC-H Q9 at SF100 failed on such objects once small objects were read by partition).
TEST_F(ImportOperatorTest, ParquetPartitionsWithEmptyRowGroups) {
  constexpr int32_t kPartitionCount = 20;
  constexpr size_t kRowsPerFilledPartition = 1000;
  TableColumnDefinitions schema;
  schema.emplace_back("ps_partkey", DataType::kInt, false);
  schema.emplace_back("ps_suppkey", DataType::kInt, false);
  schema.emplace_back("ps_supplycost", DataType::kFloat, false);

  // One row group per partition; only every fourth partition holds rows.
  std::stringstream output;
  ParquetFormatWriter formatter(ParquetFormatWriterOptions(false));
  formatter.SetOutputHandler([&output](const char* data, size_t size) { output.write(data, size); });
  formatter.Initialize(schema);
  size_t expected_rows = 0;
  for (int32_t partition = 0; partition < kPartitionCount; ++partition) {
    const size_t rows = partition % 4 == 1 ? kRowsPerFilledPartition : 0;
    expected_rows += rows;
    std::vector<int32_t> keys(rows, partition);
    std::vector<int32_t> suppkeys(rows, 7);
    std::vector<float> costs(rows, 1.5f);
    formatter.ProcessChunk(std::make_shared<Chunk>(Segments{
        std::make_shared<ValueSegment<int32_t>>(std::move(keys)),
        std::make_shared<ValueSegment<int32_t>>(std::move(suppkeys)),
        std::make_shared<ValueSegment<float>>(std::move(costs)),
    }));
  }
  formatter.Finalize();
  const std::string object = output.str();
  auto writer = mock_storage_->OpenForWriting("partitioned");
  writer->Write(object.c_str(), object.size());
  writer->Close();

  size_t total_rows_all_columns = 0;
  size_t total_rows_subset = 0;
  for (int32_t partition = 0; partition < kPartitionCount; ++partition) {
    for (const auto& columns : {std::vector<ColumnId>{0, 1, 2}, std::vector<ColumnId>{0, 2}}) {
      // As the ImportOperatorProxy does: the reader is told which row groups and columns to scan, and the object
      // reference carries the same partitions so that the InputHandler fetches only their byte ranges.
      auto options = parquet_options_;
      options.row_group_ids = std::vector<int32_t>{partition};
      options.include_columns = columns;
      auto const parquet_factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
      const std::vector<ObjectReference> object_references = {
          ObjectReference{"MockStorage", "partitioned", "", std::vector<int32_t>{partition}},
      };
      ImportOperator import_operator(object_references, columns, parquet_factory, ImportFormat::kParquet);
      import_operator.Execute(operator_execution_context_);
      ASSERT_NE(import_operator.GetOutput(), nullptr) << "partition " << partition;
      EXPECT_EQ(import_operator.GetOutput()->GetColumnCount(), columns.size()) << "partition " << partition;
      const size_t rows = import_operator.GetOutput()->RowCount();
      EXPECT_EQ(rows, partition % 4 == 1 ? kRowsPerFilledPartition : 0u) << "partition " << partition;
      (columns.size() == 3 ? total_rows_all_columns : total_rows_subset) += rows;
    }
  }
  EXPECT_EQ(total_rows_all_columns, expected_rows);
  EXPECT_EQ(total_rows_subset, expected_rows);
}

TEST_F(ImportOperatorTest, ParquetMixedEmptyAndFilledPartitions) {
  WriteSparseParquetPartitions();
  for (const auto& partitions :
       {std::vector<int32_t>{0, 1, 2, 3}, std::vector<int32_t>{1, 2, 3}, std::vector<int32_t>{0, 2}}) {
    for (const auto& columns : {std::vector<ColumnId>{0, 1, 2}, std::vector<ColumnId>{0, 2}}) {
      auto options = parquet_options_;
      options.row_group_ids = partitions;
      options.include_columns = columns;
      auto const factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
      const std::vector<ObjectReference> objects = {
          ObjectReference{"MockStorage", kSparsePartitionsKey, "", partitions},
      };
      ImportOperator import_operator(objects, columns, factory, ImportFormat::kParquet);
      import_operator.Execute(operator_execution_context_);
      const auto table = import_operator.GetOutput();
      ASSERT_NE(table, nullptr);
      EXPECT_EQ(table->GetColumnCount(), columns.size());
      EXPECT_EQ(table->RowCount(), partitions.size() == 2 ? 0 : 2 * kRowsPerFilledPartition);
    }
  }
}

TEST_F(ImportOperatorTest, ParquetPartitionWithoutColumnSelection) {
  const size_t object_size = WriteSparseParquetPartitions();
  auto options = parquet_options_;
  options.row_group_ids = std::vector<int32_t>{1};
  auto const factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
  const std::vector<ObjectReference> objects = {
      ObjectReference{"MockStorage", kSparsePartitionsKey, "", options.row_group_ids},
  };
  InputHandler input_handler;
  auto const readers =
      input_handler.CreateBufferedFormatReaders(operator_execution_context_, objects, factory, ImportFormat::kParquet);
  ASSERT_EQ(readers->size(), 1u);
  auto const reader = readers->front()();
  ASSERT_FALSE(reader->HasError()) << reader->GetError().GetMessage();
  ASSERT_NE(reader->GetSchema(), nullptr);
  EXPECT_EQ(reader->GetSchema()->size(), 3u);
  size_t rows = 0;
  while (reader->HasNext()) {
    auto const chunk = reader->Next();
    EXPECT_EQ(chunk->GetColumnCount(), 3u);
    rows += chunk->Size();
  }
  EXPECT_EQ(rows, kRowsPerFilledPartition);
  EXPECT_LT(input_handler.GetBytesReadCount(), object_size);
}

TEST_F(ImportOperatorTest, ParquetPartitionWithoutReaderProjection) {
  const size_t object_size = WriteSparseParquetPartitions();
  auto options = parquet_options_;
  options.row_group_ids = std::vector<int32_t>{1};
  auto const factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
  const std::vector<ObjectReference> objects = {
      ObjectReference{"MockStorage", kSparsePartitionsKey, "", options.row_group_ids},
  };
  ImportOperator import_operator(objects, {0}, factory, ImportFormat::kParquet);
  import_operator.Execute(operator_execution_context_);
  const auto table = import_operator.GetOutput();
  ASSERT_NE(table, nullptr);
  ASSERT_EQ(table->RowCount(), kRowsPerFilledPartition);
  EXPECT_EQ(table->GetColumnCount(), 1u);
  EXPECT_EQ(table->ColumnName(0), "key");
  EXPECT_EQ(std::static_pointer_cast<ValueSegment<int32_t>>(table->GetChunk(0)->GetSegment(0))->GetTypedValue(0),
            kRowsPerFilledPartition);
  EXPECT_LT(import_operator.BytesConsumed(), object_size);
}

TEST_F(ImportOperatorTest, ParquetPartitionPredicateUsesUnprojectedColumn) {
  const size_t object_size = WriteSparseParquetPartitions();
  auto options = parquet_options_;
  options.row_group_ids = std::vector<int32_t>{1};
  options.include_columns = std::vector<ColumnId>{0};
  options.arrow_expression =
      arrow::compute::greater(arrow::compute::field_ref("value"), arrow::compute::literal(10000));
  auto const factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
  const std::vector<ObjectReference> objects = {
      ObjectReference{"MockStorage", kSparsePartitionsKey, "", options.row_group_ids},
  };
  ImportOperator import_operator(objects, {0}, factory, ImportFormat::kParquet);
  import_operator.Execute(operator_execution_context_);
  const auto table = import_operator.GetOutput();
  ASSERT_NE(table, nullptr);
  ASSERT_EQ(table->RowCount(), 9999u);
  EXPECT_EQ(table->GetColumnCount(), 1u);
  EXPECT_EQ(table->ColumnName(0), "key");
  EXPECT_EQ(std::static_pointer_cast<ValueSegment<int32_t>>(table->GetChunk(0)->GetSegment(0))->GetTypedValue(0),
            30001);
  EXPECT_LT(import_operator.BytesConsumed(), object_size);
}

TEST_F(ImportOperatorTest, ParquetEmptyAndFilledProjectedResultsHaveMatchingSchema) {
  WriteSparseParquetPartitions();
  std::vector<ObjectReference> projected_objects;
  for (const int32_t partition : {0, 1}) {
    auto options = parquet_options_;
    options.row_group_ids = std::vector<int32_t>{partition};
    options.include_columns = std::vector<ColumnId>{0};
    const auto factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>(options);
    const std::vector<ObjectReference> objects = {
        ObjectReference{"MockStorage", kSparsePartitionsKey, "", options.row_group_ids},
    };
    const auto import_operator =
        std::make_shared<ImportOperator>(objects, std::vector<ColumnId>{0}, factory, ImportFormat::kParquet);
    import_operator->Execute(operator_execution_context_);

    const std::vector<std::shared_ptr<AbstractExpression>> expressions = {
        std::make_shared<CastExpression>(std::make_shared<ValueExpression>(kNullValue), DataType::kInt),
    };
    const auto projection = std::make_shared<ProjectionOperator>(import_operator, expressions);
    projection->Execute(operator_execution_context_);
    EXPECT_TRUE(projection->GetOutput()->ColumnIsNullable(0));
    EXPECT_EQ(projection->GetOutput()->RowCount(), partition == 0 ? 0u : kRowsPerFilledPartition);

    const std::string key = "projected_partition_" + std::to_string(partition);
    ExportOperator export_operator(projection, "MockStorage", key, FileFormat::kParquet, true);
    export_operator.Execute(operator_execution_context_);
    projected_objects.emplace_back("MockStorage", key);
  }

  const auto factory = std::make_shared<FormatReaderFactory<ParquetFormatReader>>();
  ImportOperator merged_import(projected_objects, {0}, factory, ImportFormat::kParquet);
  ASSERT_NO_THROW(merged_import.Execute(operator_execution_context_));
  const auto output = merged_import.GetOutput();
  ASSERT_NE(output, nullptr);
  EXPECT_EQ(output->RowCount(), kRowsPerFilledPartition);
  EXPECT_TRUE(output->ColumnIsNullable(0));
}

}  // namespace skyrise
