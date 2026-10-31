#include "compiler/pqp_generator/tpch_pqp_generator.hpp"

#include <array>
#include <map>
#include <set>
#include <tuple>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/ListObjectsV2Request.h>
#include <gtest/gtest.h>
#include <magic_enum/magic_enum.hpp>

#include "compiler/physical_query_plan/pqp_serialization.hpp"
#include "compiler/physical_query_plan/pqp_utils.hpp"
#include "constants.hpp"
#include "operator/abstract_operator.hpp"
#include "storage/backend/mock_storage.hpp"
#include "storage/formats/parquet_writer.hpp"
#include "storage/table/value_segment.hpp"
#include "testing/aws_test.hpp"

namespace skyrise {
namespace {

using Row = std::vector<AllTypeVariant>;

Aws::S3::S3ClientConfiguration DatasetClientConfig() {
  Aws::S3::S3ClientConfiguration config;
  config.region = "us-east-1";
  return config;
}

// Only dataset discovery is replaced. The generated operators read and write real Parquet in MockStorage.
class DatasetClient : public Aws::S3::S3Client {
 public:
  DatasetClient() : S3Client(Aws::Auth::AWSCredentials("test", "test"), nullptr, DatasetClientConfig()) {}

  Aws::S3::Model::ListObjectsV2Outcome ListObjectsV2(
      const Aws::S3::Model::ListObjectsV2Request& request) const override {
    EXPECT_EQ(request.GetBucket(), kS3BenchmarkDatasetsBucket);
    requested_prefixes.push_back(request.GetPrefix());
    if (fail_listing) {
      return Aws::S3::S3Error(Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied",
                                                                       "Cannot list dataset", false));
    }
    const auto found = objects.find(request.GetPrefix());
    if (found == objects.end()) {
      return Aws::S3::Model::ListObjectsV2Result();
    }
    // One object per page also checks that discovery preserves continuation tokens and ETags.
    const size_t index = request.GetContinuationToken().empty() ? 0 : std::stoul(request.GetContinuationToken());
    EXPECT_LT(index, found->second.size());
    return Aws::S3::Model::ListObjectsV2Result()
        .AddContents(found->second.at(index))
        .WithIsTruncated(index + 1 < found->second.size())
        .WithNextContinuationToken(std::to_string(index + 1));
  }

  std::map<std::string, std::vector<Aws::S3::Model::Object>> objects;
  mutable std::vector<std::string> requested_prefixes;
  bool fail_listing = false;
};

struct Lineitem {
  int32_t order_key = 1;
  int32_t supplier_key = 1;
  int32_t line_number = 1;
  float quantity = 10;
  float price = 100;
  float discount = 0;
  float tax = 0;
  std::string return_flag = "A";
  std::string line_status = "F";
  std::string ship_date = "1993-12-30";
  std::string commit_date = "1993-12-31";
  std::string receipt_date = "1994-01-01";
  std::string ship_mode = "MAIL";

  Row ToRow() const {
    return {
        order_key,    1,
        supplier_key, line_number,
        quantity,     price,
        discount,     tax,
        return_flag,  line_status,
        ship_date,    commit_date,
        receipt_date, std::string("DELIVER IN PERSON"),
        ship_mode,    std::string(""),
    };
  }
};

}  // namespace

class TpchPqpGeneratorTest : public ::testing::Test {
 protected:
  void WriteTable(const std::string& name, const std::vector<Row>& rows, const size_t file_count = 2,
                  const std::string& scale_factor = "1") {
    ASSERT_FALSE(rows.empty());
    ASSERT_GE(rows.size(), file_count);
    TableColumnDefinitions schema;
    for (size_t column = 0; column < rows.front().size(); ++column) {
      schema.emplace_back("column_" + std::to_string(column), DataTypeFromAllTypeVariant(rows.front()[column]), false);
    }
    const auto prefix = "tpc-h/standard/parquet/sf" + scale_factor + "/" + name + "/";
    for (size_t file = 0; file < file_count; ++file) {
      Segments segments;
      for (size_t column = 0; column < schema.size(); ++column) {
        // NOLINTNEXTLINE(performance-unnecessary-value-param)
        ResolveDataType(schema[column].data_type, [&](auto type) {
          const auto segment = std::make_shared<ValueSegment<decltype(type)>>();
          for (size_t row = file; row < rows.size(); row += file_count) {
            segment->Append(rows[row].at(column));
          }
          segments.push_back(segment);
        });
      }
      const auto key = prefix + std::to_string(file) + ".parquet";
      const auto writer = storage_->OpenForWriting(key);
      ParquetFormatWriter formatter(ParquetFormatWriterOptions(false));
      formatter.SetOutputHandler(
          [&](const char* data, const size_t size) { EXPECT_FALSE(writer->Write(data, size).IsError()); });
      formatter.Initialize(schema);
      formatter.ProcessChunk(std::make_shared<Chunk>(segments));
      formatter.Finalize();
      ASSERT_FALSE(writer->Close().IsError());
      client_->objects[prefix].push_back(Aws::S3::Model::Object().WithKey(key).WithETag("dummyChecksum"));
    }
  }

  void WriteLineitems(const std::vector<Lineitem>& lineitems, const size_t file_count = 2) {
    std::vector<Row> rows;
    rows.reserve(lineitems.size());
    for (const auto& lineitem : lineitems) {
      rows.push_back(lineitem.ToRow());
    }
    WriteTable("lineitem", rows, file_count);
  }

  std::vector<std::shared_ptr<PqpPipeline>> Plan(const QueryId query,
                                                 const Aws::Utils::Json::JsonValue& config = {}) const {
    return TpchPqpGenerator(query, ScaleFactor::kSf1, ObjectReference("shuffle", "run"), config, client_).GeneratePqp();
  }

  std::shared_ptr<const Table> Execute(const std::vector<std::shared_ptr<PqpPipeline>>& pipelines) const {
    const auto context = std::make_shared<OperatorExecutionContext>(
        nullptr, [this](const std::string& /*bucket*/) { return storage_; }, [this] { return scheduler_; });
    std::set<std::string> completed;
    std::set<std::string> outputs;
    std::shared_ptr<const Table> result;
    for (const auto& pipeline : pipelines) {
      SCOPED_TRACE(pipeline->Identity());
      for (const auto& predecessor : pipeline->Predecessors()) {
        EXPECT_TRUE(completed.contains(predecessor.lock()->Identity()));
      }
      for (const auto& fragment : pipeline->FragmentDefinitions()) {
        for (const auto& [identity, inputs] : fragment.identity_to_objects) {
          SCOPED_TRACE(identity);
          for (const auto& input : inputs) {
            EXPECT_FALSE(storage_->OpenForReading(input.identifier)->GetStatus().GetError().IsError())
                << input.identifier;
          }
        }
        EXPECT_TRUE(outputs.insert(fragment.target_object.identifier).second);
        // Exercise the coordinator-to-worker serialization boundary before executing every real operator.
        const auto serialized_definition = fragment.ToJson();
        const auto definition = PipelineFragmentDefinition::FromJson(serialized_definition.View());
        const auto template_plan =
            DeserializePqp(SerializePqp(pipeline->PqpPipelineFragmentTemplate()->TemplatedPlan()));
        const auto plan = PipelineFragmentTemplate(template_plan).GenerateFragmentPlan(definition);
        const auto root = plan->GetOrCreateOperatorInstance();
        for (const auto& operation : root->GetAllSubOperators()) {
          try {
            std::const_pointer_cast<AbstractOperator>(operation)->Execute(context);
          } catch (const std::exception& error) {
            Fail(pipeline->Identity() + "/" + operation->Name() + ": " + error.what());
          }
        }
        result = root->LeftInput()->GetOutput();
      }
      completed.insert(pipeline->Identity());
    }
    return result;
  }

  static void ExpectRows(const std::shared_ptr<const Table>& actual, const std::vector<std::string>& names,
                         const std::vector<Row>& expected) {
    ASSERT_NE(actual, nullptr);
    EXPECT_EQ(actual->ColumnNames(), names);
    ASSERT_EQ(actual->RowCount(), expected.size());
    size_t row = 0;
    for (ChunkId chunk_id = 0; chunk_id < actual->ChunkCount(); ++chunk_id) {
      const auto chunk = actual->GetChunk(chunk_id);
      for (ChunkOffset offset = 0; offset < chunk->Size(); ++offset, ++row) {
        ASSERT_EQ(actual->GetColumnCount(), expected[row].size());
        for (ColumnId column = 0; column < actual->GetColumnCount(); ++column) {
          SCOPED_TRACE("row " + std::to_string(row) + ", column " + std::to_string(column));
          const auto value = (*chunk->GetSegment(column))[offset];
          ASSERT_EQ(value.index(), expected[row][column].index());
          if (std::holds_alternative<double>(value)) {
            EXPECT_NEAR(std::get<double>(value), std::get<double>(expected[row][column]), 0.00001);
          } else {
            EXPECT_EQ(value, expected[row][column]);
          }
        }
      }
    }
  }

  const AwsApi aws_api_;
  const std::shared_ptr<DatasetClient> client_ = std::make_shared<DatasetClient>();
  const std::shared_ptr<MockStorage> storage_ = std::make_shared<MockStorage>();
  const std::shared_ptr<FragmentScheduler> scheduler_ = std::make_shared<FragmentScheduler>(2);
};

TEST_F(TpchPqpGeneratorTest, DatasetDiscoveryUsesScaleFactorAndRejectsUnavailableInputs) {
  for (const auto& [scale, infix] : std::vector<std::pair<ScaleFactor, std::string>>{
           {ScaleFactor::kSf1, "1"},
           {ScaleFactor::kSf10, "10"},
           {ScaleFactor::kSf100, "100"},
           {ScaleFactor::kSf1000, "1000"},
       }) {
    SCOPED_TRACE(infix);
    WriteTable("lineitem", {Lineitem().ToRow()}, 1, infix);
    const auto pipelines =
        TpchPqpGenerator(QueryId::kTpchQ6, scale, ObjectReference("shuffle", "run"), {}, client_).GeneratePqp();
    ASSERT_FALSE(pipelines.empty());
    EXPECT_EQ(client_->requested_prefixes.back(), "tpc-h/standard/parquet/sf" + infix + "/lineitem/");
    const auto& input = pipelines.front()->FragmentDefinitions().front().identity_to_objects.begin()->second.front();
    EXPECT_EQ(input.etag, "dummyChecksum");
  }
  client_->objects.clear();
  EXPECT_THROW(Plan(QueryId::kTpchQ6), std::logic_error);
  client_->fail_listing = true;
  EXPECT_THROW(Plan(QueryId::kTpchQ6), std::logic_error);
  EXPECT_THROW(Plan(QueryId::kEtlCopyTpchOrders), std::logic_error);
}

// Every TPC-H plan is generated (no execution) against a listing of all eight tables, with partitioned joins, with
// broadcast joins, and in every plan shape, and every pipeline template survives a serialization round trip. This
// exercises the per-query generators and the shared builders without AWS.
class TpchPlanGenerationTest : public TpchPqpGeneratorTest {
 protected:
  void SetUp() override {
    TpchPqpGeneratorTest::SetUp();
    for (const auto* table : {"lineitem", "orders", "partsupp", "part", "customer", "supplier", "nation", "region"}) {
      const std::string prefix = std::string("tpc-h/standard/parquet/sf1/") + table + "/";
      for (size_t file = 0; file < 3; ++file) {
        client_->objects[prefix].push_back(
            Aws::S3::Model::Object().WithKey(prefix + std::to_string(file) + ".parquet").WithETag("dummyChecksum"));
      }
    }
  }

  static std::vector<QueryId> TpchQueries() {
    std::vector<QueryId> queries;
    for (const auto query : magic_enum::enum_values<QueryId>()) {
      const auto name = std::string(magic_enum::enum_name(query));
      if (name.starts_with("kTpchQ")) {
        queries.push_back(query);
      }
    }
    return queries;
  }

  void ExpectGenerated(const QueryId query, const Aws::Utils::Json::JsonValue& config) const {
    const auto pipelines = Plan(query, config);
    ASSERT_FALSE(pipelines.empty()) << magic_enum::enum_name(query);
    for (const auto& pipeline : pipelines) {
      EXPECT_FALSE(pipeline->FragmentDefinitions().empty()) << pipeline->Identity();
      const auto serialized = SerializePqp(pipeline->PqpPipelineFragmentTemplate()->TemplatedPlan());
      EXPECT_EQ(SerializePqp(DeserializePqp(serialized)), serialized) << pipeline->Identity();
    }
  }
};

TEST_F(TpchPlanGenerationTest, GeneratesEveryQueryWithPartitionedJoins) {
  for (const auto query : TpchQueries()) {
    ExpectGenerated(query, {});
  }
}

TEST_F(TpchPlanGenerationTest, GeneratesEveryQueryWithBroadcastJoins) {
  // The joins that accept kBroadcastHashJoin per query. Queries that hardcode their join algorithm are covered by the
  // partitioned test above.
  const std::vector<std::pair<QueryId, std::vector<std::string>>> broadcast_joins = {
      {QueryId::kTpchQ2, {"pipeline-4", "pipeline-5"}},
      {QueryId::kTpchQ4, {"pipeline-3"}},
      {QueryId::kTpchQ9, {"pipeline-3", "pipeline-5", "pipeline-7"}},
      {QueryId::kTpchQ10, {"pipeline-3"}},
      {QueryId::kTpchQ11, {"pipeline-3"}},
      {QueryId::kTpchQ13, {"pipeline-3"}},
      {QueryId::kTpchQ14, {"pipeline-3"}},
      {QueryId::kTpchQ16, {"pipeline-3", "pipeline-5"}},
      {QueryId::kTpchQ19, {"pipeline-3"}},
      {QueryId::kTpchQ20, {"pipeline-3", "pipeline-5", "pipeline-8"}},
      {QueryId::kTpchQ21, {"pipeline-10"}},
      {QueryId::kTpchQ22, {"pipeline-3"}},
  };
  for (const auto& [query, pipelines] : broadcast_joins) {
    Aws::Utils::Json::JsonValue config;
    for (const auto& pipeline : pipelines) {
      config.WithObject(pipeline, Aws::Utils::Json::JsonValue().WithString("join_algorithm", "kBroadcastHashJoin"));
    }
    ExpectGenerated(query, config);
  }
}

TEST_F(TpchPlanGenerationTest, GeneratesEveryPlanShape) {
  const std::vector<std::pair<QueryId, std::vector<std::string>>> shapes = {
      {QueryId::kTpchQ5, {"left_deep", "bushy"}},
      {QueryId::kTpchQ8, {"left_deep", "orders_first"}},
      {QueryId::kTpchQ9, {"left_deep", "bushy"}},
  };
  for (const auto& [query, names] : shapes) {
    for (const auto& name : names) {
      ExpectGenerated(query, Aws::Utils::Json::JsonValue().WithString("plan_shape", name));
    }
  }
}

TEST_F(TpchPqpGeneratorTest, Q1CombinesUnevenPartialAggregatesAndIncludesTheCutoffDate) {
  WriteLineitems({
      {.quantity = 10, .price = 100, .discount = 0.25f, .ship_date = "1998-09-02"},
      {.quantity = 20, .price = 200, .ship_date = "1998-01-01"},
      {.quantity = 30, .price = 400, .discount = 0.5f, .tax = 0.25f},
      {.quantity = 8, .price = 80, .return_flag = "R", .line_status = "O"},
      {.quantity = 100, .price = 1000, .ship_date = "1998-09-03"},
  });
  const auto config = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-1", Aws::Utils::Json::JsonValue().WithInt64("worker_count", 8));
  const auto pipelines = Plan(QueryId::kTpchQ1, config);
  ASSERT_EQ(pipelines.size(), 2);
  EXPECT_EQ(pipelines.front()->FragmentDefinitions().size(), 2);
  // Capping eight requested workers to two files must also remove nonexistent outputs from the successor.
  ASSERT_EQ(pipelines.back()->FragmentDefinitions().front().identity_to_objects.size(), 1);
  EXPECT_EQ(pipelines.back()->FragmentDefinitions().front().identity_to_objects.begin()->second.size(), 2);
  ExpectRows(Execute(pipelines),
             {
                 "l_returnflag",
                 "l_linestatus",
                 "sum_qty",
                 "sum_base_price",
                 "sum_disc_price",
                 "sum_charge",
                 "avg_qty",
                 "avg_price",
                 "avg_disc",
                 "count_order",
             },
             {
                 {std::string("A"), std::string("F"), 60.0, 700.0, 475.0, 525.0, 20.0, 700.0 / 3, 0.25, int64_t{3}},
                 {std::string("R"), std::string("O"), 8.0, 80.0, 80.0, 80.0, 8.0, 80.0, 0.0, int64_t{1}},
             });
}

TEST_F(TpchPqpGeneratorTest, Q6ChecksDateDiscountAndQuantityBoundariesAcrossFiles) {
  WriteLineitems({
      {.quantity = 23, .price = 100, .discount = 0.05f, .ship_date = "1994-01-01"},
      {.price = 200, .discount = 0.07f, .ship_date = "1994-12-31"},
      {.quantity = 24, .discount = 0.06f, .ship_date = "1994-06-01"},
      {.discount = 0.06f, .ship_date = "1993-12-31"},
      {.discount = 0.06f, .ship_date = "1995-01-01"},
      {.discount = 0.049f, .ship_date = "1994-06-01"},
      {.discount = 0.071f, .ship_date = "1994-06-01"},
  });
  for (const int workers : {1, 2, 8}) {
    SCOPED_TRACE(workers);
    const auto config = Aws::Utils::Json::JsonValue().WithObject(
        "pipeline-1", Aws::Utils::Json::JsonValue().WithInt64("worker_count", workers));
    ExpectRows(Execute(Plan(QueryId::kTpchQ6, config)), {"revenue"}, {{19.0}});
  }
}

class TpchQ12GeneratorTest : public TpchPqpGeneratorTest, public ::testing::WithParamInterface<JoinAlgorithm> {};

TEST_P(TpchQ12GeneratorTest, JoinsAndCountsWithTheRequestedAlgorithm) {
  WriteLineitems({
      {.order_key = 1},
      {.order_key = 1},
      {.order_key = 2},
      {.order_key = 3},
      {.order_key = 4, .ship_mode = "SHIP"},
      {.order_key = 2, .ship_mode = "SHIP"},
      {.order_key = 1, .receipt_date = "1995-01-01"},
      {.order_key = 1, .receipt_date = "1993-12-31"},
      {.order_key = 1, .ship_date = "1993-12-31"},
      {.order_key = 1, .commit_date = "1994-01-01"},
      {.order_key = 1, .ship_mode = "AIR"},
      {.order_key = 999},
  });
  WriteTable("orders", {
                           {1, 1, std::string("O"), 100.0f, std::string("1993-01-01"), std::string("1-URGENT")},
                           {2, 1, std::string("O"), 100.0f, std::string("1993-01-01"), std::string("2-HIGH")},
                           {3, 1, std::string("O"), 100.0f, std::string("1993-01-01"), std::string("3-MEDIUM")},
                           {4, 1, std::string("O"), 100.0f, std::string("1993-01-01"), std::string("5-LOW")},
                       });
  auto config = Aws::Utils::Json::JsonValue();
  for (const auto* pipeline : {"pipeline-1", "pipeline-2", "pipeline-3"}) {
    config.WithObject(pipeline, Aws::Utils::Json::JsonValue()
                                    .WithInt64("worker_count", 2)
                                    .WithString("join_algorithm", std::string(magic_enum::enum_name(GetParam()))));
  }
  const auto pipelines = Plan(QueryId::kTpchQ12, config);
  const bool broadcast = GetParam() == JoinAlgorithm::kBroadcastHashJoin;
  ASSERT_EQ(pipelines.size(), broadcast ? 3 : 4);
  const auto& join_pipeline = pipelines[pipelines.size() - 2];
  EXPECT_EQ(join_pipeline->Predecessors().size(), broadcast ? 1 : 2);
  size_t joins = 0;
  VisitPqp(join_pipeline->PqpPipelineFragmentTemplate()->TemplatedPlan(), [&](const auto& proxy) {
    if (proxy->RequiresRightInput()) {
      ++joins;
      EXPECT_EQ(proxy->Type(),
                GetParam() == JoinAlgorithm::kSortMergeJoin ? OperatorType::kSortMergeJoin : OperatorType::kHashJoin);
    }
    return PqpVisitation::kVisitInputs;
  });
  EXPECT_EQ(joins, 1);
  const auto& fragments = join_pipeline->FragmentDefinitions();
  ASSERT_EQ(fragments.size(), 2);
  for (size_t worker = 0; worker < fragments.size(); ++worker) {
    for (const auto& [identity, objects] : fragments[worker].identity_to_objects) {
      SCOPED_TRACE(identity);
      for (const auto& object : objects) {
        if (broadcast) {
          EXPECT_FALSE(object.partitions.has_value());
        } else {
          ASSERT_TRUE(object.partitions.has_value());
          EXPECT_EQ(*object.partitions, (std::vector<int32_t>{static_cast<int32_t>(worker)}));
        }
      }
    }
  }
  ExpectRows(Execute(pipelines), {"l_shipmode", "high_line_count", "low_line_count"},
             {{std::string("MAIL"), int64_t{3}, int64_t{1}}, {std::string("SHIP"), int64_t{1}, int64_t{1}}});
}

INSTANTIATE_TEST_SUITE_P(JoinAlgorithms, TpchQ12GeneratorTest,
                         ::testing::Values(JoinAlgorithm::kPartitionedHashJoin, JoinAlgorithm::kBroadcastHashJoin,
                                           JoinAlgorithm::kSortMergeJoin));

class TpchQ20GeneratorTest : public TpchPqpGeneratorTest,
                             public ::testing::WithParamInterface<std::tuple<JoinAlgorithm, JoinAlgorithm>> {};

TEST_P(TpchQ20GeneratorTest, CombinesShippedQuantitiesBeforeComparingStock) {
  WriteTable("part", {{int32_t{1}, std::string("forest green")}}, 1);
  // Every supplier's quantity is split across the two scan workers. Supplier 1 has too little stock, supplier 2
  // has enough, and supplier 3 has exactly half the shipped quantity and must fail the strict comparison.
  WriteLineitems({
      {.order_key = 1, .supplier_key = 1, .quantity = 40, .ship_date = "1994-06-01"},
      {.order_key = 2, .supplier_key = 1, .quantity = 40, .ship_date = "1994-06-02"},
      {.order_key = 3, .supplier_key = 2, .quantity = 20, .ship_date = "1994-06-01"},
      {.order_key = 4, .supplier_key = 2, .quantity = 40, .ship_date = "1994-06-02"},
      {.order_key = 5, .supplier_key = 3, .quantity = 40, .ship_date = "1994-06-01"},
      {.order_key = 6, .supplier_key = 3, .quantity = 40, .ship_date = "1994-06-02"},
  });
  WriteTable("partsupp", {
                             {int32_t{1}, int32_t{1}, int32_t{30}},
                             {int32_t{1}, int32_t{2}, int32_t{40}},
                             {int32_t{1}, int32_t{3}, int32_t{40}},
                         });
  WriteTable("nation", {{int32_t{0}, std::string("CANADA")}}, 1);
  WriteTable("supplier",
             {
                 {int32_t{1}, std::string("Supplier#000000001"), std::string("address 1"), int32_t{0}},
                 {int32_t{2}, std::string("Supplier#000000002"), std::string("address 2"), int32_t{0}},
                 {int32_t{3}, std::string("Supplier#000000003"), std::string("address 3"), int32_t{0}},
             },
             1);

  const auto& [part_algorithm, stock_algorithm] = GetParam();
  const auto config =
      Aws::Utils::Json::JsonValue()
          .WithObject("pipeline-2", Aws::Utils::Json::JsonValue().WithInt64("worker_count", 2))
          .WithObject("pipeline-3",
                      Aws::Utils::Json::JsonValue()
                          .WithInt64("worker_count", 2)
                          .WithString("join_algorithm", std::string(magic_enum::enum_name(part_algorithm))))
          .WithObject("pipeline-4", Aws::Utils::Json::JsonValue().WithInt64("worker_count", 2))
          .WithObject("pipeline-5",
                      Aws::Utils::Json::JsonValue()
                          .WithInt64("worker_count", 2)
                          .WithString("join_algorithm", std::string(magic_enum::enum_name(stock_algorithm))));
  ExpectRows(Execute(Plan(QueryId::kTpchQ20, config)), {"s_name", "s_address"},
             {{std::string("Supplier#000000002"), std::string("address 2")}});
}

INSTANTIATE_TEST_SUITE_P(
    JoinAlgorithms, TpchQ20GeneratorTest,
    ::testing::Combine(::testing::Values(JoinAlgorithm::kPartitionedHashJoin, JoinAlgorithm::kBroadcastHashJoin,
                                         JoinAlgorithm::kSortMergeJoin),
                       ::testing::Values(JoinAlgorithm::kPartitionedHashJoin, JoinAlgorithm::kBroadcastHashJoin,
                                         JoinAlgorithm::kSortMergeJoin)));

TEST_F(TpchPqpGeneratorTest, Q21KeepsAllOrdersAfterRightAggregation) {
  // Sparse order keys avoid the aggregate's dense-key shortcut, which happens to emit sorted groups. Two upstream
  // workers feed one join worker, so aggregating their separately sorted chunks can change the key order.
  constexpr std::array<int32_t, 4> kOrderKeys = {1, 2, 33, 34};
  std::vector<Lineitem> lineitems;
  lineitems.reserve(kOrderKeys.size() * 2);
  std::vector<Row> orders;
  orders.reserve(kOrderKeys.size());
  for (const auto order_key : kOrderKeys) {
    lineitems.push_back({.order_key = order_key});
    lineitems.push_back({.order_key = order_key, .supplier_key = 2, .line_number = 2, .receipt_date = "1993-12-31"});
    orders.push_back({order_key, int32_t{1}, std::string("F")});
  }
  WriteLineitems(lineitems);
  WriteTable("orders", orders);
  WriteTable("nation", {{int32_t{0}, std::string("SAUDI ARABIA")}}, 1);
  WriteTable("supplier",
             {
                 {int32_t{1}, std::string("Supplier#000000001"), std::string("address 1"), int32_t{0}},
                 {int32_t{2}, std::string("Supplier#000000002"), std::string("address 2"), int32_t{0}},
             },
             1);
  Aws::Utils::Json::JsonValue config;
  for (const auto* pipeline : {"pipeline-1", "pipeline-2", "pipeline-3", "pipeline-4"}) {
    config.WithObject(pipeline, Aws::Utils::Json::JsonValue().WithInt64("worker_count", 2));
  }
  for (const auto algorithm :
       {JoinAlgorithm::kPartitionedHashJoin, JoinAlgorithm::kBroadcastHashJoin, JoinAlgorithm::kSortMergeJoin}) {
    SCOPED_TRACE(magic_enum::enum_name(algorithm));
    config.WithObject("pipeline-5", Aws::Utils::Json::JsonValue().WithString(
                                        "join_algorithm", std::string(magic_enum::enum_name(algorithm))));
    const auto result = Execute(Plan(QueryId::kTpchQ21, config));
    ASSERT_EQ(result->RowCount(), 1);
    ASSERT_EQ(result->GetColumnCount(), 2);
    EXPECT_EQ(std::get<std::string>((*result->GetChunk(0)->GetSegment(0))[0]), "Supplier#000000001");
    EXPECT_EQ(std::get<int64_t>((*result->GetChunk(0)->GetSegment(1))[0]), 4);
  }
}

}  // namespace skyrise
