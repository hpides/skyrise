#include <algorithm>
#include <array>
#include <cmath>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include <aws/lambda/model/InvokeRequest.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <gtest/gtest.h>
#include <magic_enum/magic_enum.hpp>

#include "client/coordinator_client.hpp"
#include "compiler/pqp_generator/tpch_pqp_generator.hpp"
#include "function/function_utils.hpp"
#include "scheduler/coordinator/pqp_pipeline_scheduler.hpp"
#include "storage/backend/s3_storage.hpp"
#include "testing/aws_test.hpp"
#include "testing/load_table.hpp"

namespace skyrise {

namespace {

// Relative-tolerance comparison for floating-point aggregate columns. Skyrise accumulates sums as float and writes
// full-precision output, so exact matches against the decimal reference values do not hold; ~4-5 significant digits
// survive, and 1e-4 relative tolerance still catches real regressions (e.g. a wrong column or a missing summand).
bool RelClose(double actual, double expected, double relative_tolerance = 1e-4) {
  const double allowed = std::abs(expected) * relative_tolerance;
  return std::abs(actual - expected) <= allowed;
}

// Read cell (row, column) of a CSV result chunk as a string. All CsvFormatReader columns are strings.
std::string Cell(const Chunk& chunk, ColumnId column, ChunkOffset row) {
  return std::get<std::string>((*chunk.GetSegment(column))[row]);
}

// Splits a result line at the first (field_count - 1) separators, so that separators inside the last field are kept.
std::vector<std::string> SplitFields(const std::string& line, const size_t field_count) {
  std::vector<std::string> fields;
  size_t offset = 0;
  while (fields.size() + 1 < field_count) {
    const size_t separator_position = line.find(';', offset);
    if (separator_position == std::string::npos) {
      break;
    }
    fields.push_back(line.substr(offset, separator_position - offset));
    offset = separator_position + 1;
  }
  fields.push_back(line.substr(offset));
  return fields;
}

}  // namespace

class AwsSystemBenchmarkTest : public ::testing::Test {
 protected:
  void SetUp() override {
    client_ = std::make_shared<CoordinatorClient>();
    coordinator_function_name_ = GetUniqueName(kCoordinatorFunctionName);
    worker_function_name_ = GetUniqueName(kWorkerFunctionName);
    const size_t vcpus_per_worker_function_count = 4;

    UploadFunctions(client_->GetIamClient(), client_->GetLambdaClient(),
                    std::vector<FunctionConfig>{
                        {
                            GetFunctionZipFilePath(kCoordinatorBinaryName),
                            coordinator_function_name_,
                            kLambdaMaximumMemorySizeMb,
                            true,
                            false,
                        },
                        {
                            GetFunctionZipFilePath(kWorkerBinaryName),
                            worker_function_name_,
                            static_cast<size_t>(vcpus_per_worker_function_count * kLambdaVcpuEquivalentMemorySizeMb),
                            true,
                            false,
                        },
                    },
                    false, client_->GetSqsClient());
  }

  void TearDown() override {
    DeleteFunction(client_->GetLambdaClient(), worker_function_name_, client_->GetSqsClient());
    DeleteFunction(client_->GetLambdaClient(), coordinator_function_name_, client_->GetSqsClient());
  }

  // Per-pipeline configuration that selects the broadcast hash join for the given pipelines (all other keys keep their
  // defaults). Used to run every plan in both join modes.
  static Aws::Utils::Json::JsonValue BroadcastJoinConfiguration(const std::vector<std::string>& pipeline_ids) {
    Aws::Utils::Json::JsonValue configuration;
    for (const auto& pipeline_id : pipeline_ids) {
      configuration.WithObject(
          pipeline_id, Aws::Utils::Json::JsonValue().WithString(
                           "join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
    }
    return configuration;
  }

  static Aws::Utils::Json::JsonValue PlanShapeConfiguration(const std::string& plan_shape) {
    return Aws::Utils::Json::JsonValue().WithString("plan_shape", plan_shape);
  }

  ObjectReference RunQuery(
      const CompilerName& compiler_name, const QueryId& query_id, const ScaleFactor& scale_factor,
      const Aws::Utils::Json::JsonValue& query_configuration = Aws::Utils::Json::JsonValue()) const {
    auto invoke_request = Aws::Lambda::Model::InvokeRequest()
                              .WithFunctionName(coordinator_function_name_)
                              .WithInvocationType(Aws::Lambda::Model::InvocationType::RequestResponse);
    const Aws::Utils::Json::JsonValue payload =
        Aws::Utils::Json::JsonValue()
            .WithString(kCoordinatorRequestCompilerNameAttribute, std::string(magic_enum::enum_name(compiler_name)))
            .WithString(kCoordinatorRequestQueryPlanAttribute, std::string(magic_enum::enum_name(query_id)))
            .WithString(kCoordinatorRequestScaleFactorAttribute, std::string(magic_enum::enum_name(scale_factor)))
            .WithObject(kCoordinatorRequestShuffleStorageAttribute,
                        ObjectReference(kSkyriseTestBucket, GetUniqueName("SystemBenchmarkTest." +
                                                                          std::string(magic_enum::enum_name(query_id))))
                            .ToJson())
            .WithString(kCoordinatorRequestWorkerFunctionAttribute, worker_function_name_)
            .WithObject(kCoordinatorRequestQueryConfigurationAttribute, query_configuration);
    const auto request_payload_stream = std::make_shared<std::stringstream>(payload.View().WriteCompact());
    invoke_request.SetBody(request_payload_stream);

    const auto response = client_->GetLambdaClient()->Invoke(invoke_request);
    EXPECT_TRUE(response.IsSuccess());
    auto& response_payload_stream = response.GetResult().GetPayload();
    auto const response_payload = Aws::Utils::Json::JsonValue(response_payload_stream);
    return ObjectReference::FromJson(response_payload.View().GetObject(kCoordinatorResponseResultObjectAttribute));
  }

  // Reads a query result object as raw lines (header excluded). Needed where CsvFormatReader cannot be used: the CSV
  // format has no escaping, so a free-text column that contains the field separator breaks parsing. TPC-H comments
  // may contain ';'.
  std::vector<std::string> ReadResultLines(const ObjectReference& query_result) const {
    auto outcome = client_->GetS3Client()->GetObject(
        Aws::S3::Model::GetObjectRequest().WithBucket(query_result.bucket_name).WithKey(query_result.identifier));
    Assert(outcome.IsSuccess(), "Cannot open query result: " + outcome.GetError().GetMessage());
    std::stringstream content;
    content << outcome.GetResult().GetBody().rdbuf();
    std::vector<std::string> lines;
    std::string line;
    std::getline(content, line);  // Header.
    while (std::getline(content, line)) {
      if (!line.empty()) {
        lines.push_back(line);
      }
    }
    return lines;
  }

  std::shared_ptr<CsvFormatReader> OpenResultReader(const ObjectReference& query_result) const {
    const auto storage = std::make_shared<S3Storage>(client_->GetS3Client(), query_result.bucket_name);
    const auto format_reader = BuildFormatReader<CsvFormatReader>(storage, query_result.identifier);
    Assert(!format_reader->HasError() && format_reader->HasNext(), "Cannot open query result.");
    return format_reader;
  }

  bool VerifyEtlCopyTpchOrders(const ScaleFactor& scale_factor, const ObjectReference& query_result) const {
    const auto storage = std::make_shared<S3Storage>(client_->GetS3Client(), query_result.bucket_name);
    const auto format_reader = BuildFormatReader<CsvFormatReader>(storage, query_result.identifier);
    Assert(!format_reader->HasError() && format_reader->HasNext(), "Cannot open query result.");
    static_cast<void>(format_reader->Next());
    size_t object_count = 0;
    switch (scale_factor) {
      case ScaleFactor::kSf1: {
        object_count = 1;
      } break;
      case ScaleFactor::kSf10: {
        object_count = 3;
      } break;
      case ScaleFactor::kSf100: {
        object_count = 25;
      } break;
      case ScaleFactor::kSf1000: {
        object_count = 249;
      }
    }
    const std::string output_prefix = query_result.identifier.substr(0, query_result.identifier.find_last_of('/') + 1);
    const auto [objects, error] = storage->List(output_prefix);
    Assert(!error.IsError(), error.GetMessage());
    for (size_t i = 0; i < object_count; ++i) {
      const auto fragment_prefix = output_prefix + std::to_string(i) + "-";
      // Duplicate invocations can leave multiple immutable outputs for one fragment. Verify each fragment,
      // rather than the total number of files or the original planned names.
      if (!std::any_of(objects.cbegin(), objects.cend(), [&fragment_prefix](const auto& object) {
            return object.GetIdentifier().starts_with(fragment_prefix) && object.GetIdentifier().ends_with(".csv");
          })) {
        return false;
      }
    }
    return true;
  }

  const AwsApi aws_api_;
  std::shared_ptr<CoordinatorClient> client_;
  std::string coordinator_function_name_;
  std::string worker_function_name_;
};

TEST_F(AwsSystemBenchmarkTest, EtlCopyTpchOrders) {
  EXPECT_TRUE(VerifyEtlCopyTpchOrders(ScaleFactor::kSf1,
                                      RunQuery(CompilerName::kEtl, QueryId::kEtlCopyTpchOrders, ScaleFactor::kSf1)));
}

// Query 1.
namespace {

bool VerifyTpchQ1(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // TPC-H Q1 pricing summary report: 4 groups, sorted by (l_returnflag, l_linestatus). Skyrise output columns:
  // [l_returnflag, l_linestatus, sum_qty, sum_base_price, sum_disc_price, sum_charge, avg_qty, avg_price,
  // avg_disc, count_order]. Reference values are Apache Impala's TPC-H SF1 results (tpch-q1.test).
  Assert(chunk->GetColumnCount() == 10 && chunk->Size() == 4, "Query result is malformed.");
  struct Q1Row {
    std::string returnflag;
    std::string linestatus;
    double sum_qty;
    double sum_base_price;
    double sum_disc_price;
    double sum_charge;
    double avg_qty;
    double avg_price;
    double avg_disc;
    int64_t count_order;
  };
  const std::array<Q1Row, 4> expected = {
      {
          {
              .returnflag = "A",
              .linestatus = "F",
              .sum_qty = 37734107,
              .sum_base_price = 56586554400.73,
              .sum_disc_price = 53758257134.87,
              .sum_charge = 55909065222.83,
              .avg_qty = 25.52,
              .avg_price = 38273.13,
              .avg_disc = 0.05,
              .count_order = 1478493,
          },
          {
              .returnflag = "N",
              .linestatus = "F",
              .sum_qty = 991417,
              .sum_base_price = 1487504710.38,
              .sum_disc_price = 1413082168.05,
              .sum_charge = 1469649223.19,
              .avg_qty = 25.52,
              .avg_price = 38284.47,
              .avg_disc = 0.05,
              .count_order = 38854,
          },
          {
              .returnflag = "N",
              .linestatus = "O",
              .sum_qty = 74476040,
              .sum_base_price = 111701729697.74,
              .sum_disc_price = 106118230307.61,
              .sum_charge = 110367043872.50,
              .avg_qty = 25.50,
              .avg_price = 38249.12,
              .avg_disc = 0.05,
              .count_order = 2920374,
          },
          {
              .returnflag = "R",
              .linestatus = "F",
              .sum_qty = 37719753,
              .sum_base_price = 56568041380.90,
              .sum_disc_price = 53741292684.60,
              .sum_charge = 55889619119.83,
              .avg_qty = 25.51,
              .avg_price = 38250.85,
              .avg_disc = 0.05,
              .count_order = 1478870,
          },
      },
  };
  bool success = true;
  for (ChunkOffset row = 0; row < 4; ++row) {
    const auto& e = expected[row];
    // The four sum_* columns are large, so 1e-4 relative tolerance covers both float accumulation and the
    // reference's 2-decimal rounding. The three avg_* columns are small (~0.05 to ~38k) and the reference
    // rounds them to 2 decimals, so compare them with an absolute tolerance of 0.01 (one unit in the reference's
    // last decimal) instead of relative.
    success = success && Cell(*chunk, 0, row) == e.returnflag && Cell(*chunk, 1, row) == e.linestatus &&
              RelClose(std::stod(Cell(*chunk, 2, row)), e.sum_qty) &&
              RelClose(std::stod(Cell(*chunk, 3, row)), e.sum_base_price) &&
              RelClose(std::stod(Cell(*chunk, 4, row)), e.sum_disc_price) &&
              RelClose(std::stod(Cell(*chunk, 5, row)), e.sum_charge) &&
              std::abs(std::stod(Cell(*chunk, 6, row)) - e.avg_qty) <= 0.01 &&
              std::abs(std::stod(Cell(*chunk, 7, row)) - e.avg_price) <= 0.01 &&
              std::abs(std::stod(Cell(*chunk, 8, row)) - e.avg_disc) <= 0.01 &&
              std::stoll(Cell(*chunk, 9, row)) == e.count_order;
  }
  return success;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ1) {
  EXPECT_TRUE(VerifyTpchQ1(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ1, ScaleFactor::kSf1))));
}

// Query 2.
namespace {

// 100 rows at SF1, sorted by s_acctbal desc, n_name, s_name, p_partkey. Reference values from DuckDB's TPC-H
// extension. s_address and s_comment are generator-dependent free text (and s_comment can contain ';'), so the
// lines are split into 8 fields and only the other columns are compared.
bool VerifyTpchQ2(const std::vector<std::string>& lines) {
  struct Q2Row {
    double s_acctbal;
    std::string s_name;
    std::string n_name;
    std::string p_partkey;
    std::string p_mfgr;
    std::string s_phone;
  };
  const std::array<std::pair<size_t, Q2Row>, 4> expected = {
      std::pair{0,
                Q2Row{
                    .s_acctbal = 9938.53,
                    .s_name = "Supplier#000005359",
                    .n_name = "UNITED KINGDOM",
                    .p_partkey = "185358",
                    .p_mfgr = "Manufacturer#4",
                    .s_phone = "33-429-790-6131",
                }},
      std::pair{1,
                Q2Row{
                    .s_acctbal = 9937.84,
                    .s_name = "Supplier#000005969",
                    .n_name = "ROMANIA",
                    .p_partkey = "108438",
                    .p_mfgr = "Manufacturer#1",
                    .s_phone = "29-520-692-3537",
                }},
      std::pair{2,
                Q2Row{
                    .s_acctbal = 9936.22,
                    .s_name = "Supplier#000005250",
                    .n_name = "UNITED KINGDOM",
                    .p_partkey = "249",
                    .p_mfgr = "Manufacturer#4",
                    .s_phone = "33-320-228-2957",
                }},
      std::pair{99,
                Q2Row{
                    .s_acctbal = 7843.52,
                    .s_name = "Supplier#000006683",
                    .n_name = "FRANCE",
                    .p_partkey = "11680",
                    .p_mfgr = "Manufacturer#4",
                    .s_phone = "16-464-517-8943",
                }},
  };
  if (lines.size() != 100) {
    return false;
  }
  return std::ranges::all_of(expected, [&lines](const auto& entry) {
    const auto& [row, e] = entry;
    const auto fields = SplitFields(lines[row], 8);
    return fields.size() == 8 && RelClose(std::stod(fields[0]), e.s_acctbal) && fields[1] == e.s_name &&
           fields[2] == e.n_name && fields[3] == e.p_partkey && fields[4] == e.p_mfgr && fields[6] == e.s_phone;
  });
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ2) {
  EXPECT_TRUE(VerifyTpchQ2(ReadResultLines(RunQuery(CompilerName::kTpch, QueryId::kTpchQ2, ScaleFactor::kSf1))));
}

// Query 3.
namespace {

bool VerifyTpchQ3(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // TPC-H Q3 returns the top 10 unshipped orders with the highest revenue, with columns
  // (l_orderkey, revenue, o_orderdate, o_shippriority), sorted by revenue desc. Reference values are Apache
  // Impala's TPC-H SF1 results (tpch-q3.test).
  Assert(chunk->GetColumnCount() == 4 && chunk->Size() == 10, "Query result is malformed.");
  struct Q3Row {
    int64_t orderkey;
    double revenue;
    std::string orderdate;
  };
  const std::array<Q3Row, 10> expected = {
      {
          {.orderkey = 2456423, .revenue = 406181.0111, .orderdate = "1995-03-05"},
          {.orderkey = 3459808, .revenue = 405838.6989, .orderdate = "1995-03-04"},
          {.orderkey = 492164, .revenue = 390324.0610, .orderdate = "1995-02-19"},
          {.orderkey = 1188320, .revenue = 384537.9359, .orderdate = "1995-03-09"},
          {.orderkey = 2435712, .revenue = 378673.0558, .orderdate = "1995-02-26"},
          {.orderkey = 4878020, .revenue = 378376.7952, .orderdate = "1995-03-12"},
          {.orderkey = 5521732, .revenue = 375153.9215, .orderdate = "1995-03-13"},
          {.orderkey = 2628192, .revenue = 373133.3094, .orderdate = "1995-02-22"},
          {.orderkey = 993600, .revenue = 371407.4595, .orderdate = "1995-03-05"},
          {.orderkey = 2300070, .revenue = 367371.1452, .orderdate = "1995-03-13"},
      },
  };
  bool success = true;
  for (ChunkOffset row = 0; row < 10; ++row) {
    const auto& e = expected[row];
    success = success && std::stoll(Cell(*chunk, 0, row)) == e.orderkey &&
              RelClose(std::stod(Cell(*chunk, 1, row)), e.revenue) && Cell(*chunk, 2, row) == e.orderdate &&
              std::stoll(Cell(*chunk, 3, row)) == 0 /* o_shippriority */;
  }
  return success;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ3) {
  EXPECT_TRUE(VerifyTpchQ3(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ3, ScaleFactor::kSf1))));
}

// Query 4.
namespace {

bool VerifyTpchQ4(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 2 && chunk->Size() == 5, "Query result is malformed.");
  const auto o_orderpriority = std::static_pointer_cast<ValueSegment<std::string>>(chunk->GetSegment(0));
  const auto order_count = std::static_pointer_cast<ValueSegment<std::string>>(chunk->GetSegment(1));
  // TPC-H reference answer set, SF1, in o_orderpriority order.
  struct ExpectedRow {
    std::string o_orderpriority;
    long order_count;
  };
  const std::vector<ExpectedRow> expected = {
      {.o_orderpriority = "1-URGENT", .order_count = 10594},
      {.o_orderpriority = "2-HIGH", .order_count = 10476},
      {.o_orderpriority = "3-MEDIUM", .order_count = 10410},
      {.o_orderpriority = "4-NOT SPECIFIED", .order_count = 10556},
      {.o_orderpriority = "5-LOW", .order_count = 10487},
  };
  for (size_t row = 0; row < expected.size(); ++row) {
    if (o_orderpriority->Get(row) != expected[row].o_orderpriority ||
        std::stol(order_count->Get(row)) != expected[row].order_count) {
      return false;
    }
  }
  return true;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ4) {
  EXPECT_TRUE(VerifyTpchQ4(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ4, ScaleFactor::kSf1))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ4BroadcastJoin) {
  EXPECT_TRUE(VerifyTpchQ4(*OpenResultReader(
      RunQuery(CompilerName::kTpch, QueryId::kTpchQ4, ScaleFactor::kSf1, BroadcastJoinConfiguration({"pipeline-3"})))));
}

// Query 5.
namespace {

bool VerifyTpchQ5(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // TPC-H Q5 returns the revenue per nation in the ASIA region (5 nations), with columns (n_name, revenue),
  // sorted by revenue desc. Reference values are Apache Impala's TPC-H SF1 results (tpch-q5.test).
  Assert(chunk->GetColumnCount() == 2 && chunk->Size() == 5, "Query result is malformed.");
  struct Q5Row {
    std::string nation;
    double revenue;
  };
  const std::array<Q5Row, 5> expected = {
      {
          {.nation = "INDONESIA", .revenue = 55502041.1697},
          {.nation = "VIETNAM", .revenue = 55295086.9967},
          {.nation = "CHINA", .revenue = 53724494.2566},
          {.nation = "INDIA", .revenue = 52035512.0002},
          {.nation = "JAPAN", .revenue = 45410175.6954},
      },
  };
  bool success = true;
  for (ChunkOffset row = 0; row < 5; ++row) {
    const auto& e = expected[row];
    success = success && Cell(*chunk, 0, row) == e.nation && RelClose(std::stod(Cell(*chunk, 1, row)), e.revenue);
  }
  return success;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ5) {
  EXPECT_TRUE(VerifyTpchQ5(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ5, ScaleFactor::kSf1))));
}

// Alternative join orders of Q5 (query configuration "plan_shape"); all must produce the reference result.
TEST_F(AwsSystemBenchmarkTest, TpchQ5LeftDeep) {
  EXPECT_TRUE(VerifyTpchQ5(*OpenResultReader(
      RunQuery(CompilerName::kTpch, QueryId::kTpchQ5, ScaleFactor::kSf1, PlanShapeConfiguration("left_deep")))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ5Bushy) {
  EXPECT_TRUE(VerifyTpchQ5(*OpenResultReader(
      RunQuery(CompilerName::kTpch, QueryId::kTpchQ5, ScaleFactor::kSf1, PlanShapeConfiguration("bushy")))));
}

// Query 6.
namespace {

bool VerifyTpchQ6(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 1 && chunk->Size() == 1, "Query result is malformed.");
  const double revenue = std::stod(std::get<std::string>((*chunk->GetSegment(0))[0]));
  const double expected_revenue = 123141078.2283;
  return (revenue >= expected_revenue - 0.25 && revenue <= expected_revenue + 0.25);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ6) {
  EXPECT_TRUE(VerifyTpchQ6(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ6, ScaleFactor::kSf1))));
}

// Query 7.
namespace {

bool VerifyTpchQ7(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 4 && chunk->Size() == 4, "Query result is malformed.");
  // Reference values from DuckDB's TPC-H extension at SF1, in (supp_nation, cust_nation, l_year) order.
  struct Q7Row {
    std::string supp_nation;
    std::string cust_nation;
    std::string l_year;
    double revenue;
  };
  const std::array<Q7Row, 4> expected = {
      Q7Row{.supp_nation = "FRANCE", .cust_nation = "GERMANY", .l_year = "1995", .revenue = 54639732.7336},
      Q7Row{.supp_nation = "FRANCE", .cust_nation = "GERMANY", .l_year = "1996", .revenue = 54633083.3076},
      Q7Row{.supp_nation = "GERMANY", .cust_nation = "FRANCE", .l_year = "1995", .revenue = 52531746.6697},
      Q7Row{.supp_nation = "GERMANY", .cust_nation = "FRANCE", .l_year = "1996", .revenue = 52520549.0224},
  };
  for (size_t row = 0; row < expected.size(); ++row) {
    const auto& e = expected[row];
    if (Cell(*chunk, 0, row) != e.supp_nation || Cell(*chunk, 1, row) != e.cust_nation ||
        Cell(*chunk, 2, row) != e.l_year || !RelClose(std::stod(Cell(*chunk, 3, row)), e.revenue)) {
      return false;
    }
  }
  return true;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ7) {
  EXPECT_TRUE(VerifyTpchQ7(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ7, ScaleFactor::kSf1))));
}

// Query 8.
namespace {

bool VerifyTpchQ8(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 2 && chunk->Size() == 2, "Query result is malformed.");
  // Reference values from DuckDB's TPC-H extension at SF1. The market share is a ratio of two float sums, so
  // the tolerance is looser than for plain sums.
  return Cell(*chunk, 0, 0) == "1995" && RelClose(std::stod(Cell(*chunk, 1, 0)), 0.0344358904066548, 1e-3) &&
         Cell(*chunk, 0, 1) == "1996" && RelClose(std::stod(Cell(*chunk, 1, 1)), 0.04148552129353032, 1e-3);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ8) {
  EXPECT_TRUE(VerifyTpchQ8(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ8, ScaleFactor::kSf1))));
}

// Alternative join orders of Q8 (query configuration "plan_shape"); both must produce the reference result.
TEST_F(AwsSystemBenchmarkTest, TpchQ8LeftDeep) {
  EXPECT_TRUE(VerifyTpchQ8(*OpenResultReader(
      RunQuery(CompilerName::kTpch, QueryId::kTpchQ8, ScaleFactor::kSf1, PlanShapeConfiguration("left_deep")))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ8OrdersFirst) {
  EXPECT_TRUE(VerifyTpchQ8(*OpenResultReader(
      RunQuery(CompilerName::kTpch, QueryId::kTpchQ8, ScaleFactor::kSf1, PlanShapeConfiguration("orders_first")))));
}

// Query 9.
namespace {

bool VerifyTpchQ9(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // 175 groups (25 nations x 7 years), sorted by nation ascending, o_year descending. Reference values from
  // DuckDB's TPC-H extension at SF1; spot-check the first nation's block and the last row, plus the row count.
  Assert(chunk->GetColumnCount() == 3, "Query result is malformed.");
  struct Q9Row {
    std::string nation;
    std::string o_year;
    double sum_profit;
  };
  const std::array<Q9Row, 7> expected_head = {
      Q9Row{.nation = "ALGERIA", .o_year = "1998", .sum_profit = 27136900.1803},
      Q9Row{.nation = "ALGERIA", .o_year = "1997", .sum_profit = 48611833.4962},
      Q9Row{.nation = "ALGERIA", .o_year = "1996", .sum_profit = 48285482.6782},
      Q9Row{.nation = "ALGERIA", .o_year = "1995", .sum_profit = 44402273.5999},
      Q9Row{.nation = "ALGERIA", .o_year = "1994", .sum_profit = 48694008.0668},
      Q9Row{.nation = "ALGERIA", .o_year = "1993", .sum_profit = 46044207.7838},
      Q9Row{.nation = "ALGERIA", .o_year = "1992", .sum_profit = 45636849.4881},
  };
  const Q9Row expected_tail{.nation = "VIETNAM", .o_year = "1992", .sum_profit = 47846355.6485};
  bool success = chunk->Size() >= expected_head.size();
  for (size_t row = 0; success && row < expected_head.size(); ++row) {
    const auto& e = expected_head[row];
    success = Cell(*chunk, 0, row) == e.nation && Cell(*chunk, 1, row) == e.o_year &&
              RelClose(std::stod(Cell(*chunk, 2, row)), e.sum_profit);
  }
  size_t row_count = chunk->Size();
  std::string last_nation = Cell(*chunk, 0, chunk->Size() - 1);
  std::string last_year = Cell(*chunk, 1, chunk->Size() - 1);
  std::string last_profit = Cell(*chunk, 2, chunk->Size() - 1);
  while (success && format_reader.HasNext()) {
    const auto next_chunk = format_reader.Next();
    if (!next_chunk || next_chunk->Size() == 0) {
      break;
    }
    row_count += next_chunk->Size();
    last_nation = Cell(*next_chunk, 0, next_chunk->Size() - 1);
    last_year = Cell(*next_chunk, 1, next_chunk->Size() - 1);
    last_profit = Cell(*next_chunk, 2, next_chunk->Size() - 1);
  }
  return success && row_count == 175 && last_nation == expected_tail.nation && last_year == expected_tail.o_year &&
         RelClose(std::stod(last_profit), expected_tail.sum_profit);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ9) {
  EXPECT_TRUE(VerifyTpchQ9(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ9, ScaleFactor::kSf1))));
}

// Alternative join orders of Q9 (query configuration "plan_shape"); both must produce the reference result.
TEST_F(AwsSystemBenchmarkTest, TpchQ9LeftDeep) {
  EXPECT_TRUE(VerifyTpchQ9(*OpenResultReader(
      RunQuery(CompilerName::kTpch, QueryId::kTpchQ9, ScaleFactor::kSf1, PlanShapeConfiguration("left_deep")))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ9Bushy) {
  EXPECT_TRUE(VerifyTpchQ9(*OpenResultReader(
      RunQuery(CompilerName::kTpch, QueryId::kTpchQ9, ScaleFactor::kSf1, PlanShapeConfiguration("bushy")))));
}

// Pipeline 9 joins with the orders table, which is too large to broadcast beyond scale factor 1 (every join worker
// would hold all orders), so the broadcast variant keeps that join partitioned.
TEST_F(AwsSystemBenchmarkTest, TpchQ9BroadcastJoin) {
  EXPECT_TRUE(VerifyTpchQ9(
      *OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ9, ScaleFactor::kSf1,
                                 BroadcastJoinConfiguration({"pipeline-3", "pipeline-5", "pipeline-7"})))));
}

// Query 10.
namespace {

// Top 20 customers by revenue. Reference values from DuckDB's TPC-H extension at SF1. c_address and c_comment are
// not compared: they are generator-specific random text. c_comment is the last column and may contain the field
// separator, hence the raw-line parsing.
bool VerifyTpchQ10(const std::vector<std::string>& lines) {
  struct Q10Row {
    long c_custkey;
    double revenue;
    double c_acctbal;
    std::string n_name;
    std::string c_phone;
  };
  const std::array<Q10Row, 20> expected = {
      Q10Row{
          .c_custkey = 57040,
          .revenue = 734235.2455,
          .c_acctbal = 632.87,
          .n_name = "JAPAN",
          .c_phone = "22-895-641-3466",
      },
      Q10Row{
          .c_custkey = 143347,
          .revenue = 721002.6948,
          .c_acctbal = 2557.47,
          .n_name = "EGYPT",
          .c_phone = "14-742-935-3718",
      },
      Q10Row{
          .c_custkey = 60838,
          .revenue = 679127.3077,
          .c_acctbal = 2454.77,
          .n_name = "BRAZIL",
          .c_phone = "12-913-494-9813",
      },
      Q10Row{
          .c_custkey = 101998,
          .revenue = 637029.5667,
          .c_acctbal = 3790.89,
          .n_name = "UNITED KINGDOM",
          .c_phone = "33-593-865-6378",
      },
      Q10Row{
          .c_custkey = 125341,
          .revenue = 633508.0860,
          .c_acctbal = 4983.51,
          .n_name = "GERMANY",
          .c_phone = "17-582-695-5962",
      },
      Q10Row{
          .c_custkey = 25501,
          .revenue = 620269.7849,
          .c_acctbal = 7725.04,
          .n_name = "ETHIOPIA",
          .c_phone = "15-874-808-6793",
      },
      Q10Row{
          .c_custkey = 115831,
          .revenue = 596423.8672,
          .c_acctbal = 5098.10,
          .n_name = "FRANCE",
          .c_phone = "16-715-386-3788",
      },
      Q10Row{
          .c_custkey = 84223,
          .revenue = 594998.0239,
          .c_acctbal = 528.65,
          .n_name = "UNITED KINGDOM",
          .c_phone = "33-442-824-8191",
      },
      Q10Row{
          .c_custkey = 54289,
          .revenue = 585603.3918,
          .c_acctbal = 5583.02,
          .n_name = "IRAN",
          .c_phone = "20-834-292-4707",
      },
      Q10Row{
          .c_custkey = 39922,
          .revenue = 584878.1134,
          .c_acctbal = 7321.11,
          .n_name = "GERMANY",
          .c_phone = "17-147-757-8036",
      },
      Q10Row{
          .c_custkey = 6226,
          .revenue = 576783.7606,
          .c_acctbal = 2230.09,
          .n_name = "UNITED KINGDOM",
          .c_phone = "33-657-701-3391",
      },
      Q10Row{
          .c_custkey = 922,
          .revenue = 576767.5333,
          .c_acctbal = 3869.25,
          .n_name = "GERMANY",
          .c_phone = "17-945-916-9648",
      },
      Q10Row{
          .c_custkey = 147946,
          .revenue = 576455.1320,
          .c_acctbal = 2030.13,
          .n_name = "ALGERIA",
          .c_phone = "10-886-956-3143",
      },
      Q10Row{
          .c_custkey = 115640,
          .revenue = 569341.1933,
          .c_acctbal = 6436.10,
          .n_name = "ARGENTINA",
          .c_phone = "11-411-543-4901",
      },
      Q10Row{
          .c_custkey = 73606,
          .revenue = 568656.8578,
          .c_acctbal = 1785.67,
          .n_name = "JAPAN",
          .c_phone = "22-437-653-6966",
      },
      Q10Row{
          .c_custkey = 110246,
          .revenue = 566842.9815,
          .c_acctbal = 7763.35,
          .n_name = "VIETNAM",
          .c_phone = "31-943-426-9837",
      },
      Q10Row{
          .c_custkey = 142549,
          .revenue = 563537.2368,
          .c_acctbal = 5085.99,
          .n_name = "INDONESIA",
          .c_phone = "19-955-562-2398",
      },
      Q10Row{
          .c_custkey = 146149,
          .revenue = 557254.9865,
          .c_acctbal = 1791.55,
          .n_name = "ROMANIA",
          .c_phone = "29-744-164-6487",
      },
      Q10Row{
          .c_custkey = 52528,
          .revenue = 556397.3509,
          .c_acctbal = 551.79,
          .n_name = "ARGENTINA",
          .c_phone = "11-208-192-3205",
      },
      Q10Row{
          .c_custkey = 23431,
          .revenue = 554269.5360,
          .c_acctbal = 3381.86,
          .n_name = "ROMANIA",
          .c_phone = "29-915-458-2654",
      },
  };
  if (lines.size() != expected.size()) {
    return false;
  }
  for (size_t row = 0; row < expected.size(); ++row) {
    const auto fields = SplitFields(lines[row], 8);
    const auto& e = expected[row];
    const std::string custkey = std::to_string(e.c_custkey);
    if (fields.size() != 8 || std::stol(fields[0]) != e.c_custkey ||
        fields[1] != "Customer#" + std::string(9 - custkey.size(), '0') + custkey ||
        !RelClose(std::stod(fields[2]), e.revenue) || !RelClose(std::stod(fields[3]), e.c_acctbal) ||
        fields[4] != e.n_name || fields[6] != e.c_phone) {
      return false;
    }
  }
  return true;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ10) {
  EXPECT_TRUE(VerifyTpchQ10(ReadResultLines(RunQuery(CompilerName::kTpch, QueryId::kTpchQ10, ScaleFactor::kSf1))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ10BroadcastJoin) {
  EXPECT_TRUE(VerifyTpchQ10(ReadResultLines(RunQuery(CompilerName::kTpch, QueryId::kTpchQ10, ScaleFactor::kSf1,
                                                     BroadcastJoinConfiguration({"pipeline-3"})))));
}

// Query 11.
namespace {

bool VerifyTpchQ11(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // 1048 parts at SF1, sorted by value descending. Reference values from DuckDB's TPC-H extension; spot-check
  // the first rows and the last row, plus the row count across all result chunks.
  Assert(chunk->GetColumnCount() == 2, "Query result is malformed.");
  struct Q11Row {
    std::string ps_partkey;
    double value;
  };
  const std::array<Q11Row, 5> expected_head = {
      Q11Row{.ps_partkey = "129760", .value = 17538456.86}, Q11Row{.ps_partkey = "166726", .value = 16503353.92},
      Q11Row{.ps_partkey = "191287", .value = 16474801.97}, Q11Row{.ps_partkey = "161758", .value = 16101755.54},
      Q11Row{.ps_partkey = "34452", .value = 15983844.72},
  };
  const Q11Row expected_tail{.ps_partkey = "5182", .value = 7874521.73};
  bool success = chunk->Size() >= expected_head.size();
  for (size_t row = 0; success && row < expected_head.size(); ++row) {
    success = Cell(*chunk, 0, row) == expected_head[row].ps_partkey &&
              RelClose(std::stod(Cell(*chunk, 1, row)), expected_head[row].value);
  }
  size_t row_count = chunk->Size();
  std::string last_key = Cell(*chunk, 0, chunk->Size() - 1);
  std::string last_value = Cell(*chunk, 1, chunk->Size() - 1);
  while (success && format_reader.HasNext()) {
    const auto next_chunk = format_reader.Next();
    if (!next_chunk || next_chunk->Size() == 0) {
      break;
    }
    row_count += next_chunk->Size();
    last_key = Cell(*next_chunk, 0, next_chunk->Size() - 1);
    last_value = Cell(*next_chunk, 1, next_chunk->Size() - 1);
  }
  return success && row_count == 1048 && last_key == expected_tail.ps_partkey &&
         RelClose(std::stod(last_value), expected_tail.value);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ11) {
  EXPECT_TRUE(VerifyTpchQ11(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ11, ScaleFactor::kSf1))));
}

// Query 12.
namespace {

bool VerifyTpchQ12(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 3 && chunk->Size() == 2, "Query result is malformed.");
  const auto l_shipmode = std::static_pointer_cast<ValueSegment<std::string>>(chunk->GetSegment(0));
  const auto high_line_count = std::static_pointer_cast<ValueSegment<std::string>>(chunk->GetSegment(1));
  const auto low_line_count = std::static_pointer_cast<ValueSegment<std::string>>(chunk->GetSegment(2));
  return l_shipmode->Get(0) == "MAIL" && std::stol(high_line_count->Get(0)) == 6202 &&
         std::stol(low_line_count->Get(0)) == 9324 && l_shipmode->Get(1) == "SHIP" &&
         std::stol(high_line_count->Get(1)) == 6200 && std::stol(low_line_count->Get(1)) == 9262;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ12) {
  EXPECT_TRUE(VerifyTpchQ12(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ12, ScaleFactor::kSf1))));
}

// Query 13.
namespace {

bool VerifyTpchQ13(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // 42 order-count groups at SF1, sorted by customer count and order count descending. Spot-check the first rows
  // and the last row, plus the row count across all result chunks. The order comments are generator-dependent
  // text, so the reference is computed from the comments of the Parquet data set, not from DuckDB's dbgen.
  Assert(chunk->GetColumnCount() == 2, "Query result is malformed.");
  struct Q13Row {
    std::string c_count;
    std::string custdist;
  };
  const std::array<Q13Row, 3> expected_head = {
      Q13Row{.c_count = "0", .custdist = "50005"},
      Q13Row{.c_count = "9", .custdist = "6641"},
      Q13Row{.c_count = "10", .custdist = "6532"},
  };
  const Q13Row expected_tail{.c_count = "39", .custdist = "1"};
  bool success = chunk->Size() >= expected_head.size();
  for (size_t row = 0; success && row < expected_head.size(); ++row) {
    success = Cell(*chunk, 0, row) == expected_head[row].c_count && Cell(*chunk, 1, row) == expected_head[row].custdist;
  }
  size_t row_count = chunk->Size();
  std::string last_count = Cell(*chunk, 0, chunk->Size() - 1);
  std::string last_custdist = Cell(*chunk, 1, chunk->Size() - 1);
  while (success && format_reader.HasNext()) {
    const auto next_chunk = format_reader.Next();
    if (!next_chunk || next_chunk->Size() == 0) {
      break;
    }
    row_count += next_chunk->Size();
    last_count = Cell(*next_chunk, 0, next_chunk->Size() - 1);
    last_custdist = Cell(*next_chunk, 1, next_chunk->Size() - 1);
  }
  return success && row_count == 42 && last_count == expected_tail.c_count && last_custdist == expected_tail.custdist;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ13) {
  EXPECT_TRUE(VerifyTpchQ13(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ13, ScaleFactor::kSf1))));
}

// Query 14.
namespace {

bool VerifyTpchQ14(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 1 && chunk->Size() == 1, "Query result is malformed.");
  // Reference value from DuckDB's TPC-H extension at SF1.
  return RelClose(std::stod(Cell(*chunk, 0, 0)), 16.380778626395543);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ14) {
  EXPECT_TRUE(VerifyTpchQ14(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ14, ScaleFactor::kSf1))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ14BroadcastJoin) {
  EXPECT_TRUE(VerifyTpchQ14(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ14, ScaleFactor::kSf1,
                                                       BroadcastJoinConfiguration({"pipeline-3"})))));
}

// Query 15.
namespace {

bool VerifyTpchQ15(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // One supplier reaches the maximum revenue at SF1. Reference values from DuckDB's TPC-H extension. s_address
  // is free text that the dataset's generator fills differently from DuckDB's, so only its presence is checked.
  Assert(chunk->GetColumnCount() == 5 && chunk->Size() == 1, "Query result is malformed.");
  return Cell(*chunk, 0, 0) == "8449" && Cell(*chunk, 1, 0) == "Supplier#000008449" && !Cell(*chunk, 2, 0).empty() &&
         Cell(*chunk, 3, 0) == "20-469-856-8873" && RelClose(std::stod(Cell(*chunk, 4, 0)), 1772627.2087);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ15) {
  EXPECT_TRUE(VerifyTpchQ15(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ15, ScaleFactor::kSf1))));
}

// Query 16.
namespace {

bool VerifyTpchQ16(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // 18314 rows sorted by supplier_cnt descending, then p_brand, p_type, p_size. Reference values from DuckDB's
  // TPC-H extension at SF1; check the first rows, the last row, and the row count across all result chunks.
  Assert(chunk->GetColumnCount() == 4, "Query result is malformed.");
  struct Q16Row {
    std::string p_brand;
    std::string p_type;
    std::string p_size;
    std::string supplier_cnt;
  };
  const std::array<Q16Row, 5> expected_head = {
      Q16Row{.p_brand = "Brand#41", .p_type = "MEDIUM BRUSHED TIN", .p_size = "3", .supplier_cnt = "28"},
      Q16Row{.p_brand = "Brand#54", .p_type = "STANDARD BRUSHED COPPER", .p_size = "14", .supplier_cnt = "27"},
      Q16Row{.p_brand = "Brand#11", .p_type = "STANDARD BRUSHED TIN", .p_size = "23", .supplier_cnt = "24"},
      Q16Row{.p_brand = "Brand#11", .p_type = "STANDARD BURNISHED BRASS", .p_size = "36", .supplier_cnt = "24"},
      Q16Row{.p_brand = "Brand#15", .p_type = "MEDIUM ANODIZED NICKEL", .p_size = "3", .supplier_cnt = "24"},
  };
  const Q16Row expected_tail{
      .p_brand = "Brand#55",
      .p_type = "STANDARD PLATED TIN",
      .p_size = "49",
      .supplier_cnt = "3",
  };
  bool success = chunk->Size() >= expected_head.size();
  for (size_t row = 0; success && row < expected_head.size(); ++row) {
    const auto& e = expected_head[row];
    success = Cell(*chunk, 0, row) == e.p_brand && Cell(*chunk, 1, row) == e.p_type &&
              Cell(*chunk, 2, row) == e.p_size && Cell(*chunk, 3, row) == e.supplier_cnt;
  }
  size_t row_count = chunk->Size();
  std::array<std::string, 4> last{};
  for (ColumnId column = 0; column < 4; ++column) {
    last[column] = Cell(*chunk, column, chunk->Size() - 1);
  }
  while (success && format_reader.HasNext()) {
    const auto next_chunk = format_reader.Next();
    if (!next_chunk || next_chunk->Size() == 0) {
      break;
    }
    row_count += next_chunk->Size();
    for (ColumnId column = 0; column < 4; ++column) {
      last[column] = Cell(*next_chunk, column, next_chunk->Size() - 1);
    }
  }
  return success && row_count == 18314 && last[0] == expected_tail.p_brand && last[1] == expected_tail.p_type &&
         last[2] == expected_tail.p_size && last[3] == expected_tail.supplier_cnt;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ16) {
  EXPECT_TRUE(VerifyTpchQ16(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ16, ScaleFactor::kSf1))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ16BroadcastJoin) {
  EXPECT_TRUE(VerifyTpchQ16(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ16, ScaleFactor::kSf1,
                                                       BroadcastJoinConfiguration({"pipeline-3", "pipeline-5"})))));
}

// Query 17.
namespace {

bool VerifyTpchQ17(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 1 && chunk->Size() == 1, "Query result is malformed.");
  // Reference value from DuckDB's TPC-H extension at SF1.
  return RelClose(std::stod(Cell(*chunk, 0, 0)), 348406.0542857143);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ17) {
  EXPECT_TRUE(VerifyTpchQ17(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ17, ScaleFactor::kSf1))));
}

// Query 18.
namespace {

bool VerifyTpchQ18(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // 57 large-volume orders at SF1, sorted by o_totalprice DESC, o_orderdate. Reference values from DuckDB's
  // TPC-H extension. c_name is derived from c_custkey.
  Assert(chunk->GetColumnCount() == 6 && chunk->Size() == 57, "Query result is malformed.");
  struct Q18Row {
    long c_custkey;
    long o_orderkey;
    std::string o_orderdate;
    double o_totalprice;
    double sum_qty;
  };
  const std::array<Q18Row, 57> expected = {
      Q18Row{
          .c_custkey = 128120,
          .o_orderkey = 4722021,
          .o_orderdate = "1994-04-07",
          .o_totalprice = 544089.09,
          .sum_qty = 323,
      },
      Q18Row{
          .c_custkey = 144617,
          .o_orderkey = 3043270,
          .o_orderdate = "1997-02-12",
          .o_totalprice = 530604.44,
          .sum_qty = 317,
      },
      Q18Row{
          .c_custkey = 13940,
          .o_orderkey = 2232932,
          .o_orderdate = "1997-04-13",
          .o_totalprice = 522720.61,
          .sum_qty = 304,
      },
      Q18Row{
          .c_custkey = 66790,
          .o_orderkey = 2199712,
          .o_orderdate = "1996-09-30",
          .o_totalprice = 515531.82,
          .sum_qty = 327,
      },
      Q18Row{
          .c_custkey = 46435,
          .o_orderkey = 4745607,
          .o_orderdate = "1997-07-03",
          .o_totalprice = 508047.99,
          .sum_qty = 309,
      },
      Q18Row{
          .c_custkey = 15272,
          .o_orderkey = 3883783,
          .o_orderdate = "1993-07-28",
          .o_totalprice = 500241.33,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 146608,
          .o_orderkey = 3342468,
          .o_orderdate = "1994-06-12",
          .o_totalprice = 499794.58,
          .sum_qty = 303,
      },
      Q18Row{
          .c_custkey = 96103,
          .o_orderkey = 5984582,
          .o_orderdate = "1992-03-16",
          .o_totalprice = 494398.79,
          .sum_qty = 312,
      },
      Q18Row{
          .c_custkey = 24341,
          .o_orderkey = 1474818,
          .o_orderdate = "1992-11-15",
          .o_totalprice = 491348.26,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 137446,
          .o_orderkey = 5489475,
          .o_orderdate = "1997-05-23",
          .o_totalprice = 487763.25,
          .sum_qty = 311,
      },
      Q18Row{
          .c_custkey = 107590,
          .o_orderkey = 4267751,
          .o_orderdate = "1994-11-04",
          .o_totalprice = 485141.38,
          .sum_qty = 301,
      },
      Q18Row{
          .c_custkey = 50008,
          .o_orderkey = 2366755,
          .o_orderdate = "1996-12-09",
          .o_totalprice = 483891.26,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 15619,
          .o_orderkey = 3767271,
          .o_orderdate = "1996-08-07",
          .o_totalprice = 480083.96,
          .sum_qty = 318,
      },
      Q18Row{
          .c_custkey = 77260,
          .o_orderkey = 1436544,
          .o_orderdate = "1992-09-12",
          .o_totalprice = 479499.43,
          .sum_qty = 307,
      },
      Q18Row{
          .c_custkey = 109379,
          .o_orderkey = 5746311,
          .o_orderdate = "1996-10-10",
          .o_totalprice = 478064.11,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 54602,
          .o_orderkey = 5832321,
          .o_orderdate = "1997-02-09",
          .o_totalprice = 471220.08,
          .sum_qty = 307,
      },
      Q18Row{
          .c_custkey = 105995,
          .o_orderkey = 2096705,
          .o_orderdate = "1994-07-03",
          .o_totalprice = 469692.58,
          .sum_qty = 307,
      },
      Q18Row{
          .c_custkey = 148885,
          .o_orderkey = 2942469,
          .o_orderdate = "1992-05-31",
          .o_totalprice = 469630.44,
          .sum_qty = 313,
      },
      Q18Row{
          .c_custkey = 114586,
          .o_orderkey = 551136,
          .o_orderdate = "1993-05-19",
          .o_totalprice = 469605.59,
          .sum_qty = 308,
      },
      Q18Row{
          .c_custkey = 105260,
          .o_orderkey = 5296167,
          .o_orderdate = "1996-09-06",
          .o_totalprice = 469360.57,
          .sum_qty = 303,
      },
      Q18Row{
          .c_custkey = 147197,
          .o_orderkey = 1263015,
          .o_orderdate = "1997-02-02",
          .o_totalprice = 467149.67,
          .sum_qty = 320,
      },
      Q18Row{
          .c_custkey = 64483,
          .o_orderkey = 2745894,
          .o_orderdate = "1996-07-04",
          .o_totalprice = 466991.35,
          .sum_qty = 304,
      },
      Q18Row{
          .c_custkey = 136573,
          .o_orderkey = 2761378,
          .o_orderdate = "1996-05-31",
          .o_totalprice = 461282.73,
          .sum_qty = 301,
      },
      Q18Row{
          .c_custkey = 16384,
          .o_orderkey = 502886,
          .o_orderdate = "1994-04-12",
          .o_totalprice = 458378.92,
          .sum_qty = 312,
      },
      Q18Row{
          .c_custkey = 117919,
          .o_orderkey = 2869152,
          .o_orderdate = "1996-06-20",
          .o_totalprice = 456815.92,
          .sum_qty = 317,
      },
      Q18Row{
          .c_custkey = 12251,
          .o_orderkey = 735366,
          .o_orderdate = "1993-11-24",
          .o_totalprice = 455107.26,
          .sum_qty = 309,
      },
      Q18Row{
          .c_custkey = 120098,
          .o_orderkey = 1971680,
          .o_orderdate = "1995-06-14",
          .o_totalprice = 453451.23,
          .sum_qty = 308,
      },
      Q18Row{
          .c_custkey = 66098,
          .o_orderkey = 5007490,
          .o_orderdate = "1992-08-07",
          .o_totalprice = 453436.16,
          .sum_qty = 304,
      },
      Q18Row{
          .c_custkey = 117076,
          .o_orderkey = 4290656,
          .o_orderdate = "1997-02-05",
          .o_totalprice = 449545.85,
          .sum_qty = 301,
      },
      Q18Row{
          .c_custkey = 129379,
          .o_orderkey = 4720454,
          .o_orderdate = "1997-06-07",
          .o_totalprice = 448665.79,
          .sum_qty = 303,
      },
      Q18Row{
          .c_custkey = 126865,
          .o_orderkey = 4702759,
          .o_orderdate = "1994-11-07",
          .o_totalprice = 447606.65,
          .sum_qty = 320,
      },
      Q18Row{
          .c_custkey = 88876,
          .o_orderkey = 983201,
          .o_orderdate = "1993-12-30",
          .o_totalprice = 446717.46,
          .sum_qty = 304,
      },
      Q18Row{
          .c_custkey = 36619,
          .o_orderkey = 4806726,
          .o_orderdate = "1995-01-17",
          .o_totalprice = 446704.09,
          .sum_qty = 328,
      },
      Q18Row{
          .c_custkey = 141823,
          .o_orderkey = 2806245,
          .o_orderdate = "1996-12-29",
          .o_totalprice = 446269.12,
          .sum_qty = 310,
      },
      Q18Row{
          .c_custkey = 53029,
          .o_orderkey = 2662214,
          .o_orderdate = "1993-08-13",
          .o_totalprice = 446144.49,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 18188,
          .o_orderkey = 3037414,
          .o_orderdate = "1995-01-25",
          .o_totalprice = 443807.22,
          .sum_qty = 308,
      },
      Q18Row{
          .c_custkey = 66533,
          .o_orderkey = 29158,
          .o_orderdate = "1995-10-21",
          .o_totalprice = 443576.50,
          .sum_qty = 305,
      },
      Q18Row{
          .c_custkey = 37729,
          .o_orderkey = 4134341,
          .o_orderdate = "1995-06-29",
          .o_totalprice = 441082.97,
          .sum_qty = 309,
      },
      Q18Row{
          .c_custkey = 3566,
          .o_orderkey = 2329187,
          .o_orderdate = "1998-01-04",
          .o_totalprice = 439803.36,
          .sum_qty = 304,
      },
      Q18Row{
          .c_custkey = 45538,
          .o_orderkey = 4527553,
          .o_orderdate = "1994-05-22",
          .o_totalprice = 436275.31,
          .sum_qty = 305,
      },
      Q18Row{
          .c_custkey = 81581,
          .o_orderkey = 4739650,
          .o_orderdate = "1995-11-04",
          .o_totalprice = 435405.90,
          .sum_qty = 305,
      },
      Q18Row{
          .c_custkey = 119989,
          .o_orderkey = 1544643,
          .o_orderdate = "1997-09-20",
          .o_totalprice = 434568.25,
          .sum_qty = 320,
      },
      Q18Row{
          .c_custkey = 3680,
          .o_orderkey = 3861123,
          .o_orderdate = "1998-07-03",
          .o_totalprice = 433525.97,
          .sum_qty = 301,
      },
      Q18Row{
          .c_custkey = 113131,
          .o_orderkey = 967334,
          .o_orderdate = "1995-12-15",
          .o_totalprice = 432957.75,
          .sum_qty = 301,
      },
      Q18Row{
          .c_custkey = 141098,
          .o_orderkey = 565574,
          .o_orderdate = "1995-09-24",
          .o_totalprice = 430986.69,
          .sum_qty = 301,
      },
      Q18Row{
          .c_custkey = 93392,
          .o_orderkey = 5200102,
          .o_orderdate = "1997-01-22",
          .o_totalprice = 425487.51,
          .sum_qty = 304,
      },
      Q18Row{
          .c_custkey = 15631,
          .o_orderkey = 1845057,
          .o_orderdate = "1994-05-12",
          .o_totalprice = 419879.59,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 112987,
          .o_orderkey = 4439686,
          .o_orderdate = "1996-09-17",
          .o_totalprice = 418161.49,
          .sum_qty = 305,
      },
      Q18Row{
          .c_custkey = 12599,
          .o_orderkey = 4259524,
          .o_orderdate = "1998-02-12",
          .o_totalprice = 415200.61,
          .sum_qty = 304,
      },
      Q18Row{
          .c_custkey = 105410,
          .o_orderkey = 4478371,
          .o_orderdate = "1996-03-05",
          .o_totalprice = 412754.51,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 149842,
          .o_orderkey = 5156581,
          .o_orderdate = "1994-05-30",
          .o_totalprice = 411329.35,
          .sum_qty = 302,
      },
      Q18Row{
          .c_custkey = 10129,
          .o_orderkey = 5849444,
          .o_orderdate = "1994-03-21",
          .o_totalprice = 409129.85,
          .sum_qty = 309,
      },
      Q18Row{
          .c_custkey = 69904,
          .o_orderkey = 1742403,
          .o_orderdate = "1996-10-19",
          .o_totalprice = 408513.00,
          .sum_qty = 305,
      },
      Q18Row{
          .c_custkey = 17746,
          .o_orderkey = 6882,
          .o_orderdate = "1997-04-09",
          .o_totalprice = 408446.93,
          .sum_qty = 303,
      },
      Q18Row{
          .c_custkey = 13072,
          .o_orderkey = 1481925,
          .o_orderdate = "1998-03-15",
          .o_totalprice = 399195.47,
          .sum_qty = 301,
      },
      Q18Row{
          .c_custkey = 82441,
          .o_orderkey = 857959,
          .o_orderdate = "1994-02-07",
          .o_totalprice = 382579.74,
          .sum_qty = 305,
      },
      Q18Row{
          .c_custkey = 88703,
          .o_orderkey = 2995076,
          .o_orderdate = "1994-01-30",
          .o_totalprice = 363812.12,
          .sum_qty = 302,
      },
  };
  for (size_t row = 0; row < expected.size(); ++row) {
    const auto& e = expected[row];
    const std::string custkey = std::to_string(e.c_custkey);
    if (Cell(*chunk, 0, row) != "Customer#" + std::string(9 - custkey.size(), '0') + custkey ||
        std::stol(Cell(*chunk, 1, row)) != e.c_custkey || std::stol(Cell(*chunk, 2, row)) != e.o_orderkey ||
        Cell(*chunk, 3, row) != e.o_orderdate || !RelClose(std::stod(Cell(*chunk, 4, row)), e.o_totalprice) ||
        !RelClose(std::stod(Cell(*chunk, 5, row)), e.sum_qty)) {
      return false;
    }
  }
  return true;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ18) {
  EXPECT_TRUE(VerifyTpchQ18(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ18, ScaleFactor::kSf1))));
}

// Query 19.
namespace {

bool VerifyTpchQ19(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 1 && chunk->Size() == 1, "Query result is malformed.");
  // Reference value from DuckDB's TPC-H extension at SF1.
  return RelClose(std::stod(Cell(*chunk, 0, 0)), 3083843.0578);
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ19) {
  EXPECT_TRUE(VerifyTpchQ19(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ19, ScaleFactor::kSf1))));
}

TEST_F(AwsSystemBenchmarkTest, TpchQ19BroadcastJoin) {
  EXPECT_TRUE(VerifyTpchQ19(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ19, ScaleFactor::kSf1,
                                                       BroadcastJoinConfiguration({"pipeline-3"})))));
}

// Query 20.
namespace {

// 186 Canadian suppliers at SF1, sorted by s_name. Reference values from DuckDB's TPC-H extension; s_address is
// generator-dependent free text.
bool VerifyTpchQ20(const std::vector<std::string>& lines) {
  return lines.size() == 186 && SplitFields(lines[0], 2)[0] == "Supplier#000000020" &&
         SplitFields(lines[1], 2)[0] == "Supplier#000000091" && SplitFields(lines[185], 2)[0] == "Supplier#000009974";
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ20) {
  EXPECT_TRUE(VerifyTpchQ20(ReadResultLines(RunQuery(CompilerName::kTpch, QueryId::kTpchQ20, ScaleFactor::kSf1))));
}

// Query 21.
namespace {

bool VerifyTpchQ21(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  // 100 suppliers at SF1, sorted by waiting count descending and name. Spot-check the first rows and the last
  // row, plus the row count.
  Assert(chunk->GetColumnCount() == 2, "Query result is malformed.");
  struct Q21Row {
    std::string s_name;
    std::string numwait;
  };
  const std::array<Q21Row, 3> expected_head = {
      Q21Row{.s_name = "Supplier#000002829", .numwait = "20"},
      Q21Row{.s_name = "Supplier#000005808", .numwait = "18"},
      Q21Row{.s_name = "Supplier#000000262", .numwait = "17"},
  };
  const Q21Row expected_tail{.s_name = "Supplier#000002483", .numwait = "12"};
  if (chunk->Size() != 100) {
    return false;
  }
  for (size_t row = 0; row < expected_head.size(); ++row) {
    if (Cell(*chunk, 0, row) != expected_head[row].s_name || Cell(*chunk, 1, row) != expected_head[row].numwait) {
      return false;
    }
  }
  return Cell(*chunk, 0, 99) == expected_tail.s_name && Cell(*chunk, 1, 99) == expected_tail.numwait;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ21) {
  EXPECT_TRUE(VerifyTpchQ21(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ21, ScaleFactor::kSf1))));
}

// Query 22.
namespace {

bool VerifyTpchQ22(CsvFormatReader& format_reader) {
  const auto chunk = format_reader.Next();
  Assert(chunk->GetColumnCount() == 3, "Query result is malformed.");
  struct Q22Row {
    std::string cntrycode;
    std::string numcust;
    double totacctbal;
  };
  const std::array<Q22Row, 7> expected = {
      Q22Row{.cntrycode = "13", .numcust = "888", .totacctbal = 6737713.99},
      Q22Row{.cntrycode = "17", .numcust = "861", .totacctbal = 6460573.72},
      Q22Row{.cntrycode = "18", .numcust = "964", .totacctbal = 7236687.40},
      Q22Row{.cntrycode = "23", .numcust = "892", .totacctbal = 6701457.95},
      Q22Row{.cntrycode = "29", .numcust = "948", .totacctbal = 7158866.63},
      Q22Row{.cntrycode = "30", .numcust = "909", .totacctbal = 6808436.13},
      Q22Row{.cntrycode = "31", .numcust = "922", .totacctbal = 6806670.18},
  };
  if (chunk->Size() != expected.size()) {
    return false;
  }
  for (size_t row = 0; row < expected.size(); ++row) {
    const auto& e = expected[row];
    if (Cell(*chunk, 0, row) != e.cntrycode || Cell(*chunk, 1, row) != e.numcust ||
        !RelClose(std::stod(Cell(*chunk, 2, row)), e.totacctbal)) {
      return false;
    }
  }
  return true;
}

}  // namespace

TEST_F(AwsSystemBenchmarkTest, TpchQ22) {
  EXPECT_TRUE(VerifyTpchQ22(*OpenResultReader(RunQuery(CompilerName::kTpch, QueryId::kTpchQ22, ScaleFactor::kSf1))));
}

}  // namespace skyrise
