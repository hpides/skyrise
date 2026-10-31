#include <aws/core/utils/json/JsonSerializer.h>
#include <gtest/gtest.h>
#include <magic_enum/magic_enum.hpp>

#include "compiler/abstract_compiler.hpp"
#include "compiler/physical_query_plan/operator_proxy/export_operator_proxy.hpp"
#include "compiler/physical_query_plan/operator_proxy/import_operator_proxy.hpp"
#include "compiler/pqp_generator/etl_pqp_generator.hpp"
#include "compiler/pqp_generator/tpch_pqp_generator.hpp"
#include "constants.hpp"

namespace skyrise {

class PqpGeneratorTest : public ::testing::Test {};

TEST_F(PqpGeneratorTest, SerializeDeserializeCopyPqp) {
  const auto compiler_config =
      std::make_shared<EtlPqpGeneratorConfig>(CompilerName::kEtl, QueryId::kEtlCopyTpchOrders, ScaleFactor::kSf1,
                                              ObjectReference(kSkyriseTestBucket, "storage_prefix"));
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<EtlPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

// An unknown join_algorithm value in the query configuration must be fatal at generator construction, not
// silently defaulted to kPartitionedHashJoin.
TEST_F(PqpGeneratorTest, TpchConfigRejectsUnknownJoinAlgorithm) {
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-2", Aws::Utils::Json::JsonValue().WithString("join_algorithm", "BroadcastHashJion" /* typo */));
  const auto config = std::make_shared<TpchPqpGeneratorConfig>(CompilerName::kTpch, QueryId::kTpchQ5, ScaleFactor::kSf1,
                                                               ObjectReference(kSkyriseTestBucket, "storage_prefix"),
                                                               query_configuration);
  EXPECT_THROW(config->GenerateCompiler(), std::exception);
}

// An unknown per-pipeline key (typo) must be fatal, so a benchmark cannot silently run a default plan.
TEST_F(PqpGeneratorTest, TpchConfigRejectsUnknownKey) {
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-2", Aws::Utils::Json::JsonValue().WithInt64("worker_cnt" /* typo of worker_count */, 4));
  const auto config = std::make_shared<TpchPqpGeneratorConfig>(CompilerName::kTpch, QueryId::kTpchQ5, ScaleFactor::kSf1,
                                                               ObjectReference(kSkyriseTestBucket, "storage_prefix"),
                                                               query_configuration);
  EXPECT_THROW(config->GenerateCompiler(), std::exception);
}

// A valid configuration (known keys + valid enum) plus the optional schema_version must be accepted.
TEST_F(PqpGeneratorTest, TpchConfigAcceptsValidConfiguration) {
  auto const query_configuration =
      Aws::Utils::Json::JsonValue()
          .WithString("schema_version", "1")
          .WithObject(
              "pipeline-2",
              Aws::Utils::Json::JsonValue()
                  .WithInt64("worker_count", 4)
                  .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
  const auto config = std::make_shared<TpchPqpGeneratorConfig>(CompilerName::kTpch, QueryId::kTpchQ5, ScaleFactor::kSf1,
                                                               ObjectReference(kSkyriseTestBucket, "storage_prefix"),
                                                               query_configuration);
  EXPECT_NO_THROW(static_cast<void>(config->GenerateCompiler()));
}

TEST_F(PqpGeneratorTest, TpchConfigRejectsInvalidWorkerCountsBeforePlanning) {
  for (const std::string worker_count : {"0", "-1", "1.5", "\"2\"", "true", "null"}) {
    SCOPED_TRACE(worker_count);
    const auto configuration = Aws::Utils::Json::JsonValue(R"({"pipeline-1":{"worker_count":)" + worker_count + "}}");
    ASSERT_TRUE(configuration.WasParseSuccessful());
    EXPECT_THROW(
        TpchPqpGenerator(QueryId::kTpchQ6, ScaleFactor::kSf1, ObjectReference("test", "output"), configuration),
        std::logic_error);
  }
}

// ETL plan structure tests build in-memory PqpPipeline objects without AWS calls.
struct EtlScaleFactorParam {
  ScaleFactor scale_factor;
  size_t expected_fragment_count;
  std::string sf_infix;
};

class EtlGeneratePqpStructureTest : public ::testing::TestWithParam<EtlScaleFactorParam> {};

TEST_P(EtlGeneratePqpStructureTest, FragmentCountAndOperatorStructure) {
  const auto& param = GetParam();
  const ObjectReference storage_prefix("test-bucket", "storage_prefix");
  const EtlPqpGenerator generator(QueryId::kEtlCopyTpchOrders, param.scale_factor, storage_prefix);

  const auto pipelines = generator.GeneratePqp();
  ASSERT_EQ(pipelines.size(), 1u);

  const auto& pipeline = pipelines[0];
  EXPECT_EQ(pipeline->Identity(), "pipeline");
  ASSERT_EQ(pipeline->FragmentDefinitions().size(), param.expected_fragment_count);

  // Check first fragment inputs and output
  const auto& first_fragment = pipeline->FragmentDefinitions()[0];
  const std::string expected_input_key = "tpc-h/standard/parquet/sf" + param.sf_infix + "/orders/0.parquet";
  const std::string expected_output_key = "storage_prefix/0.csv";

  // fragment inputs are keyed by "pipeline-import"
  const auto input_it = first_fragment.identity_to_objects.find("pipeline-import");
  ASSERT_NE(input_it, first_fragment.identity_to_objects.end());
  ASSERT_EQ(input_it->second.size(), 1u);
  EXPECT_EQ(input_it->second[0].bucket_name, kS3BenchmarkDatasetsBucket);
  EXPECT_EQ(input_it->second[0].identifier, expected_input_key);

  EXPECT_EQ(first_fragment.target_object.bucket_name, "test-bucket");
  EXPECT_EQ(first_fragment.target_object.identifier, expected_output_key);

  // Check last fragment
  const auto& last_fragment = pipeline->FragmentDefinitions()[param.expected_fragment_count - 1];
  const std::string last_input_key = "tpc-h/standard/parquet/sf" + param.sf_infix + "/orders/" +
                                     std::to_string(param.expected_fragment_count - 1) + ".parquet";
  const std::string last_output_key = "storage_prefix/" + std::to_string(param.expected_fragment_count - 1) + ".csv";

  const auto last_input_it = last_fragment.identity_to_objects.find("pipeline-import");
  ASSERT_NE(last_input_it, last_fragment.identity_to_objects.end());
  EXPECT_EQ(last_input_it->second[0].identifier, last_input_key);
  EXPECT_EQ(last_fragment.target_object.identifier, last_output_key);

  // Verify operator structure via the templated plan.
  // The template clears import/export fields as placeholders; we check the
  // operator types and column ids rather than runtime values.
  const auto& pipeline_template = pipeline->PqpPipelineFragmentTemplate()->TemplatedPlan();
  const auto export_proxy = std::dynamic_pointer_cast<const ExportOperatorProxy>(pipeline_template);
  ASSERT_NE(export_proxy, nullptr);
  // Note: PipelineFragmentTemplate resets the export format to kOrc as a placeholder.
  // The real format (kCsv) lives in each PipelineFragmentDefinition::target_format.
  EXPECT_EQ(first_fragment.target_format, FileFormat::kCsv);

  const auto import_proxy = std::dynamic_pointer_cast<const ImportOperatorProxy>(pipeline_template->LeftInput());
  ASSERT_NE(import_proxy, nullptr);
  const std::vector<ColumnId> expected_columns = {0, 1, 2, 3, 4, 5, 7};
  EXPECT_EQ(import_proxy->ColumnIds(), expected_columns);
}

INSTANTIATE_TEST_SUITE_P(EtlScaleFactors, EtlGeneratePqpStructureTest,
                         ::testing::Values(EtlScaleFactorParam{ScaleFactor::kSf1, 1, "1"},
                                           EtlScaleFactorParam{ScaleFactor::kSf10, 3, "10"},
                                           EtlScaleFactorParam{ScaleFactor::kSf100, 25, "100"},
                                           EtlScaleFactorParam{ScaleFactor::kSf1000, 249, "1000"}));

TEST_F(PqpGeneratorTest, EtlGeneratePqpUnsupportedQueryIdAsserts) {
  const EtlPqpGenerator generator(QueryId::kTpchQ1, ScaleFactor::kSf1,
                                  ObjectReference("test-bucket", "storage_prefix"));
  EXPECT_THROW(generator.GeneratePqp(), std::logic_error);
}

TEST_F(PqpGeneratorTest, EtlGenerateCompilerProducesEtlGenerator) {
  const auto config =
      std::make_shared<EtlPqpGeneratorConfig>(CompilerName::kEtl, QueryId::kEtlCopyTpchOrders, ScaleFactor::kSf1,
                                              ObjectReference("test-bucket", "storage_prefix"));
  const auto compiler = config->GenerateCompiler();
  const auto etl_compiler = std::dynamic_pointer_cast<EtlPqpGenerator>(compiler);
  ASSERT_NE(etl_compiler, nullptr);
}

TEST_F(PqpGeneratorTest, EtlConfigEqualityOperator) {
  const ObjectReference storage_prefix("bucket", "prefix");
  const EtlPqpGeneratorConfig config1(CompilerName::kEtl, QueryId::kEtlCopyTpchOrders, ScaleFactor::kSf1,
                                      storage_prefix);
  const EtlPqpGeneratorConfig config2(CompilerName::kEtl, QueryId::kEtlCopyTpchOrders, ScaleFactor::kSf1,
                                      storage_prefix);
  EXPECT_TRUE(config1 == config2);

  const EtlPqpGeneratorConfig config_sf10(CompilerName::kEtl, QueryId::kEtlCopyTpchOrders, ScaleFactor::kSf10,
                                          storage_prefix);
  EXPECT_FALSE(config1 == config_sf10);

  const EtlPqpGeneratorConfig config_query(CompilerName::kEtl, QueryId::kTpchQ1, ScaleFactor::kSf1, storage_prefix);
  EXPECT_FALSE(config1 == config_query);

  const EtlPqpGeneratorConfig config_storage(CompilerName::kEtl, QueryId::kEtlCopyTpchOrders, ScaleFactor::kSf1,
                                             ObjectReference("other-bucket", "prefix"));
  EXPECT_FALSE(config1 == config_storage);
}

TEST_F(PqpGeneratorTest, AbstractCompilerConfigFromJsonRejectsRemovedSelections) {
  const auto build_request_json = [](const std::string& compiler_name, const std::string& query_id) {
    return Aws::Utils::Json::JsonValue()
        .WithString(kCoordinatorRequestCompilerNameAttribute, compiler_name)
        .WithString(kCoordinatorRequestQueryPlanAttribute, query_id)
        .WithString(kCoordinatorRequestScaleFactorAttribute, std::string(magic_enum::enum_name(ScaleFactor::kSf1)))
        .WithObject(kCoordinatorRequestShuffleStorageAttribute, ObjectReference("test-bucket", "test-prefix").ToJson())
        .WithObject(kCoordinatorRequestQueryConfigurationAttribute, Aws::Utils::Json::JsonValue());
  };

  for (const auto* compiler_name : {"kProcessMining", "kSql", "kTpcxbb"}) {
    SCOPED_TRACE(compiler_name);
    const auto request_json = build_request_json(compiler_name, "kTpchQ1");
    EXPECT_THROW(AbstractCompilerConfig::FromJson(request_json.View()), std::exception);
  }

  for (const auto* query_id : {"kProcessMiningQ3", "kProcessMiningQ9", "kTpcxbbQ3", "kTpcxbbQ8"}) {
    SCOPED_TRACE(query_id);
    const auto request_json = build_request_json("kTpch", query_id);
    EXPECT_THROW(AbstractCompilerConfig::FromJson(request_json.View()), std::exception);
  }
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchPqp) {
  // Round-trip a POPULATED query_configuration (worker_count + join_algorithm per pipeline). Regression fence:
  // ToJson previously dropped query_configuration_, so worker_count/worker_memory/join_algorithm were silently lost
  // coordinator->worker and the configurability no-op'd across the wire. operator== compares query_configuration_,
  // so this fails unless ToJson serializes it.
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-2",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 8)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ1, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ4Config) {
  // Q4 is registered as a QueryId and round-trips its per-pipeline configuration. Plan structure itself is not built
  // here because GeneratePqp() lists the input tables on S3.
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-3",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kPartitionedHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ4, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ7Config) {
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-7",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kPartitionedHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ7, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ8Config) {
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-3",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 8)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ8, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ9Config) {
  // Q9 is registered as a QueryId and round-trips its per-pipeline configuration (the lineitem join pipeline). Plan
  // structure itself is not built here because GeneratePqp() lists the input tables on S3.
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-5",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 8)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ9, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ10Config) {
  // Q10 is registered as a QueryId and round-trips its per-pipeline configuration. Plan structure itself is not
  // built here because GeneratePqp() lists the input tables on S3.
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-5",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kPartitionedHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ10, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ14Config) {
  // Q14 is registered as a QueryId and round-trips its per-pipeline configuration (worker_count + join_algorithm for
  // the join pipeline). Plan structure itself is not built here because GeneratePqp() lists the input tables on S3.
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-3",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kPartitionedHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ14, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ16Config) {
  // Q16 is registered as a QueryId and round-trips its per-pipeline configuration (the anti-join pipeline). Plan
  // structure itself is not built here because GeneratePqp() lists the input tables on S3.
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-5",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ16, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ17Config) {
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-3",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ17, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ18Config) {
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-4",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kPartitionedHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ18, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

TEST_F(PqpGeneratorTest, SerializeDeserializeTpchQ19Config) {
  // Q19 is registered as a QueryId and round-trips its per-pipeline configuration. Plan structure itself is not
  // built here because GeneratePqp() lists the input tables on S3.
  auto const query_configuration = Aws::Utils::Json::JsonValue().WithObject(
      "pipeline-3",
      Aws::Utils::Json::JsonValue()
          .WithInt64("worker_count", 4)
          .WithString("join_algorithm", std::string(magic_enum::enum_name(JoinAlgorithm::kBroadcastHashJoin))));
  const auto compiler_config = std::make_shared<TpchPqpGeneratorConfig>(
      CompilerName::kTpch, QueryId::kTpchQ19, ScaleFactor::kSf1, ObjectReference(kSkyriseTestBucket, "storage_prefix"),
      query_configuration);
  const Aws::Utils::Json::JsonValue serialized_compiler_config = compiler_config->ToJson();
  const auto deserialized_compiler_config = AbstractCompilerConfig::FromJson(serialized_compiler_config);
  const auto derived_compiler_config = std::dynamic_pointer_cast<TpchPqpGeneratorConfig>(deserialized_compiler_config);
  ASSERT_EQ(*derived_compiler_config, *compiler_config);
}

}  // namespace skyrise
