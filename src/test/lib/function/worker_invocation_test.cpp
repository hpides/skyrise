#include "function/worker_invocation.hpp"

#include <random>
#include <vector>

#include <aws/core/utils/base64/Base64.h>
#include <gtest/gtest.h>

#include "compiler/physical_query_plan/pipeline_fragment_template.hpp"
#include "constants.hpp"
#include "testing/aws_test.hpp"
#include "utils/compression.hpp"

namespace skyrise {

class WorkerInvocationTest : public ::testing::Test {
 private:
  const AwsApi aws_api_;
};

TEST_F(WorkerInvocationTest, DuplicateExecutionsUseDifferentOutputObjects) {
  const ObjectReference target("bucket", "prefix/output.parquet");
  const auto first = MakeWorkerOutputObject(target, FileFormat::kParquet);
  const auto duplicate = MakeWorkerOutputObject(target, FileFormat::kParquet);
  EXPECT_EQ(first.bucket_name, target.bucket_name);
  EXPECT_TRUE(first.identifier.starts_with("prefix/output-"));
  EXPECT_TRUE(first.identifier.ends_with(".parquet"));
  EXPECT_NE(first.identifier, duplicate.identifier);
  EXPECT_NE(first.identifier, target.identifier);
  EXPECT_EQ(target.identifier, "prefix/output.parquet");
}

TEST_F(WorkerInvocationTest, PreservesMetadataAndFallsBackForOversizedMessages) {
  for (const size_t metadata_size : {size_t{100}, size_t{2000000}}) {
    // Keep the incompressible payload fixture reproducible.
    // NOLINTNEXTLINE(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    std::mt19937 generator(42);
    std::string metadata(metadata_size, ' ');
    for (auto& character : metadata) {
      character = static_cast<char>('!' + (generator() % 90));
    }
    ObjectReference object("bucket", "prefix/producer/object", "etag", std::vector<int32_t>{3}, metadata);
    object.size_bytes = 123456;
    const PipelineFragmentDefinition definition({{"import", {object}}}, ObjectReference("bucket", "out/file"),
                                                FileFormat::kCsv);
    Aws::Utils::Array<Aws::Utils::Json::JsonValue> fragments(1);
    fragments[0] =
        Aws::Utils::Json::JsonValue().WithObject(kWorkerRequestFragmentDefinitionAttribute, definition.ToJson());
    const auto request = Aws::Utils::Json::JsonValue()
                             .WithString(kWorkerRequestIdAttribute, "worker-1")
                             .WithArray(kWorkerRequestFragmentDefinitionsAttribute, fragments);
    const auto payload = SerializeWorkerInvocationRequest(request);
    EXPECT_LE(payload.size(), 1024u * 1024u);
    const Aws::Utils::Json::JsonValue envelope(payload);
    const auto compressed = Aws::Utils::Base64::Base64().Decode(envelope.View().GetString(kRequestCompressedAttribute));
    const Aws::Utils::Json::JsonValue restored(
        Decompress(std::string(reinterpret_cast<const char*>(compressed.GetUnderlyingData()), compressed.GetLength()),
                   envelope.View().GetInt64(kRequestDecompressedSizeAttribute)));
    ASSERT_TRUE(restored.WasParseSuccessful());
    EXPECT_EQ(restored.View().GetString(kWorkerRequestIdAttribute), "worker-1");
    const auto decoded = PipelineFragmentDefinition::FromJson(
        restored.View().GetArray(kWorkerRequestFragmentDefinitionsAttribute)[0].GetObject(
            kWorkerRequestFragmentDefinitionAttribute));
    if (metadata_size > 100) {
      object.parquet_metadata.clear();
    }
    EXPECT_EQ(decoded.identity_to_objects.at("import").front(), object);
    EXPECT_EQ(decoded.target_object, definition.target_object);
    EXPECT_EQ(decoded.target_format, definition.target_format);
  }
}

TEST_F(WorkerInvocationTest, RetriesDefaultCompressionBeforeDroppingMetadata) {
  // Repeated random fragments produce a request that fits only with the default compression level.
  // NOLINTNEXTLINE(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
  std::mt19937 generator(42);
  std::vector<std::string> dictionary(200, std::string(64, ' '));
  for (auto& entry : dictionary) {
    for (auto& character : entry) {
      character = static_cast<char>('A' + (generator() % 26));
    }
  }
  std::string metadata;
  metadata.reserve(size_t{120000} * 64);
  for (size_t i = 0; i < 120000; ++i) {
    metadata += dictionary[generator() % dictionary.size()];
  }
  const ObjectReference object("bucket", "prefix/producer/object", "", std::vector<int32_t>{3}, metadata, 123456);
  const PipelineFragmentDefinition definition({{"import", {object}}}, ObjectReference("bucket", "out/file"),
                                              FileFormat::kCsv);
  Aws::Utils::Array<Aws::Utils::Json::JsonValue> fragments(1);
  fragments[0] =
      Aws::Utils::Json::JsonValue().WithObject(kWorkerRequestFragmentDefinitionAttribute, definition.ToJson());
  const auto request = Aws::Utils::Json::JsonValue().WithArray(kWorkerRequestFragmentDefinitionsAttribute, fragments);
  const auto json = request.View().WriteCompact();
  EXPECT_GT(Aws::Utils::Base64::Base64().Encode(Compress(json, 1)).size(), 1024u * 1024u);
  EXPECT_LT(Aws::Utils::Base64::Base64().Encode(Compress(json)).size(), 1024u * 1024u);

  const auto payload = SerializeWorkerInvocationRequest(request);
  ASSERT_LE(payload.size(), 1024u * 1024u);
  const Aws::Utils::Json::JsonValue envelope(payload);
  const auto compressed = Aws::Utils::Base64::Base64().Decode(envelope.View().GetString(kRequestCompressedAttribute));
  const Aws::Utils::Json::JsonValue restored(
      Decompress(std::string(reinterpret_cast<const char*>(compressed.GetUnderlyingData()), compressed.GetLength()),
                 envelope.View().GetInt64(kRequestDecompressedSizeAttribute)));
  ASSERT_TRUE(restored.WasParseSuccessful());
  const auto decoded = PipelineFragmentDefinition::FromJson(
      restored.View().GetArray(kWorkerRequestFragmentDefinitionsAttribute)[0].GetObject(
          kWorkerRequestFragmentDefinitionAttribute));
  EXPECT_EQ(decoded, definition);
  EXPECT_EQ(request.View().WriteCompact(), json);
}

}  // namespace skyrise
