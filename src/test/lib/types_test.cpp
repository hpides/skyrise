#include "types.hpp"

#include <vector>

#include <gtest/gtest.h>

namespace skyrise {

// Plan 9: ObjectReference tests.

TEST(ObjectReferenceTest, ParseS3Uri) {
  const ObjectReference ref("s3://my-bucket/path/to/object.parquet");
  EXPECT_EQ(ref.bucket_name, "my-bucket");
  EXPECT_EQ(ref.identifier, "path/to/object.parquet");
  EXPECT_EQ(ref.S3Uri(), "s3://my-bucket/path/to/object.parquet");
}

TEST(ObjectReferenceTest, JsonRoundTripWithoutPartitions) {
  const ObjectReference ref("b", "id", "etag");
  const auto json = ref.ToJson();
  const ObjectReference round(json.View());
  EXPECT_EQ(round, ref);
  EXPECT_EQ(round.bucket_name, "b");
  EXPECT_EQ(round.identifier, "id");
  EXPECT_EQ(round.etag, "etag");
  EXPECT_FALSE(round.partitions.has_value());

  // Serialize() is an alias of ToJson().
  EXPECT_EQ(ref.Serialize().View().WriteCompact(), json.View().WriteCompact());
}

TEST(ObjectReferenceTest, JsonRoundTripWithPartitions) {
  const std::vector<int32_t> partitions = {1, 2, 3};
  const ObjectReference ref("bucket", "key", "etag", partitions);
  const auto json = ref.ToJson();
  const ObjectReference round(json.View());
  EXPECT_EQ(round, ref);
  ASSERT_TRUE(round.partitions.has_value());
  EXPECT_EQ(round.partitions.value(), partitions);
}

TEST(ObjectReferenceTest, FromJsonRoundTrip) {
  const ObjectReference ref("bucket", "key/deep/object.orc", "my-etag");
  const auto json = ref.ToJson();
  const auto deserialized = ObjectReference::FromJson(json.View());
  EXPECT_EQ(deserialized, ref);
}

TEST(ObjectReferenceTest, EqualityOperator) {
  const ObjectReference r1("b", "k", "e");
  const ObjectReference r2("b", "k", "e");
  EXPECT_TRUE(r1 == r2);

  const ObjectReference r3("b", "k", "different-etag");
  EXPECT_FALSE(r1 == r3);
}

TEST(ObjectReferenceTest, OptionalSizeSurvivesJsonWithoutChangingLegacyReferences) {
  ObjectReference ref("bucket", "object");
  EXPECT_FALSE(ref.ToJson().View().KeyExists("size_bytes"));
  EXPECT_FALSE(ObjectReference::FromJson(ref.ToJson().View()).size_bytes.has_value());
  for (const size_t size : {size_t{0}, size_t{5} * 1024 * 1024 * 1024}) {
    ref.size_bytes = size;
    const auto json = ref.ToJson();
    EXPECT_EQ(ObjectReference(json.View()), ref);
    EXPECT_EQ(ObjectReference::FromJson(json.View()), ref);
  }

  auto json = ref.ToJson();
  json.WithInt64("size_bytes", -1);
  EXPECT_THROW(ObjectReference::FromJson(json.View()), std::logic_error);
}

}  // namespace skyrise
