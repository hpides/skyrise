#include "storage/backend/s3_utils.hpp"

#include <deque>
#include <mutex>
#include <sstream>

#include <aws/core/auth/AWSCredentials.h>
#include <aws/s3/model/CreateBucketRequest.h>
#include <aws/s3/model/DeleteBucketRequest.h>
#include <aws/s3/model/DeleteObjectsRequest.h>
#include <aws/s3/model/ListObjectsRequest.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <gtest/gtest.h>

#include "testing/aws_test.hpp"

namespace skyrise {
namespace {

Aws::S3::S3ClientConfiguration S3TestConfig() {
  Aws::S3::S3ClientConfiguration config;
  config.region = "us-east-1";
  return config;
}

Aws::S3::S3Error AccessDenied() {
  return {Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::ACCESS_DENIED, "AccessDenied",
                                                   "Injected S3 failure", false)};
}

class BucketClient : public Aws::S3::S3Client {
 public:
  BucketClient() : S3Client(Aws::Auth::AWSCredentials("test", "test"), nullptr, S3TestConfig()) {}

  Aws::S3::Model::ListBucketsOutcome ListBuckets(const Aws::S3::Model::ListBucketsRequest& /*request*/) const override {
    return list_buckets_outcome;
  }

  Aws::S3::Model::CreateBucketOutcome CreateBucket(const Aws::S3::Model::CreateBucketRequest& request) const override {
    created_buckets.push_back(request.GetBucket());
    return create_bucket_outcome;
  }

  Aws::S3::Model::HeadObjectOutcome HeadObject(const Aws::S3::Model::HeadObjectRequest& request) const override {
    EXPECT_EQ(request.GetBucket(), "test-bucket");
    EXPECT_EQ(request.GetKey(), "object");
    return head_object_outcome;
  }

  Aws::S3::Model::PutObjectOutcome PutObject(const Aws::S3::Model::PutObjectRequest& request) const override {
    const std::scoped_lock lock(upload_mutex);
    EXPECT_EQ(request.GetBucket(), "test-bucket");
    std::ostringstream contents;
    contents << request.GetBody()->rdbuf();
    uploaded_objects.emplace(request.GetKey(), contents.str());
    return request.GetKey() == "failure" ? Aws::S3::Model::PutObjectOutcome(AccessDenied())
                                         : Aws::S3::Model::PutObjectOutcome(Aws::S3::Model::PutObjectResult());
  }

  Aws::S3::Model::ListObjectsOutcome ListObjects(const Aws::S3::Model::ListObjectsRequest& request) const override {
    EXPECT_EQ(request.GetBucket(), "test-bucket");
    if (list_pages.empty()) {
      ADD_FAILURE() << "Unexpected extra listing; cleanup must stop on failure or the last page.";
      return AccessDenied();
    }
    auto outcome = list_pages.front();
    list_pages.pop_front();
    return outcome;
  }

  Aws::S3::Model::DeleteObjectsOutcome DeleteObjects(
      const Aws::S3::Model::DeleteObjectsRequest& request) const override {
    EXPECT_EQ(request.GetBucket(), "test-bucket");
    deleted_objects.push_back(request.GetDelete().GetObjects());
    return delete_objects_outcome;
  }

  Aws::S3::Model::DeleteBucketOutcome DeleteBucket(const Aws::S3::Model::DeleteBucketRequest& request) const override {
    EXPECT_EQ(request.GetBucket(), "test-bucket");
    ++deleted_buckets;
    EXPECT_TRUE(list_pages.empty());
    return delete_bucket_outcome;
  }

  Aws::S3::Model::ListBucketsOutcome list_buckets_outcome{Aws::S3::Model::ListBucketsResult()};
  Aws::S3::Model::CreateBucketOutcome create_bucket_outcome{Aws::S3::Model::CreateBucketResult()};
  Aws::S3::Model::HeadObjectOutcome head_object_outcome{Aws::S3::Model::HeadObjectResult()};
  Aws::S3::Model::DeleteObjectsOutcome delete_objects_outcome{Aws::S3::Model::DeleteObjectsResult()};
  Aws::S3::Model::DeleteBucketOutcome delete_bucket_outcome{Aws::NoResult()};
  mutable std::deque<Aws::S3::Model::ListObjectsOutcome> list_pages;
  mutable std::vector<Aws::String> created_buckets;
  mutable std::vector<Aws::Vector<Aws::S3::Model::ObjectIdentifier>> deleted_objects;
  mutable size_t deleted_buckets = 0;
  mutable std::mutex upload_mutex;
  mutable std::map<std::string, std::string> uploaded_objects;
};

}  // namespace

class S3UtilsTest : public ::testing::Test {
 protected:
  const AwsApi aws_api_;
  const std::shared_ptr<BucketClient> client_ = std::make_shared<BucketClient>();
};

TEST_F(S3UtilsTest, CreatesOnlyTheMissingBucket) {
  client_->list_buckets_outcome =
      Aws::S3::Model::ListBucketsResult().AddBuckets(Aws::S3::Model::Bucket().WithName("existing"));
  CreateS3BucketIfNotExists(client_, "existing");
  EXPECT_TRUE(client_->created_buckets.empty());
  CreateS3BucketIfNotExists(client_, "missing");
  EXPECT_EQ(client_->created_buckets, (std::vector<Aws::String>{"missing"}));
}

TEST_F(S3UtilsTest, BucketCreationPropagatesListingAndCreationFailures) {
  client_->list_buckets_outcome = AccessDenied();
  EXPECT_THROW(CreateS3BucketIfNotExists(client_, "test-bucket"), std::logic_error);
  EXPECT_TRUE(client_->created_buckets.empty());
  client_->list_buckets_outcome = Aws::S3::Model::ListBucketsResult();
  client_->create_bucket_outcome = AccessDenied();
  EXPECT_THROW(CreateS3BucketIfNotExists(client_, "test-bucket"), std::logic_error);
}

TEST_F(S3UtilsTest, ExistenceUsesTheRequestedObject) {
  EXPECT_TRUE(ObjectExists(client_, "object", "test-bucket"));
  client_->head_object_outcome = AccessDenied();
  EXPECT_FALSE(ObjectExists(client_, "object", "test-bucket"));
}

TEST_F(S3UtilsTest, UploadsPreserveKeysAndBodiesAndReportFailures) {
  UploadObjectToS3(client_, "single", std::make_shared<std::stringstream>("one"), 3, "test-bucket");
  UploadObjectsToS3Parallel(client_,
                            {
                                {"first", std::make_shared<std::stringstream>("first body"), 10},
                                {"second", std::make_shared<std::stringstream>("second body"), 11},
                            },
                            "test-bucket");
  EXPECT_EQ(client_->uploaded_objects, (std::map<std::string, std::string>{
                                           {"single", "one"}, {"first", "first body"}, {"second", "second body"}}));
  EXPECT_THROW(UploadObjectToS3(client_, "failure", std::make_shared<std::stringstream>("body"), 4, "test-bucket"),
               std::logic_error);
}

TEST_F(S3UtilsTest, DeletesEveryListedPageBeforeDeletingTheBucket) {
  client_->list_pages = {
      Aws::S3::Model::ListObjectsResult()
          .WithIsTruncated(true)
          .AddContents(Aws::S3::Model::Object().WithKey("first"))
          .AddContents(Aws::S3::Model::Object().WithKey("second")),
      Aws::S3::Model::ListObjectsResult().WithIsTruncated(false).AddContents(Aws::S3::Model::Object().WithKey("last")),
  };
  EmptyAndDeleteS3Bucket(client_, "test-bucket");
  ASSERT_EQ(client_->deleted_objects.size(), 2);
  ASSERT_EQ(client_->deleted_objects[0].size(), 2);
  ASSERT_EQ(client_->deleted_objects[1].size(), 1);
  EXPECT_EQ(client_->deleted_objects[0][0].GetKey(), "first");
  EXPECT_EQ(client_->deleted_objects[0][1].GetKey(), "second");
  EXPECT_EQ(client_->deleted_objects[1][0].GetKey(), "last");
  EXPECT_EQ(client_->deleted_buckets, 1);
}

TEST_F(S3UtilsTest, EmptyBucketDoesNotSendAnEmptyDeleteRequest) {
  client_->list_pages = {Aws::S3::Model::ListObjectsResult()};
  EmptyAndDeleteS3Bucket(client_, "test-bucket");
  EXPECT_TRUE(client_->deleted_objects.empty());
  EXPECT_EQ(client_->deleted_buckets, 1);
}

TEST_F(S3UtilsTest, ListingAndDeleteRequestFailuresStopCleanup) {
  client_->list_pages = {AccessDenied()};
  EXPECT_THROW(EmptyAndDeleteS3Bucket(client_, "test-bucket"), std::logic_error);
  EXPECT_TRUE(client_->deleted_objects.empty());
  EXPECT_EQ(client_->deleted_buckets, 0);

  client_->list_pages = {Aws::S3::Model::ListObjectsResult().AddContents(Aws::S3::Model::Object().WithKey("object"))};
  client_->delete_objects_outcome = AccessDenied();
  EXPECT_THROW(EmptyAndDeleteS3Bucket(client_, "test-bucket"), std::logic_error);
  EXPECT_EQ(client_->deleted_buckets, 0);
}

TEST_F(S3UtilsTest, PerObjectDeletionFailuresAreNotMistakenForSuccess) {
  client_->list_pages = {Aws::S3::Model::ListObjectsResult().AddContents(Aws::S3::Model::Object().WithKey("denied"))};
  client_->delete_objects_outcome = Aws::S3::Model::DeleteObjectsResult().AddErrors(
      Aws::S3::Model::Error().WithKey("denied").WithCode("AccessDenied").WithMessage("Object is protected"));
  EXPECT_THROW(EmptyAndDeleteS3Bucket(client_, "test-bucket"), std::logic_error);
  EXPECT_EQ(client_->deleted_buckets, 0);
}

TEST_F(S3UtilsTest, BucketDeletionFailuresAreReported) {
  client_->list_pages = {Aws::S3::Model::ListObjectsResult()};
  client_->delete_bucket_outcome = AccessDenied();
  EXPECT_THROW(EmptyAndDeleteS3Bucket(client_, "test-bucket"), std::logic_error);
}

}  // namespace skyrise
