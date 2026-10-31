#include <atomic>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include <aws/core/auth/AWSCredentials.h>
#include <gtest/gtest.h>

#include "storage/backend/s3_storage.hpp"
#include "testing/aws_test.hpp"

namespace skyrise {
namespace {

class MultipartS3Client : public Aws::S3::S3Client {
 public:
  MultipartS3Client() : S3Client(Aws::Auth::AWSCredentials("test", "test"), nullptr, Config()) {}

  static Aws::S3::S3ClientConfiguration Config() {
    Aws::S3::S3ClientConfiguration config;
    config.region = "us-east-1";
    return config;
  }

  Aws::S3::Model::CreateMultipartUploadOutcome CreateMultipartUpload(
      const Aws::S3::Model::CreateMultipartUploadRequest& /*request*/) const override {
    return Aws::S3::Model::CreateMultipartUploadResult().WithUploadId("upload");
  }

  Aws::S3::Model::UploadPartOutcome UploadPart(const Aws::S3::Model::UploadPartRequest& request) const override {
    if (request.GetPartNumber() == failing_part) {
      return Aws::S3::S3Error(Aws::Client::AWSError<Aws::S3::S3Errors>(
          Aws::S3::S3Errors::NETWORK_CONNECTION, "NetworkError", "Injected part upload failure", false));
    }
    return Aws::S3::Model::UploadPartResult().WithETag("etag-" + std::to_string(request.GetPartNumber()));
  }

  Aws::S3::Model::CompleteMultipartUploadOutcome CompleteMultipartUpload(
      const Aws::S3::Model::CompleteMultipartUploadRequest& request) const override {
    ++completion_count;
    completed_parts = request.GetMultipartUpload().GetParts();
    if (fail_completion) {
      return Aws::S3::S3Error(Aws::Client::AWSError<Aws::S3::S3Errors>(Aws::S3::S3Errors::UNKNOWN, "MalformedXML",
                                                                       "Injected completion failure", false));
    }
    return Aws::S3::Model::CompleteMultipartUploadResult();
  }

  Aws::S3::Model::AbortMultipartUploadOutcome AbortMultipartUpload(
      const Aws::S3::Model::AbortMultipartUploadRequest& /*request*/) const override {
    ++abort_count;
    return Aws::S3::Model::AbortMultipartUploadResult();
  }

  int failing_part = 0;
  bool fail_completion = false;
  mutable std::atomic_size_t completion_count{0};
  mutable std::atomic_size_t abort_count{0};
  mutable Aws::Vector<Aws::S3::Model::CompletedPart> completed_parts;
};

}  // namespace

class S3MultipartUploaderTest : public ::testing::Test {
 protected:
  AwsApi aws_api_;
};

TEST_F(S3MultipartUploaderTest, ConcurrentUploadsProduceACompleteOrderedManifest) {
  const auto client = std::make_shared<MultipartS3Client>();
  S3MultipartUploader uploader(client, "bucket", "object");
  uploader.Initialize();
  constexpr int kPartCount = 1024;
  for (int i = 0; i < kPartCount; ++i) {
    uploader.UploadPartAsync(std::make_shared<std::stringbuf>("part"));
  }

  ASSERT_FALSE(uploader.Finalize().IsError());
  ASSERT_EQ(client->completed_parts.size(), kPartCount);
  for (int i = 0; i < kPartCount; ++i) {
    EXPECT_EQ(client->completed_parts[i].GetPartNumber(), i + 1);
    EXPECT_EQ(client->completed_parts[i].GetETag(), "etag-" + std::to_string(i + 1));
  }
  EXPECT_EQ(client->completion_count, 1);
  EXPECT_EQ(client->abort_count, 0);
}

TEST_F(S3MultipartUploaderTest, FailedPartAbortsAndReturnsTheUploadError) {
  const auto client = std::make_shared<MultipartS3Client>();
  client->failing_part = 1;
  S3MultipartUploader uploader(client, "bucket", "object");
  uploader.Initialize();
  uploader.UploadPartAsync(std::make_shared<std::stringbuf>("first"));
  uploader.UploadPartAsync(std::make_shared<std::stringbuf>("second"));

  const auto error = uploader.Finalize();
  EXPECT_EQ(error.GetType(), StorageErrorType::kIOError);
  EXPECT_EQ(error.GetMessage(), "Injected part upload failure");
  EXPECT_EQ(client->completion_count, 0);
  EXPECT_EQ(client->abort_count, 1);
  EXPECT_FALSE(uploader.IsInitialized());
}

TEST_F(S3MultipartUploaderTest, FailedCompletionAbortsAndReturnsTheCommitError) {
  const auto client = std::make_shared<MultipartS3Client>();
  client->fail_completion = true;
  S3MultipartUploader uploader(client, "bucket", "object");
  uploader.Initialize();
  uploader.UploadPartAsync(std::make_shared<std::stringbuf>("part"));

  const auto error = uploader.Finalize();
  EXPECT_TRUE(error.IsError());
  EXPECT_EQ(error.GetMessage(), "Injected completion failure");
  EXPECT_EQ(client->completion_count, 1);
  EXPECT_EQ(client->abort_count, 1);
  EXPECT_FALSE(uploader.IsInitialized());
}

class AwsS3Test : public ::testing::Test {};

TEST_F(AwsS3Test, TestErrorTranslation) {
  const std::map<StorageErrorType, std::vector<Aws::S3::S3Errors>> mapping = {
      {
          StorageErrorType::kInvalidArgument,
          {
              Aws::S3::S3Errors::INCOMPLETE_SIGNATURE,
              Aws::S3::S3Errors::INVALID_ACTION,
              Aws::S3::S3Errors::INVALID_PARAMETER_COMBINATION,
              Aws::S3::S3Errors::INVALID_PARAMETER_VALUE,
              Aws::S3::S3Errors::INVALID_QUERY_PARAMETER,
              Aws::S3::S3Errors::INVALID_SIGNATURE,
              Aws::S3::S3Errors::MALFORMED_QUERY_STRING,
              Aws::S3::S3Errors::MISSING_ACTION,
              Aws::S3::S3Errors::MISSING_PARAMETER,
              Aws::S3::S3Errors::OPT_IN_REQUIRED,
              Aws::S3::S3Errors::REQUEST_EXPIRED,
              Aws::S3::S3Errors::REQUEST_TIME_TOO_SKEWED,
          },
      },
      {StorageErrorType::kInternalError, {Aws::S3::S3Errors::INTERNAL_FAILURE, Aws::S3::S3Errors::SERVICE_UNAVAILABLE}},
      {StorageErrorType::kAlreadyExist, {Aws::S3::S3Errors::BUCKET_ALREADY_EXISTS}},
      {
          StorageErrorType::kPermissionDenied,
          {
              Aws::S3::S3Errors::ACCESS_DENIED,
              Aws::S3::S3Errors::BUCKET_ALREADY_OWNED_BY_YOU,
              Aws::S3::S3Errors::INVALID_ACCESS_KEY_ID,
              Aws::S3::S3Errors::INVALID_CLIENT_TOKEN_ID,
              Aws::S3::S3Errors::MISSING_AUTHENTICATION_TOKEN,
              Aws::S3::S3Errors::SIGNATURE_DOES_NOT_MATCH,
              Aws::S3::S3Errors::UNRECOGNIZED_CLIENT,
              Aws::S3::S3Errors::VALIDATION,
          },
      },

      {StorageErrorType::kNotFound, {Aws::S3::S3Errors::RESOURCE_NOT_FOUND}},
      {StorageErrorType::kTemporary, {Aws::S3::S3Errors::SLOW_DOWN, Aws::S3::S3Errors::THROTTLING}},
      {StorageErrorType::kIOError, {Aws::S3::S3Errors::NETWORK_CONNECTION, Aws::S3::S3Errors::REQUEST_TIMEOUT}},
      {
          StorageErrorType::kNotFound,
          {Aws::S3::S3Errors::NO_SUCH_BUCKET, Aws::S3::S3Errors::NO_SUCH_KEY, Aws::S3::S3Errors::NO_SUCH_UPLOAD},
      },
      {StorageErrorType::kUnknown, {Aws::S3::S3Errors::UNKNOWN}},

  };

  for (const auto& check : mapping) {
    for (const auto& error : check.second) {
      ASSERT_EQ(TranslateS3Error(error), check.first);
    }
  }
}

}  // namespace skyrise
