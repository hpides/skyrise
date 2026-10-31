#pragma once

#include <string>

#include <aws/core/Aws.h>
#include <aws/iam/IAMClient.h>
#include <aws/lambda/LambdaClient.h>
#include <aws/lambda/model/FunctionCode.h>
#include <aws/sqs/SQSClient.h>

#include "function/function_config.hpp"

namespace skyrise {

std::string GetProjectDirectoryPath();

std::string GetFunctionZipFilePath(const std::string& zip_file_name);

Aws::Utils::CryptoBuffer OpenFunctionZipFile(const std::string& zip_file_path);

Aws::Lambda::Model::FunctionCode GetRemoteFunctionCode(const std::string& function_path,
                                                       const std::string& function_name);

bool IsActive(const std::shared_ptr<const Aws::Lambda::LambdaClient>& lambda_client, const std::string& function_name);

/**
 * Deploys the functions. Asynchronous retries are disabled for every function. If an SQS client is given, each
 * function additionally gets a failure queue (see kFunctionFailureQueueSuffix) as its OnFailure destination, which
 * the coordinator uses to fail pipelines of crashed workers promptly; DeleteFunction() removes it again.
 */
void UploadFunctions(const std::shared_ptr<const Aws::IAM::IAMClient>& iam_client,
                     const std::shared_ptr<const Aws::Lambda::LambdaClient>& lambda_client,
                     const std::vector<FunctionDeployable>& function_deployables, const bool enable_tracing,
                     const std::shared_ptr<const Aws::SQS::SQSClient>& sqs_client = nullptr);

void UploadFunctions(const std::shared_ptr<const Aws::IAM::IAMClient>& iam_client,
                     const std::shared_ptr<const Aws::Lambda::LambdaClient>& lambda_client,
                     const std::vector<FunctionConfig>& function_configs, const bool enable_tracing,
                     const std::shared_ptr<const Aws::SQS::SQSClient>& sqs_client = nullptr);

void DeleteFunction(const std::shared_ptr<const Aws::Lambda::LambdaClient>& lambda_client,
                    const std::string& function_name,
                    const std::shared_ptr<const Aws::SQS::SQSClient>& sqs_client = nullptr);

}  // namespace skyrise
