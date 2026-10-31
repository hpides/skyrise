#pragma once

#include <memory>
#include <stop_token>
#include <string>
#include <thread>

#include <aws/sqs/SQSClient.h>

namespace skyrise {

// Relays a function's Lambda failure records into the response queues specified by the original worker requests.
// The thread owns its client and queue URL; its jthread requests stop and joins before destruction completes.
class SqsFailureRelay {
 public:
  SqsFailureRelay(std::shared_ptr<const Aws::SQS::SQSClient> sqs_client, std::string failure_queue_url);

  void RequestStop();
  void Join();

 private:
  static void Run(const std::stop_token& stop_token, const std::shared_ptr<const Aws::SQS::SQSClient>& sqs_client,
                  const std::string& failure_queue_url);

  std::jthread thread_;
};

}  // namespace skyrise
