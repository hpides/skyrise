#include "worker_invocation.hpp"

#include <aws/core/utils/UUID.h>
#include <aws/core/utils/base64/Base64.h>

#include "compiler/physical_query_plan/pipeline_fragment_template.hpp"
#include "configuration.hpp"
#include "utils/compression.hpp"

namespace skyrise {

ObjectReference MakeWorkerOutputObject(const ObjectReference& target, const FileFormat format) {
  const std::string extension = GetFormatExtension(format);
  auto identifier = target.identifier;
  if (identifier.ends_with(extension)) {
    identifier.resize(identifier.size() - extension.size());
  }
  identifier += "-" + static_cast<Aws::String>(Aws::Utils::UUID::RandomUUID()) + extension;
  return ObjectReference(target.bucket_name, std::move(identifier));
}

std::string SerializeWorkerInvocationRequest(const Aws::Utils::Json::JsonValue& request) {
  const auto serialize = [](const Aws::Utils::Json::JsonView& view,
                            const std::optional<int> compression_level = std::nullopt) {
    auto payload = view.WriteCompact();
    if constexpr (kLambdaFunctionInvocationPayloadCompression) {
      payload = Aws::Utils::Json::JsonValue()
                    .WithString(kRequestCompressedAttribute,
                                Aws::Utils::Base64::Base64().Encode(Compress(payload, compression_level)))
                    .WithInt64(kRequestDecompressedSizeAttribute, payload.size())
                    .View()
                    .WriteCompact();
    }
    return payload;
  };

  // https://docs.aws.amazon.com/lambda/latest/dg/gettingstarted-limits.html
  constexpr size_t kAsyncPayloadLimit = 1_MB;
  // Most requests fit comfortably. Fast gzip reduces the coordinator's serial launch work while retaining the
  // existing wire format. Near the limit, retry the default level before discarding useful producer metadata.
  auto payload = serialize(request.View(), 1);
  if constexpr (kLambdaFunctionInvocationPayloadCompression) {
    if (payload.size() > kAsyncPayloadLimit) {
      payload = serialize(request.View());
    }
  }
  if (payload.size() <= kAsyncPayloadLimit) {
    return payload;
  }

  const auto definitions = request.View().GetArray(kWorkerRequestFragmentDefinitionsAttribute);
  Aws::Utils::Array<Aws::Utils::Json::JsonValue> fragments(definitions.GetLength());
  for (size_t i = 0; i < definitions.GetLength(); ++i) {
    const auto definition =
        PipelineFragmentDefinition::FromJson(definitions[i].GetObject(kWorkerRequestFragmentDefinitionAttribute));
    fragments[i] =
        Aws::Utils::Json::JsonValue().WithObject(kWorkerRequestFragmentDefinitionAttribute, definition.ToJson(false));
  }
  auto fallback_request = request;
  fallback_request.WithArray(kWorkerRequestFragmentDefinitionsAttribute, std::move(fragments));
  payload = serialize(fallback_request.View());
  Assert(payload.size() <= kAsyncPayloadLimit, "Worker invocation exceeds Lambda's asynchronous payload limit.");
  return payload;
}

}  // namespace skyrise
