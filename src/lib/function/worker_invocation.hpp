#pragma once

#include <string>

#include <aws/core/utils/json/JsonSerializer.h>

#include "types.hpp"

namespace skyrise {

// Compress worker requests, omitting optional producer metadata if necessary to fit the asynchronous payload limit.
std::string SerializeWorkerInvocationRequest(const Aws::Utils::Json::JsonValue& request);

// A duplicate Lambda delivery must not overwrite the object whose metadata another execution already reported.
ObjectReference MakeWorkerOutputObject(const ObjectReference& target, FileFormat format);

}  // namespace skyrise
