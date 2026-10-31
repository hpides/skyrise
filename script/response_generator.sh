#!/bin/bash
set -euo pipefail
sync;
response="HTTP/1.1 200
lambda-runtime-aws-request-id:$RANDOM
Connection: Keep-Alive
Content-Type: application/json

${1:-${SKYRISE_LOCAL_PAYLOAD:-}}" # Payload goes into the body.

if [ "$(wc -l < "function_out.txt")" -le 12 ]; then
    printf '%s\n' "$response";
    else printf '%s\n' "HTTP/1.1 404"
fi
