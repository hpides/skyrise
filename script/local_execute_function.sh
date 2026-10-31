#!/bin/bash
# The EC2 storage benchmark uploads this helper and response_generator.sh together.
set -euo pipefail

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
    echo "Usage: $0 <function binary> '<JSON payload>'"
    echo "Run a function with the EC2 benchmark's local Ncat runtime on port 8080."
    exit 0
fi
if [[ $# != 2 || ! -x $1 ]]; then
    echo "Usage: $0 <executable function binary> '<JSON payload>'" >&2
    exit 1
fi

# EC2 benchmark instances bootstrap this dependency on Amazon Linux.
if ! command -v nc >/dev/null; then
    if [[ $(id -u) == 0 ]] && command -v yum >/dev/null; then
        yum install -y nc
    else
        echo "Ncat is required (Amazon Linux: sudo dnf install nc)." >&2
        exit 1
    fi
fi

function_binary=$(cd "$(dirname "$1")" && pwd)/$(basename "$1")
export SKYRISE_LOCAL_PAYLOAD=$2
export SKYRISE_RESPONSE_SCRIPT
SKYRISE_RESPONSE_SCRIPT=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/response_generator.sh
export AWS_LAMBDA_RUNTIME_API=localhost:8080
listener_pid=''
cleanup() {
    if [[ -n $listener_pid ]]; then
        kill "$listener_pid" 2>/dev/null || true
        wait "$listener_pid" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
: > function_out.txt
# Pass the payload through the environment so JSON quotes cannot become shell commands.
# The single quotes intentionally defer variable expansion to Ncat's child shell.
# shellcheck disable=SC2016
nc -l -k -o function_out.txt -p 8080 -c 'bash "$SKYRISE_RESPONSE_SCRIPT"' &
listener_pid=$!
sleep 0.1
kill -0 "$listener_pid" 2>/dev/null || { echo "Could not start Ncat on port 8080" >&2; exit 1; }
"$function_binary"
sleep 3
sync
