#!/bin/bash

set -euo pipefail
# shellcheck source=script/build/docker/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

format_args=()
case "${1:---check}" in
    -h|--help)
        echo "Usage: run_format.sh [--check|--fix]"
        echo "Check C++ formatting (default), or explicitly apply fixes."
        exit 0
        ;;
    --check) ;;
    --fix) format_args+=(--fix) ;;
    *) fail "Unknown argument: $1. Use --help for usage." ;;
esac
(( $# <= 1 )) || fail "Too many arguments"
prepare_docker
exec docker "${DOCKER_ARGS[@]}" "$DOCKER_IMAGE" python3 script/build/run_clang_format.py \
    --clang_format_binary clang-format --source_dir src ${format_args[@]+"${format_args[@]}"}
