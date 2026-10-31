#!/bin/bash

set -euo pipefail
# shellcheck source=script/build/docker/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

usage() {
    cat <<'HELP'
Usage: run.sh [--aws] [--build-dir DIR] -- COMMAND [ARGUMENTS...]
Run a command in the toolchain container, with the build directory as its working directory.
  --aws             Forward AWS credentials, profile, region, and Skyrise bucket settings
  -b, --build-dir    Repository-relative build directory (default: cmake-build-debug)
  -h, --help         Show this help
Set SKYRISE_BUILD_IMAGE to use a custom toolchain image.
Example: run.sh -b cmake-build-release -- bin/systemBenchmark --help
HELP
}

build_dir=cmake-build-debug
use_aws=false
while (( $# )); do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        --aws) use_aws=true ;;
        -b|--build-dir) require_value "$@"; build_dir=$2; shift ;;
        --) shift; break ;;
        *) fail "Unknown argument: $1. Separate the command with --." ;;
    esac
    shift
done
(( $# )) || fail "A command is required. Use --help for usage."
validate_build_dir "$build_dir"
[[ -d $SOURCE_DIR/$build_dir ]] || fail "Build directory does not exist: $build_dir. Run build_project.sh first."
prepare_docker
DOCKER_ARGS+=(--workdir "$PROJECT_MOUNT_POINT/$build_dir")
if [[ $use_aws == true ]]; then
    add_aws_environment
else
    DOCKER_ARGS+=(--env AWS_EC2_METADATA_DISABLED=true)
fi
exec docker "${DOCKER_ARGS[@]}" "$DOCKER_IMAGE" "$@"
