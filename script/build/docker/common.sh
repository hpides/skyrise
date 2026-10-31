#!/bin/bash
# Shared by the Docker entry points; this file is sourced, not executed.

SOURCE_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
PROJECT_MOUNT_POINT=/tmp/skyrise
# shellcheck source=script/build/docker/image.conf
source "$SOURCE_DIR/script/build/docker/image.conf"

fail() {
    echo "Error: $*" >&2
    exit 1
}

require_value() {
    [[ $# -ge 2 && -n $2 ]] || fail "Missing value for $1. Use --help for usage."
}

validate_build_dir() {
    case "$1" in
        ''|/*|..|../*|*/../*|*/..|.) fail "Build directory must be a subdirectory of the repository: $1" ;;
    esac
}

prepare_docker() {
    command -v docker >/dev/null || fail "Docker is required. Install and start Docker, then retry."
    # Used by each entry point after this helper returns.
    # shellcheck disable=SC2034
    DOCKER_IMAGE=${SKYRISE_BUILD_IMAGE:-${IMAGE_PREFIX}/${IMAGE_NAME}-${IMAGE_DATE}}
    DOCKER_ARGS=(run --rm --user "$(id -u):$(id -g)"
        --volume "$SOURCE_DIR:$PROJECT_MOUNT_POINT"
        --workdir "$PROJECT_MOUNT_POINT"
        --env "CCACHE_DIR=$PROJECT_MOUNT_POINT/ccache")
    if [[ -t 0 && -t 1 ]]; then
        DOCKER_ARGS+=(-it)
    fi
}

# AWS access is opt-in. Pass values via Docker's environment forwarding, never eval or command-line expansion.
add_aws_environment() {
    local variable config_file credentials_file credentials
    # BaseClient requires environment credentials. Resolve named/SSO profiles on the host, where its CLI is configured.
    if [[ -z ${AWS_ACCESS_KEY_ID:-} || -z ${AWS_SECRET_ACCESS_KEY:-} ]]; then
        command -v aws >/dev/null || fail "Export AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, or install AWS CLI v2."
        command -v python3 >/dev/null || fail "Python 3 is required to read credentials from AWS CLI v2."
        credentials=$(aws configure export-credentials --format process) || fail "Could not resolve AWS credentials."
        credentials=$(printf '%s' "$credentials" | python3 -c '
import json, sys
value = json.load(sys.stdin)
print(value["AccessKeyId"], value["SecretAccessKey"], value.get("SessionToken", ""))
') || fail "AWS CLI returned invalid credentials."
        read -r AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN <<< "$credentials"
        export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
    fi
    for variable in AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE \
        AWS_REGION AWS_DEFAULT_REGION AWS_EC2_METADATA_DISABLED \
        SKYRISE_DATASET_BUCKET SKYRISE_TEST_BUCKET SKYRISE_BENCHMARK_BUCKET; do
        if [[ -n ${!variable:-} ]]; then
            DOCKER_ARGS+=(--env "$variable")
        fi
    done
    config_file=${AWS_CONFIG_FILE:-$HOME/.aws/config}
    credentials_file=${AWS_SHARED_CREDENTIALS_FILE:-$HOME/.aws/credentials}
    if [[ -f $config_file ]]; then
        DOCKER_ARGS+=(--volume "$config_file:/tmp/skyrise-aws-config:ro" --env AWS_CONFIG_FILE=/tmp/skyrise-aws-config)
    fi
    if [[ -f $credentials_file ]]; then
        DOCKER_ARGS+=(--volume "$credentials_file:/tmp/skyrise-aws-credentials:ro"
            --env AWS_SHARED_CREDENTIALS_FILE=/tmp/skyrise-aws-credentials)
    fi
}
