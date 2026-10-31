#!/bin/bash

set -euo pipefail
# shellcheck source=script/build/docker/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

usage() {
    cat <<'HELP'
Usage: build_project.sh [options] [-- CMake arguments...]
  -t, --build-type TYPE     Debug (default), Release, RelWithDebInfo, or MinSizeRel
  -b, --build-dir DIR       Repository-relative output directory (default: cmake-build-<type>)
  -m, --make-target TARGET  Build target; repeat for multiple targets (default: skyriseTest)
  -j, --jobs N              Parallel build jobs (default: Ninja's default parallelism)
  -c, --cmake OPTIONS       Legacy whitespace-separated CMake options; prefer arguments after --
  -f, --cmake-force         Accepted for compatibility; configuration is always refreshed
  -k, --ninja-tolerance N   Stop after N failed jobs, or 0 to keep going (default: 1)
  -d, --date DATE           Toolchain image tag date
  -p, --prefix PREFIX       Toolchain image repository (default: hpides)
  -v, --verbose            Show build commands
  -h, --help               Show this help

Set SKYRISE_BUILD_IMAGE to use a custom toolchain image. Examples:
  build_project.sh
  build_project.sh -t Release -m system-benchmark
  build_project.sh -m all -j 4 -- -DSKYRISE_ENABLE_CLANG_TIDY=ON
HELP
}

build_dir=''
build_type=Debug
jobs=${CMAKE_BUILD_PARALLEL_LEVEL:-}
tolerance=1
verbose=false
targets=()
cmake_options=()
while (( $# )); do
    case "$1" in
        -h|--help) usage; exit 0 ;;
        -f|--cmake-force) ;;
        -v|--verbose) verbose=true ;;
        --) shift; cmake_options+=("$@"); break ;;
        -b|--build-dir) require_value "$@"; build_dir=$2; shift ;;
        -t|--build-type) require_value "$@"; build_type=$2; shift ;;
        -j|--jobs) require_value "$@"; jobs=$2; shift ;;
        -k|--ninja-tolerance) require_value "$@"; tolerance=$2; shift ;;
        -m|--make-target|--target) require_value "$@"; targets+=("$2"); shift ;;
        -d|--date) require_value "$@"; IMAGE_DATE=$2; shift ;;
        -p|--prefix) require_value "$@"; IMAGE_PREFIX=$2; shift ;;
        -c|--cmake)
            require_value "$@"
            read -r -a legacy_options <<< "$2"
            cmake_options+=(${legacy_options[@]+"${legacy_options[@]}"})
            shift
            ;;
        *) fail "Unknown argument: $1. Use --help for usage." ;;
    esac
    shift
done
case "$build_type" in
    Debug|Release|RelWithDebInfo|MinSizeRel) ;;
    *) fail "Unknown build type: $build_type" ;;
esac
[[ -z $jobs || $jobs =~ ^[1-9][0-9]*$ ]] || fail "--jobs must be a positive integer"
[[ $tolerance =~ ^[0-9]+$ ]] || fail "--ninja-tolerance must be a nonnegative integer"
if [[ -z $build_dir ]]; then
    build_dir="cmake-build-$(printf '%s' "$build_type" | tr '[:upper:]' '[:lower:]')"
fi
validate_build_dir "$build_dir"
if (( ${#targets[@]} == 0 )); then
    targets=(skyriseTest)
fi
prepare_docker
mkdir -p "$SOURCE_DIR/$build_dir"

# Always configure: options supplied on a later invocation must not silently disappear into an old cache.
docker "${DOCKER_ARGS[@]}" "$DOCKER_IMAGE" cmake -S "$PROJECT_MOUNT_POINT" \
    -B "$PROJECT_MOUNT_POINT/$build_dir" -G Ninja \
    -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_BUILD_TYPE="$build_type" \
    ${cmake_options[@]+"${cmake_options[@]}"}
build_args=(--build "$PROJECT_MOUNT_POINT/$build_dir" --target "${targets[@]}" --parallel)
if [[ -n $jobs ]]; then
    build_args+=("$jobs")
fi
if [[ $verbose == true ]]; then
    build_args+=(--verbose)
fi
exec docker "${DOCKER_ARGS[@]}" "$DOCKER_IMAGE" cmake "${build_args[@]}" -- -k "$tolerance"
