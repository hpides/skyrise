#!/bin/bash

set -euo pipefail
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
run_args=()
test_args=()
filter_set=false
use_aws=false
while (( $# )); do
    case "$1" in
        -h|--help)
            cat <<'HELP'
Usage: run_tests.sh [--aws] [--build-dir DIR] [Google Test arguments...]
Runs local tests by default (--gtest_filter=-Aws*), with no AWS CLI or credentials required.
Use --aws to enable AWS credentials and the full suite, or supply a narrower --gtest_filter.
Examples:
  run_tests.sh
  run_tests.sh --gtest_filter='HashJoinOperatorTest.*'
  run_tests.sh --aws --gtest_filter='AwsS3StorageTest.*'
HELP
            exit 0
            ;;
        --aws) use_aws=true; run_args+=(--aws) ;;
        -b|--build-dir)
            [[ $# -ge 2 && -n $2 ]] || { echo "Missing build directory" >&2; exit 1; }
            run_args+=(--build-dir "$2"); shift
            ;;
        --gtest_filter=*) filter_set=true; test_args+=("$1") ;;
        --gtest_filter)
            [[ $# -ge 2 && -n $2 ]] || { echo "Missing test filter" >&2; exit 1; }
            filter_set=true; test_args+=("--gtest_filter=$2"); shift
            ;;
        --gtest_*|--help=*) test_args+=("$1") ;;
        *) echo "Unknown argument: $1. Use --help for usage." >&2; exit 1 ;;
    esac
    shift
done
if [[ $filter_set == false && $use_aws == false ]]; then
    test_args+=(--gtest_filter=-Aws*)
fi
exec "$script_dir/run.sh" ${run_args[@]+"${run_args[@]}"} -- bin/skyriseTest ${test_args[@]+"${test_args[@]}"}
