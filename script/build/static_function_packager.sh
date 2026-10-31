#!/bin/bash

set -euo pipefail

usage() {
    echo "Usage: $0 [-s] <binary path>"
    echo "Create <binary name>.zip in the current directory; -s strips only the packaged copy."
}

run_strip=false
if [[ ${1:-} == --help || ${1:-} == -h ]]; then
    usage
    exit 0
fi
if [[ ${1:-} == -s ]]; then
    run_strip=true
    shift
fi
if [[ $# != 1 || ! -f $1 || ! -x $1 ]]; then
    usage >&2
    exit 1
fi

package_name=$(basename "$1").zip
output_dir=$PWD
package_dir=$(mktemp -d "$output_dir/.lambda-package.XXXXXX")
trap 'rm -rf -- "$package_dir"' EXIT
cp -- "$1" "$package_dir/bootstrap"
if [[ $run_strip == true ]]; then
    strip --strip-all "$package_dir/bootstrap"
fi
(
    cd "$package_dir"
    zip -q "$package_name" bootstrap
)
mv -f -- "$package_dir/$package_name" "$output_dir/$package_name"
echo "Created cloud function package $output_dir/$package_name"
