#!/bin/bash

set -euo pipefail

if [[ ${1:-} == --help || ${1:-} == -h ]]; then
    echo "Usage: $0 <package directory>"
    echo "Pad skyriseMinimalFunction.zip to approximately 10, 20, 30, 40, 50, and 100 MiB."
    exit 0
fi
if [[ $# != 1 || ! -f $1/skyriseMinimalFunction.zip ]]; then
    echo "Usage: $0 <directory containing skyriseMinimalFunction.zip>" >&2
    exit 1
fi

package_dir=$(cd "$1" && pwd)
work_dir=$(mktemp -d "$package_dir/.sized-functions.XXXXXX")
trap 'rm -rf -- "$work_dir"' EXIT
base_size=$(wc -c < "$package_dir/skyriseMinimalFunction.zip")

# Keep the historical 4 KiB allowance for ZIP overhead and incompressible random padding.
# A private directory permits concurrent builds without leaving intermediate blobs in pkg/.
for size in 10 20 30 40 50 100; do
    padding=$((size * 1024 * 1024 - 4096 - base_size))
    if (( padding < 0 )); then
        padding=0
    fi
    head -c "$padding" /dev/urandom > "$work_dir/sized_blob"
    package_name="skyriseSizedFunction${size}MB.zip"
    cp "$package_dir/skyriseMinimalFunction.zip" "$work_dir/$package_name"
    (cd "$work_dir" && zip -q "$package_name" sized_blob)
    mv -f "$work_dir/$package_name" "$package_dir/$package_name"
done
