#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0.
set -euo pipefail

test_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
archive="${1:?Usage: bash adbc/tests/verify-package.sh ARCHIVE VERSION [PYTEST_ARGS]}"
export ADBC_DRIVER_VERSION="${2:?Set the expected driver version}"
shift 2
archive_dir="$(cd "$(dirname "$archive")" && pwd)"
archive_name="$(basename "$archive")"
stage="$(mktemp -d)"
trap 'rm -rf -- "$stage"' EXIT

(
    cd "$archive_dir"
    sha256sum -c "$archive_name.sha256"
)
export ADBC_DRIVER_PATH="$stage"
dbc install --no-verify "$archive_dir/$archive_name"
dbc list
export MAXCOMPUTE_ADBC_TEST_DRIVER=maxcompute
bash "$test_dir/run.sh" "$@"
