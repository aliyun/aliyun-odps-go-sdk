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
    if [[ "$(uname -s)" == Darwin ]]; then
        shasum -a 256 -c "$archive_name.sha256"
    else
        sha256sum -c "$archive_name.sha256"
    fi
)
# dbc derives the local driver name from the archive basename.
export ADBC_DRIVER_PATH="$stage/drivers"
mkdir "$ADBC_DRIVER_PATH"
cp "$archive_dir/$archive_name" "$stage/maxcompute.tar.gz"
dbc install --no-verify "$stage/maxcompute.tar.gz"
test -f "$ADBC_DRIVER_PATH/maxcompute.toml"
dbc list
export MAXCOMPUTE_ADBC_TEST_DRIVER=maxcompute
if [[ "${1:-}" == --all ]]; then
    shift
    bash "$test_dir/run.sh" "$@"
    ADBC_TEST_STS=1 bash "$test_dir/run.sh" -k preserves_bigint "$@"
    bash "$test_dir/run.sh" --foundry "$@"
else
    bash "$test_dir/run.sh" "$@"
fi
