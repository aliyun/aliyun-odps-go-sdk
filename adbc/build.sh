#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0.
set -euo pipefail

adbc_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version="${ADBC_DRIVER_VERSION:-0.1.0-dev}"
if [[ ! $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[a-zA-Z0-9]+([.-][a-zA-Z0-9]+)*)?$ ]]; then
    echo "Invalid ADBC driver version: $version" >&2
    exit 1
fi
output_dir="${1:-$adbc_dir/dist}"
mkdir -p "$output_dir"
output_dir="$(cd "$output_dir" && pwd)"
build_dir="$(mktemp -d)"
trap 'rm -f "$build_dir/"{exports,go.work,go.work.sum,libadbc_driver_maxcompute.so,libadbc_driver_maxcompute.dylib,libadbc_driver_maxcompute.h}; rmdir "$build_dir"' EXIT

case "$(go env GOOS)" in
    linux)
        library=libadbc_driver_maxcompute.so
        cat > "$build_dir/exports" <<'EOF'
{
  global: AdbcDriverInit; AdbcDriverMaxcomputeInit;
  local: *;
};
EOF
        linker_flags="-Wl,--version-script=$build_dir/exports"
        ;;
    darwin)
        library=libadbc_driver_maxcompute.dylib
        printf '%s\n' _AdbcDriverInit _AdbcDriverMaxcomputeInit > "$build_dir/exports"
        linker_flags="-Wl,-exported_symbols_list,$build_dir/exports"
        ;;
    *)
        echo "ADBC shared driver builds are supported on Linux and macOS" >&2
        exit 1
        ;;
esac

# Build against the SDK source in this checkout while the required SDK API is
# being developed. An explicitly supplied Go workspace can also be used.
if [[ "${GOWORK:-}" != /* ]]; then
    (cd "$build_dir" && GOWORK=off go work init "$adbc_dir/.." "$adbc_dir")
    export GOWORK="$build_dir/go.work"
fi

cd "$adbc_dir"
CGO_ENABLED=1 go build -mod=readonly -trimpath -buildvcs=false -tags driverlib -buildmode=c-shared \
    -ldflags "-extldflags=$linker_flags -X github.com/aliyun/aliyun-odps-go-sdk/adbc/driver.driverVersion=$version" \
    -o "$build_dir/$library" ./driver/pkg
install -m 0755 "$build_dir/$library" "$output_dir/$library"
printf '%s\n' "$output_dir/$library"
