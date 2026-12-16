#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0.
set -euo pipefail

adbc_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version="${1:?Usage: bash adbc/package.sh VERSION [OUTPUT_DIRECTORY]}"
output_dir="${2:-$adbc_dir/dist}"

if [[ "$(go env GOOS)/$(go env GOARCH)" != linux/amd64 ]]; then
    echo "ADBC release packages are built on Linux x86_64" >&2
    exit 1
fi
command -v go-licenses >/dev/null || {
    echo "Install go-licenses v2.0.1 before packaging" >&2
    exit 1
}

stage="$(mktemp -d)"
trap 'rm -rf -- "$stage"' EXIT
library=libadbc_driver_maxcompute.so

# Use the SDK and driver from the same checkout for both the build and licenses.
(cd "$stage" && GOWORK=off go work init "$adbc_dir/.." "$adbc_dir")
export GOWORK="$stage/go.work"
ADBC_DRIVER_VERSION="$version" bash "$adbc_dir/build.sh" "$stage" >/dev/null

symbols="$(nm -D --defined-only "$stage/$library" | awk '{print $NF}' | LC_ALL=C sort)"
if [[ "$symbols" != $'AdbcDriverInit\nAdbcDriverMaxcomputeInit' ]]; then
    echo "Unexpected exports in the ADBC shared library" >&2
    exit 1
fi
glibc="$(objdump -T "$stage/$library" | sed -nE 's/.*\(GLIBC_([0-9.]+)\).*/\1/p' | sort -Vu | tail -1)"
if [[ -z "$glibc" || "$(printf '%s\n' "$glibc" 2.17 | sort -V | tail -1)" != 2.17 ]]; then
    echo "The ADBC library must use GLIBC symbols at or below 2.17 (found: $glibc)" >&2
    exit 1
fi
while read -r dependency; do
    case "$dependency" in
        libc.so.6|libdl.so.2|libm.so.6|libpthread.so.0|libresolv.so.2|librt.so.1|ld-linux-x86-64.so.2) ;;
        *) echo "Unexpected shared library dependency: $dependency" >&2; exit 1 ;;
    esac
done < <(objdump -p "$stage/$library" | awk '$1 == "NEEDED" {print $2}')

(
    cd "$adbc_dir"
    cat ../LICENSE
    printf '\n--- Go standard library ---\n'
    cat "$(go env GOROOT)/LICENSE"
    CGO_ENABLED=1 GOFLAGS='-mod=readonly -tags=driverlib' go-licenses report ./driver/pkg \
        --ignore github.com/aliyun/aliyun-odps-go-sdk --template third-party-licenses.tpl
) > "$stage/LICENSE"
arrow_module="$(go -C "$adbc_dir" list -mod=readonly -m -f '{{.Dir}}' github.com/apache/arrow-go/v18)"
{ cat "$adbc_dir/NOTICE"; printf '\n'; cat "$arrow_module/NOTICE.txt"; } > "$stage/NOTICE"
{
    printf 'version = "v%s"\n' "$version"
    cat "$adbc_dir/manifest.toml"
    printf '\n[Files]\ndriver = "%s"\n' "$library"
} > "$stage/MANIFEST"

mkdir -p "$output_dir"
output_dir="$(cd "$output_dir" && pwd)"
archive="maxcompute_linux_amd64_v$version.tar.gz"
(
    cd "$stage"
    tar --mtime=@0 --owner=0 --group=0 --numeric-owner --mode=0644 \
        -cf - "$library" MANIFEST LICENSE NOTICE | gzip -n > "$output_dir/$archive"
)
(
    cd "$output_dir"
    sha256sum "$archive" > "$archive.sha256"
)
cat > "$output_dir/manifest.yaml" <<EOF
drivers:
  - name: MaxCompute ADBC Driver
    description: ADBC driver for Alibaba Cloud MaxCompute
    license: Apache-2.0
    path: maxcompute
    urls:
      - https://github.com/aliyun/aliyun-odps-go-sdk
    pkginfo:
      - version: v$version
        packages:
          - platform: linux_amd64
            url: maxcompute/v$version/$archive
EOF
printf '%s\n' "$output_dir/$archive"
