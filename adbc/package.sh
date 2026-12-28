#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0.
set -euo pipefail

adbc_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
version="${1:?Usage: bash adbc/package.sh VERSION [OUTPUT_DIRECTORY]}"
output_dir="${2:-$adbc_dir/dist}"

platform="$(go env GOOS)_$(go env GOARCH)"
case "$platform" in
    linux_amd64) library=libadbc_driver_maxcompute.so ;;
    darwin_arm64)
        library=libadbc_driver_maxcompute.dylib
        export MACOSX_DEPLOYMENT_TARGET=13.0
        export CGO_CFLAGS="${CGO_CFLAGS:--O2 -g} -mmacosx-version-min=13.0"
        export CGO_LDFLAGS="${CGO_LDFLAGS:--O2 -g} -mmacosx-version-min=13.0"
        ;;
    *) echo "Unsupported ADBC package platform: $platform" >&2; exit 1 ;;
esac
command -v go-licenses >/dev/null || {
    echo "Install go-licenses v2.0.1 before packaging" >&2
    exit 1
}

stage="$(mktemp -d)"
trap 'rm -rf -- "$stage"' EXIT
# Use the SDK and driver from the same checkout for both the build and licenses.
(cd "$stage" && GOWORK=off go work init "$adbc_dir/.." "$adbc_dir")
export GOWORK="$stage/go.work"
ADBC_DRIVER_VERSION="$version" bash "$adbc_dir/build.sh" "$stage" >/dev/null

if [[ "$platform" == darwin_arm64 ]]; then
    symbols="$(nm -gUj "$stage/$library" | sed 's/^_//' | LC_ALL=C sort)"
    while read -r dependency; do
        case "$dependency" in
            /usr/lib/*|/System/Library/Frameworks/*) ;;
            *) echo "Unexpected shared library dependency: $dependency" >&2; exit 1 ;;
        esac
    done < <(otool -L "$stage/$library" | awk 'NR > 2 {print $1}')
else
    symbols="$(nm -D --defined-only "$stage/$library" | awk '{print $NF}' | LC_ALL=C sort)"
fi
if [[ "$symbols" != $'AdbcDriverInit\nAdbcDriverMaxcomputeInit' ]]; then
    echo "Unexpected exports in the ADBC shared library" >&2
    exit 1
fi
if [[ "$platform" == linux_amd64 ]]; then
    # Inspect ELF version requirements directly. objdump -T formatting
    # (including the parentheses around version names) varies by toolchain.
    readelf -W -V "$stage/$library" > "$stage/versions"
    glibc="$(awk 'match($0, /GLIBC_[0-9.]+/) { print substr($0, RSTART + 6, RLENGTH - 6) }' \
        "$stage/versions" | sort -Vu | tail -1)"
    printf 'Maximum required GLIBC version: %s\n' "$glibc" >&2
    if [[ -z "$glibc" || "$(printf '%s\n' "$glibc" 2.17 | sort -V | tail -1)" != 2.17 ]]; then
        echo "The ADBC library must use GLIBC symbols at or below 2.17 (found: $glibc)" >&2
        exit 1
    fi
    readelf -W -d "$stage/$library" > "$stage/dynamic"
    while read -r dependency; do
        case "$dependency" in
            libc.so.6|libdl.so.2|libm.so.6|libpthread.so.0|libresolv.so.2|librt.so.1|ld-linux-x86-64.so.2) ;;
            *) echo "Unexpected shared library dependency: $dependency" >&2; exit 1 ;;
        esac
    done < <(awk -F '[][]' '/NEEDED/ {print $2}' "$stage/dynamic")
fi

(
    cd "$adbc_dir"
    cat ../LICENSE
    printf '\n--- Go standard library ---\n'
    goroot="$(go env GOROOT)"
    # Homebrew installs the license alongside libexec.
    if [[ ! -f "$goroot/LICENSE" && "$goroot" == */libexec ]]; then
        goroot="$(dirname "$goroot")"
    fi
    cat "$goroot/LICENSE"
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
archive="maxcompute_${platform}_v$version.tar.gz"
(
    cd "$stage"
    if [[ "$platform" == darwin_arm64 ]]; then
        export COPYFILE_DISABLE=1
        chmod 0644 "$library" MANIFEST LICENSE NOTICE
        TZ=UTC touch -t 197001010000 "$library" MANIFEST LICENSE NOTICE
        tar --format=ustar --uid 0 --gid 0 --uname root --gname root -cf - "$library" MANIFEST LICENSE NOTICE
    else
        tar --mtime=@0 --owner=0 --group=0 --numeric-owner --mode=0644 \
            -cf - "$library" MANIFEST LICENSE NOTICE
    fi | gzip -n > "$output_dir/$archive"
)
(
    cd "$output_dir"
    if [[ "$platform" == darwin_arm64 ]]; then
        shasum -a 256 "$archive" > "$archive.sha256"
    else
        sha256sum "$archive" > "$archive.sha256"
    fi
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
          - platform: $platform
            url: maxcompute/v$version/$archive
EOF
printf '%s\n' "$output_dir/$archive"
