#!/usr/bin/env bash
set -euo pipefail

if [[ -z "${MAXCOMPUTE_ADBC_TEST_DRIVER:-}" ]]; then
    : "${MAXCOMPUTE_ADBC_LIBRARY:?set MAXCOMPUTE_ADBC_LIBRARY to the shared driver path}"
fi
test_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
target="$test_dir"
benchmark=false
case "${1:-}" in
    --foundry)
        target="$test_dir/foundry_checks.py"
        shift
        ;;
    --benchmark)
        target="$test_dir/benchmark_queries.py"
        benchmark=true
        shift
        ;;
esac
tls_dir="$(mktemp -d)"
trap 'rm -f "$tls_dir/"{cert.pem,key.pem,go.work,go.work.sum}; rmdir "$tls_dir"' EXIT

if $benchmark && [[ "${GOWORK:-}" != /* ]]; then
    (cd "$tls_dir" && GOWORK=off go work init "$test_dir/../.." "$test_dir/..")
    export GOWORK="$tls_dir/go.work"
fi

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=127.0.0.1' \
    -addext 'subjectAltName=IP:127.0.0.1' \
    -keyout "$tls_dir/key.pem" -out "$tls_dir/cert.pem" 2>/dev/null

# The shared Go runtime reads its environment from the consumer process.
export SSL_CERT_FILE="$tls_dir/cert.pem"
export MAXCOMPUTE_ADBC_TEST_KEY="$tls_dir/key.pem"
export ALIBABA_CLOUD_ACCESS_KEY_ID=adbc-fixture-id
export ALIBABA_CLOUD_ACCESS_KEY_SECRET=adbc-fixture-secret
unset ALIBABA_CLOUD_SECURITY_TOKEN
if [[ "${ADBC_TEST_STS:-}" == 1 ]]; then
    export ALIBABA_CLOUD_SECURITY_TOKEN=adbc-fixture-token
fi
export PYTHONDONTWRITEBYTECODE=1

"${ADBC_PYTHON:-python3.13}" -m pytest -p no:cacheprovider "$target" "$@"
