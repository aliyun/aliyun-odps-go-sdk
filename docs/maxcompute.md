# MaxCompute

The MaxCompute ADBC driver exposes the ADBC 1.1 C ABI. It runs SQL through
the MaxCompute Go SDK and streams Arrow batches through Storage API V2.

## Install a prerelease candidate

Use the archive and SHA-256 file from the same trusted build. The packages
are unsigned local candidates. The proposed registry name is `maxcompute`.

| Platform | Candidate |
| --- | --- |
| Linux x86_64, glibc 2.17 or newer | `linux_amd64` |
| macOS 13 or newer, Apple silicon | `darwin_arm64` |
| Windows | Prerelease exception. The build has no Windows DLL export rules or tested installation path. |
| Linux arm64, Intel macOS and other architectures | No prerelease packages. |

Use dbc 0.3.1 and Python 3.13. In the directory containing the downloaded
files, run the following in a fresh shell. Keep the installation directory
on the ADBC driver search path for the lifetime of the application.

```sh
case "$(uname -sm)" in
    "Linux x86_64") platform=linux_amd64 ;;
    "Darwin arm64") platform=darwin_arm64 ;;
    *) echo "No candidate for this platform" >&2; exit 1 ;;
esac
archive="maxcompute_${platform}_v0.1.0-alpha.1.tar.gz"
shasum -a 256 -c "$archive.sha256" || exit 1
export ADBC_DRIVER_PATH="$(mktemp -d)"
cp "$archive" "$ADBC_DRIVER_PATH/maxcompute.tar.gz"
dbc install --no-verify "$ADBC_DRIVER_PATH/maxcompute.tar.gz"
dbc list
python3.13 -m pip install adbc-driver-manager==1.13.0 pyarrow==26.0.1
```

dbc derives the local driver name from the archive basename. The copy
registers the driver as `maxcompute`. Use `--no-verify` only with a trusted
local candidate. A checksum alone cannot authenticate the publisher.

## Connect and query

Set `ALIBABA_CLOUD_ACCESS_KEY_ID` and `ALIBABA_CLOUD_ACCESS_KEY_SECRET`
before starting Python. For temporary credentials also set
`ALIBABA_CLOUD_SECURITY_TOKEN`. Restart the process after rotating credentials.
Use the project's actual endpoint, including the API path. The
`maxcompute://` scheme selects HTTPS. Omit `schema` for a two-level project.

```python
from adbc_driver_manager import dbapi

with dbapi.connect(
    driver="maxcompute",
    uri="maxcompute://service.cn-hangzhou.maxcompute.aliyun.com/api?project=demo&schema=analytics",
    autocommit=True,
) as conn, conn.cursor() as cursor:
    cursor.execute("SELECT CAST(4294967296 AS BIGINT) AS id")
    with cursor.fetch_record_batch() as batches:
        print(batches.read_all())
```

Only `project` and `schema` are accepted as query parameters. Keep secrets out
of the URI. The driver also accepts explicit HTTP(S) endpoints and separate
`maxcompute.endpoint`, `maxcompute.project` and `maxcompute.schema` options.
Use HTTPS to protect data in transit. Conflicting options fail at initialization.

## Features and limitations

- Read nullable Arrow values, including BIGINT (int64), BOOLEAN (bool),
  STRING (UTF-8) and DECIMAL (decimal128 for precision up to 38).
  Empty query results retain the schema.
- Inspect metadata in the current project, execute unparameterized updates
  and append Arrow batches to existing managed tables. Each nonempty
  partitioned query result has one partition, valid for its snapshot lifetime.
- Use autocommit. Manual transactions, prepared SQL, parameter binding,
  table creation via ingestion and Substrait are unsupported.
- Close readers, cursors and connections even after errors. Errors carry ADBC
  status codes and may include request and instance identifiers.

The package tests run selected Foundry validation cases and driver-specific
contracts against a local TLS fixture. STS signing uses test credentials.
Live access, permissions and service behavior depend on the target project.
