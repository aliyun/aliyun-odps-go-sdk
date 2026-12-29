#!/usr/bin/env bash
# Licensed under the Apache License, Version 2.0.
set -euo pipefail

adbc_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
module_cache="$(go env GOMODCACHE)"
generator=github.com/adbc-drivers/driverbase-go/ffitemplate@v0.0.0-20261114105037-a29c17f09a66
adbc_api=github.com/apache/arrow-adbc/go/adbc@v1.13.0

cd "$adbc_dir"
export GOWORK=off
go mod download "$generator" "$adbc_api"
mkdir -p driver/pkg
install -m 0644 "$module_cache/$adbc_api/drivermgr/arrow-adbc/adbc.h" driver/pkg/adbc.h
go -C "$module_cache/$generator" run -mod=readonly . -prefix MaxCompute -driver "$adbc_dir/driver"

# Drop the importer's reference after the driver has retained the bound stream.
patch -p1 <<'PATCH'
--- a/driver/pkg/driver.go
+++ b/driver/pkg/driver.go
@@ -1713 +1713,3 @@
-	e = st.stmt.BindStream(st.NewContext(), rdr.(array.RecordReader))
+	reader := rdr.(array.RecordReader)
+	defer reader.Release()
+	e = st.stmt.BindStream(st.NewContext(), reader)
PATCH
