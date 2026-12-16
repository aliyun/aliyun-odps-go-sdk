"""Exercise the shared driver against a local MaxCompute protocol fixture."""

import http.server
import json
import os
from pathlib import Path
import ssl
import threading
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
import xml.etree.ElementTree as ET

import pyarrow as pa
import pytest


@pytest.fixture(scope="session")
def driver_path():
    if name := os.getenv("MAXCOMPUTE_ADBC_TEST_DRIVER"):
        return name
    return str(Path(os.environ["MAXCOMPUTE_ADBC_LIBRARY"]).resolve(strict=True))


@pytest.fixture(scope="session")
def tls_context():
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(os.environ["SSL_CERT_FILE"], os.environ["MAXCOMPUTE_ADBC_TEST_KEY"])
    return context


@pytest.fixture
def query_events():
    return SimpleNamespace(
        polling=threading.Event(),
        finished=threading.Event(),
        terminated=threading.Event(),
        submissions=[],
        row_count=0,
        partition_reads=[],
        sql_requests=0,
        writes=[],
        write_actions=[],
        write_stream=None,
    )


@pytest.fixture
def maxcompute(tls_context, request, query_events):
    query, batches, *modes = getattr(
        request, "param",
        ("SELECT CAST(4294967296 AS BIGINT) AS id", [[4_294_967_296]]),
    )
    if batches and isinstance(batches[0], pa.RecordBatch):
        schema = batches[0].schema
    else:
        data_type = pa.decimal128(38, 18) if "decimal" in modes else pa.int64()
        schema = pa.schema([pa.field("id", data_type)])
        batches = [
            pa.record_batch([pa.array(values, type=data_type)], schema=schema)
            for values in batches
        ]
    buffer = pa.BufferOutputStream()
    ipc_options = pa.ipc.IpcWriteOptions(compression="lz4") if "lz4" in modes else None
    with pa.ipc.new_stream(buffer, schema, options=ipc_options) as writer:
        for batch in batches:
            writer.write_batch(batch)
    payload = buffer.getvalue().to_pybytes()
    row_count = sum(batch.num_rows for batch in batches)
    if "short_result" in modes:
        row_count += 1
    query_events.row_count = row_count
    wait_for_termination = "running" in modes
    token = os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN")

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        instances = "/api/projects/adbc_fixture/instances"

        def log_message(self, *_args):
            pass

        def do_GET(self):
            request = urlsplit(self.path)
            params = parse_qs(request.query, keep_blank_values=True)
            if request.path == "/api/storage/v3" and "partitioned" in modes:
                if (
                    params.get("Action") != ["InstanceGetReadSession"]
                    or params.get("SessionId") != ["fixture-result"]
                    or self.headers.get("x-odps-max-storage-route-token")
                ):
                    self.reply(b"fixture requires a fresh lookup by snapshot ID", status=400)
                    return
                self.reply(
                    json.dumps({"DownloadID": "fixture-result", "RecordCount": row_count}).encode(),
                    headers={"x-odps-max-storage-route-token": "fixture-worker-route"},
                )
                return
            if request.path == "/api/projects/adbc_fixture/schemas":
                if "legacy_metadata" in modes:
                    self.reply(
                        b'{"Code":"InvalidParameter","Message":"Project adbc_fixture is not 3-tier model project."}',
                        status=400,
                    )
                elif params.get("marker") == ["more-schemas"]:
                    self.reply(b"<Schemas><Schema><Name>analytics</Name></Schema></Schemas>")
                else:
                    self.reply(
                        b"<Schemas><Schema><Name>staging</Name></Schema>"
                        b"<Marker>more-schemas</Marker></Schemas>"
                    )
                return
            if request.path == "/api/projects/adbc_fixture/tables":
                expected_schema = "" if "legacy_metadata" in modes else "analytics"
                if params.get("curr_schema") == ["staging"]:
                    self.reply(b"<Tables/>")
                    return
                if params.get("curr_schema", [""]) != [expected_schema] or "extended" not in params:
                    self.reply(b"fixture requires a schema and extended table listing", status=400)
                    return
                if "prefix_required" in modes and params.get("name") != ["sales"]:
                    self.reply(b"fixture requires the literal name prefix", status=400)
                    return
                if params.get("name") == ["orders"]:
                    self.reply(
                        b"<Tables><Table><Name>orders</Name><Type>MANAGED_TABLE</Type></Table></Tables>"
                    )
                    return
                if params.get("marker") == ["more-tables"]:
                    self.reply(
                        b"<Tables><Table><Name>sales</Name><Type>MANAGED_TABLE</Type></Table></Tables>"
                    )
                else:
                    self.reply(
                        b"<Tables><Table><Name>sales_view</Name><Type>VIRTUAL_VIEW</Type></Table>"
                        b"<Marker>more-tables</Marker></Tables>"
                    )
                return
            if request.path == "/api/projects/adbc_fixture/tables/sales":
                if "blocked_metadata" in modes:
                    query_events.polling.set()
                    query_events.finished.wait(5)
                    self.close_connection = True
                    return
                if params.get("curr_schema") != ["analytics"]:
                    self.reply(b"fixture requires the requested schema", status=400)
                    return
                schema = {
                    "columns": [
                        {"name": "id", "type": "bigint", "isNullable": False},
                        {"name": "amount", "type": "decimal(38,18)", "isNullable": True,
                         "comment": "Recorded amount"},
                    ],
                    "partitionKeys": [
                        {"name": "ds", "type": "string", "isNullable": False},
                    ],
                }
                table = ET.Element("Table")
                ET.SubElement(table, "Name").text = "sales"
                ET.SubElement(table, "Type").text = "MANAGED_TABLE"
                ET.SubElement(table, "Schema").text = json.dumps(schema)
                self.reply(ET.tostring(table))
                return
            if request.path == "/api/projects/adbc_fixture/tables/orders":
                table = ET.Element("Table")
                ET.SubElement(table, "Name").text = "orders"
                ET.SubElement(table, "Type").text = "MANAGED_TABLE"
                schema = {
                    "columns": [{"name": "id", "type": "bigint", "isNullable": False}],
                }
                if "missing_statistics" not in modes:
                    schema["recordNum"] = 0 if "empty_statistics" in modes else 421
                ET.SubElement(table, "Schema").text = json.dumps(schema)
                self.reply(ET.tostring(table))
                return
            if request.path == "/api/projects/adbc_fixture/tunnel":
                if "named_route" in modes:
                    self.reply(b"fixture requires an explicit Tunnel endpoint", status=400)
                else:
                    self.reply(self.headers["Host"].encode())
                return
            if request.path == self.instances + "/fixture-instance":
                running = wait_for_termination and not query_events.finished.is_set()
                if "taskstatus" in params:
                    task_status = b"RUNNING" if running else b"SUCCESS"
                    if "invalid_sql" in modes:
                        task_status = b"FAILED"
                    self.reply(
                        b"<Instance><Tasks><Task><Name>AnonymousSQLTask</Name>"
                        b"<Status>" + task_status + b"</Status></Task></Tasks></Instance>"
                    )
                    if running:
                        query_events.polling.set()
                elif "result" in params and "invalid_sql" in modes:
                    self.reply(
                        b"<Instance><Tasks><Task><Name>AnonymousSQLTask</Name><Status>FAILED</Status>"
                        b"<Result><![CDATA[FAILED: ODPS-0130161:[1,1] Parse exception - fixture-private-sql]]>"
                        b"</Result></Task></Tasks></Instance>"
                    )
                elif "result" in params and "explain_schema" in modes:
                    columns = [
                        {"name": "id", "type": "BIGINT"},
                        {"name": "amount", "type": "DECIMAL(10,2)"},
                        {"name": "label", "type": "STRING"},
                    ]
                    data = {"columns": columns} if "malformed_explain" not in modes else {}
                    result = ET.Element("Instance")
                    task = ET.SubElement(ET.SubElement(result, "Tasks"), "Task")
                    ET.SubElement(task, "Name").text = "AnonymousSQLTask"
                    ET.SubElement(task, "Status").text = "SUCCESS"
                    ET.SubElement(task, "Result").text = json.dumps(data)
                    self.reply(ET.tostring(result))
                else:
                    status = b"Running" if running else b"Terminated"
                    self.reply(b"<Instance><Status>" + status + b"</Status></Instance>")
                return
            self.reply(b"unexpected GET", status=404)

        def do_POST(self):
            request = urlsplit(self.path)
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if not self.headers.get("Authorization", "").startswith("ODPS adbc-fixture-id:"):
                self.reply(b"fixture requires a signed request", status=401)
                return
            if self.headers.get("authorization-sts-token") != token:
                self.reply(b"fixture authentication does not match the process credentials", status=401)
                return
            if request.path == self.instances:
                query_events.sql_requests += 1
                task = ET.fromstring(body)
                submitted = task.findtext(".//Query", "").strip()
                if not submitted.endswith(";"):
                    self.reply(b'{"Code":"InvalidParameter","Message":"Query must end with a semicolon"}', status=400)
                    return
                if submitted[:-1].rstrip() == query:
                    query_events.submissions.append(submitted)
                    if "no_receipt" in modes:
                        self.close_connection = True
                        return
                    if "explain_schema" in modes:
                        hints = json.loads(task.findtext(".//Property[Name='settings']/Value", "{}"))
                        if hints.get("odps.sql.select.output.format") != "json":
                            self.reply(b"explain output must request JSON", status=400)
                            return
                    if "named_route" in modes or "decimal" in modes:
                        settings = json.loads(
                            task.findtext(".//Property[Name='settings']/Value", "{}")
                        )
                        if "named_route" in modes and settings.get("odps.default.schema") != "fixture_schema":
                            self.reply(b"fixture requires the configured SQL schema", status=400)
                            return
                        if "decimal" in modes and (
                            settings.get("odps.sql.type.system.odps2") != "true"
                            or settings.get("odps.sql.decimal.odps2") != "true"
                        ):
                            self.reply(b"fixture requires the DECIMAL 2.0 flags", status=400)
                            return
                    if "denied" in modes:
                        self.reply(
                            b'{"Code":"NoPermission","Message":"fixture-private-sql"}',
                            status=403, headers={"x-odps-request-id": "fixture-request-id"},
                        )
                        return
                    self.reply(status=201, headers={"Location": self.instances + "/fixture-instance"})
                    return
            if request.path == "/api/storage/v3":
                params = parse_qs(request.query)
                if "sql_update" in modes or "explain_schema" in modes:
                    self.reply(b"statement must finish without opening Storage", status=400)
                    return
                if "ingest" in modes:
                    self.handle_ingest(params, body)
                    return
                if "named_route" in modes and params.get("quotaName") != ["fixture_quota"]:
                    self.reply(b"fixture requires the named quota", status=400)
                    return
                action = params.get("Action")
                if action == ["InstanceCreateReadSession"]:
                    self.reply(
                        json.dumps({"DownloadID": "fixture-result", "RecordCount": row_count}).encode(),
                        headers={"x-odps-max-storage-route-token": "fixture-producer-route"}
                        if "partitioned" in modes else None,
                    )
                    return
                if action == ["InstanceRead"]:
                    if "partitioned" in modes:
                        count = int(params["Count"][0])
                        route = self.headers.get("x-odps-max-storage-route-token")
                        query_events.partition_reads.append((count, route))
                    self.reply(payload)
                    return
            self.reply(b"unexpected POST", status=400)

        def handle_ingest(self, params, body):
            action = params.get("Action", [""])[0]
            query_events.write_actions.append(action)
            partitioned = "partition_ingest" in modes
            qualified = "analytics.tables.sales" if partitioned else "default.tables.orders"
            if params.get("Target") != [f"projects.adbc_fixture.schemas.{qualified}"]:
                self.reply(b"unexpected write target", status=400)
                return
            if action == "TableCreateWriteSession":
                partition = "ds=20261123" if partitioned else ""
                if json.loads(body) != {"PartialPartitionSpec": partition, "Flags": {"overwrite": "false"}}:
                    self.reply(b"fixture requires append", status=400)
                    return
                self.reply(b'{"SessionId":"fixture-upload","SessionStatus":"NORMAL"}')
            elif action == "TableCreateWriteStream":
                stream = json.loads(body)
                query_events.write_stream = (stream["StreamId"], stream["StreamVersion"])
                self.reply(b'{"RowOffset":0}')
            elif action == "TableWrite":
                offset = int(params["RowOffset"][0])
                if "write_fails" in modes and offset > 0:
                    self.reply(b'{"Code":"NoPermission","Message":"fixture-private-write"}', status=403)
                    return
                count = int(params["Count"][0])
                rows = pa.ipc.open_stream(body).read_all().column("id").to_pylist()
                query_events.writes.append((offset, rows))
                self.reply(json.dumps({"ExactlyOnceRowOffset": offset + count}).encode())
            elif action == "TableGetWriteSession":
                if "commit_preflight_fails" in modes:
                    self.reply(b'{"Code":"NoPermission","Message":"fixture-private-commit"}', status=403)
                    return
                stream_id, version = query_events.write_stream
                self.reply(json.dumps({"Streams": {stream_id: version}}).encode())
            elif action == "TableCommitWriteSession":
                stream_id, version = query_events.write_stream
                if json.loads(body) != {"StreamIds": [stream_id], "StreamVersions": [version]}:
                    self.reply(b"unexpected commit descriptors", status=400)
                    return
                if "commit_receipt_lost" in modes:
                    self.close_connection = True
                    return
                self.reply()
            elif action in ("TableCloseWriteStream", "TableAbortWriteSession"):
                self.reply()
            else:
                self.reply(b"unexpected upload operation", status=400)

        def do_PUT(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if urlsplit(self.path).path == self.instances + "/fixture-instance":
                if ET.fromstring(body).findtext("Status") == "Terminated":
                    query_events.terminated.set()
                    query_events.finished.set()
                    self.reply()
                    return
            self.reply(b"unexpected PUT", status=400)

        def reply(self, body=b"", *, status=200, headers=None):
            self.send_response(status)
            for name, value in (headers or {}).items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.socket = tls_context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield {
                "maxcompute.endpoint": f"https://127.0.0.1:{server.server_port}/api",
                "maxcompute.project": "adbc_fixture",
            }
        finally:
            server.shutdown()
            thread.join()
