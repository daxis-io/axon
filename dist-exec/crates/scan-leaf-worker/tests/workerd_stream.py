"""Black-box HTTP tests against the real scan Worker in local workerd."""
import base64
import copy
from contextlib import closing
import datetime as dt
import decimal
import http.client
import json
from pathlib import Path
import resource
import socket
import struct
import sys
import time

import pyarrow as pa
import pyarrow.parquet as pq

SECRET = "test-private-leaf-canary"
STREAM = "/v1/scan-stream"
MAX_FRAME = 4 << 20
SLOW_ROWS = 32_768
IDENTITY = dict(job="workerd-test", stage=5, stage_attempt=2, task=19,
                task_attempt=0, scan=65539, slice=3)


def generate(root):
    for name, rows, width in [("generated", 8, 16), ("slow", SLOW_ROWS, 1024),
                              ("parallel-stop", 8, 16)]:
        delta_types = ["long", "timestamp", "decimal(18,2)", "string"]
        folder = root / name
        (folder / "_delta_log").mkdir(parents=True)
        payload = [None if i % 7 == 0 else str(i).ljust(width, "x") for i in range(rows)]
        arrow = pa.table({
            "id": pa.array(range(rows), type=pa.int64()),
            "event_ts": pa.array([dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)] * rows,
                                 type=pa.timestamp("us", tz="UTC")),
            "amount": pa.array([None if i % 5 == 0 else decimal.Decimal(i).scaleb(-2)
                                for i in range(rows)], type=pa.decimal128(18, 2)),
            "payload": pa.array(payload, type=pa.string()),
        })
        data = folder / "data.parquet"
        if name == "parallel-stop":
            # Keep the two projected column ranges over 32 KiB apart.
            arrow = arrow.add_column(1, "gap", pa.array([bytes(8192)] * rows))
            delta_types.insert(1, "binary")
        pq.write_table(arrow, data, row_group_size=1024,
                       compression="NONE" if name == "parallel-stop" else "snappy",
                       use_dictionary=False)
        schema = dict(type="struct", fields=[
            dict(name=column, type=kind, nullable=True, metadata={})
            for column, kind in zip(arrow.column_names, delta_types, strict=True)
        ])
        actions = [
            dict(protocol=dict(minReaderVersion=1, minWriterVersion=2)),
            dict(metaData=dict(id=f"scan-stream-{name}", format=dict(provider="parquet", options={}),
                               schemaString=json.dumps(schema), partitionColumns=[], configuration={})),
            dict(add=dict(path=data.name, size=data.stat().st_size, partitionValues={},
                          modificationTime=0, dataChange=True, stats=json.dumps(dict(numRecords=rows)))),
        ]
        (folder / "_delta_log/00000000000000000000.json").write_text(
            "".join(json.dumps(action) + "\n" for action in actions))


class Worker:
    def __init__(self, port, control):
        self.port = port
        self.control = control

    def submit(self, envelope, secret=SECRET, **extra_headers):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        headers = {"Content-Type": "application/json", "Connection": "close"}
        if secret is not None:
            headers["x-leaf-shared-secret"] = secret
        headers.update(extra_headers)
        connection.request("POST", STREAM, json.dumps(envelope), headers)
        return connection, connection.getresponse()

    def json(self, path, body=None, allowed=(200,)):
        with closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)) as connection:
            connection.request("GET" if body is None else "POST", path,
                               None if body is None else json.dumps(body),
                               {"x-leaf-shared-secret": SECRET})
            response = connection.getresponse()
            assert response.status in allowed, response.status
            return json.load(response)

    def metrics(self):
        return self.json("/v1/metrics")

    def stop(self, enabled):
        with closing(http.client.HTTPConnection("127.0.0.1", self.control, timeout=30)) as connection:
            connection.request("PUT" if enabled else "DELETE", "/")
            response = connection.getresponse()
            assert response.status == 204

    def refuses(self, envelope, status, code, secret=SECRET):
        connection, response = self.submit(envelope, secret)
        with closing(connection), response:
            assert response.status == status, (response.status, code)
            assert json.load(response) == {"error": code}


def request(task, **settings):
    return dict(dict(identity=IDENTITY, remaining_ms=30_000, task=task), **settings)


def frame(response):
    header = response.read(5)
    assert len(header) == 5, "missing or incomplete frame header"
    tag, length = struct.unpack("<BI", header)
    assert length <= MAX_FRAME, length
    payload = response.read(length)
    assert len(payload) == length, "incomplete frame payload"
    return tag, payload


def decode(response, on_batch=lambda _batch: None, expected_error=None):
    assert response.status == 200, response.status
    assert response.getheader("Content-Type") == "application/vnd.axon.scan-stream.v1"
    kind, payload = frame(response)
    assert kind == 1
    with pa.ipc.open_stream(payload) as reader:
        schema = reader.schema
        assert list(reader) == []
    batches = rows = 0
    wire_bytes = 5 + len(payload)
    while True:
        kind, payload = frame(response)
        wire_bytes += 5 + len(payload)
        if kind != 2:
            break
        with pa.ipc.open_stream(payload) as reader:
            batch, = list(reader)
        assert schema.equals(batch.schema, check_metadata=True)
        assert batch.num_rows > 0
        batches += 1
        rows += batch.num_rows
        on_batch(batch)
    assert not response.read(), "bytes after the final frame"
    final = json.loads(payload)
    if expected_error is None:
        assert kind == 3, (kind, payload)
        expected = dict(identity=IDENTITY, batches=batches, rows=rows)
    else:
        assert kind == 4, (kind, payload)
        expected = dict(identity=IDENTITY, code=expected_error)
    assert all(final.get(key) == value for key, value in expected.items()), (final, expected)
    counters = final.pop("metrics")
    assert final == expected
    assert counters.keys() == {"table_gets", "bytes_fetched", "scan_ms"}
    assert all(type(value) is int and value >= 0 for value in counters.values())
    return schema, rows, wire_bytes, counters


def verify_rows(worker, cases):
    totals = {}
    for name, case in cases.items():
        if name == "slow":
            continue
        total = 0
        for tasks in case["tasks"]:
            legacy = worker.json("/scan", tasks["v1"])["outcome"]["Ok"]["ArrowIpc"]["base64"]
            with pa.ipc.open_stream(base64.b64decode(legacy)) as reader:
                schema = reader.schema
                expected = list(reader)
            for task in tasks.values():
                connection, response = worker.submit(request(task))
                actual = []
                with closing(connection), response:
                    wire_schema, rows, _, _ = decode(response, actual.append)
                assert wire_schema.equals(schema, check_metadata=True), name
                assert rows == sum(batch.num_rows for batch in expected), name
                if len(schema):
                    left = pa.Table.from_batches(actual, schema=schema)
                    right = pa.Table.from_batches(expected, schema=schema)
                    assert left.equals(right, check_metadata=True), name
            total += rows
        totals[name] = total
        print(f"row_protocol_{name}: {total} rows in {len(case['tasks'])} slices", flush=True)
    assert totals["dv"] == 105 and totals["before_dv"] == 110
    assert totals["generated"] == 8 and totals["empty"] == 0
    assert totals["count"] == totals["partitioned"] == 6


def admission(worker, task, dv_task):
    valid = request(task)
    before = worker.metrics()["table_get"]
    for secret in [None, "wrong-secret"]:
        worker.refuses(valid, 401, "unauthorized", secret)
    worker.refuses(request(task, remaining_ms=0), 408, "deadline_exceeded")
    worker.refuses(request(task, identity=dict(IDENTITY, task_attempt=9)), 400, "invalid_task_identity")
    outside = copy.deepcopy(task)
    outside["files"][0]["path"] = "s3://tables/fixtures/foreign-location-canary/no.parquet"
    worker.refuses(request(outside), 400, "invalid_task")
    outside = copy.deepcopy(task)
    outside["table"]["root_uri"] = "s3://tables/outside-prefix-canary/"
    worker.refuses(request(outside), 400, "invalid_task")
    outside = copy.deepcopy(dv_task)
    dv = outside["files"][0]["deletion_vector"]
    dv.update(storageType="p", pathOrInlineDv="s3://tables/fixtures/dv-location-canary/bad.bin")
    worker.refuses(request(outside), 400, "invalid_task")
    too_many = copy.deepcopy(task)
    too_many["files"][0]["row_groups"] = [
        dict(index=index, first_row_index=index, num_rows=1) for index in range(129)
    ]
    worker.refuses(request(too_many), 422, "limit_exceeded")
    worker.stop(True)
    try:
        worker.refuses(valid, 503, "stopped")
    finally:
        worker.stop(False)
    assert worker.metrics()["table_get"] == before
    print("credential_scope_identity_slice_cap_stop_expiry: refused with zero table GETs", flush=True)

    connection, response = worker.submit(valid)
    with closing(connection), response:
        kind, schema = frame(response)
        assert kind == 1
        response.read()
    limited = copy.deepcopy(task)
    limited["limits"]["max_output_bytes"] = len(schema) + 5
    connection, response = worker.submit(request(limited))
    with closing(connection), response:
        decode(response, expected_error="limit_exceeded")
    print("output_limit_has_failure_frame_and_eof", flush=True)


def slow_stream(worker, task, small):
    def read_slowly(_batch):
        time.sleep(0.02)

    before = worker.metrics()
    connection, response = worker.submit(request(task))
    with closing(connection), response:
        # The large stream cannot fit in the socket window while this reader is idle.
        worker.refuses(request(small), 503, "busy")
        # Let initial socket buffering settle, then sample while the reader is paused.
        time.sleep(0.3)
        paused = worker.metrics()["table_get"]
        time.sleep(0.25)
        assert worker.metrics()["table_get"] == paused, "table GETs continued while paused"
        schema, rows, wire_bytes, scan = decode(response, read_slowly)
    after = worker.metrics()
    full_reads = after["table_get"] - before["table_get"]
    assert rows == SLOW_ROWS and schema.names == ["payload"] and wire_bytes > 64 << 10
    assert before["table_get"] < paused < after["table_get"], (before, paused, after)
    assert scan["table_gets"] == full_reads
    assert scan["bytes_fetched"] == after["table_bytes_read"] - before["table_bytes_read"]
    assert scan["scan_ms"] >= 250, scan
    assert after["wasm_memory_bytes"] < 16 << 20, after
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_bytes = rss if sys.platform == "darwin" else rss * 1024
    print(f"slow_reader: {rows} rows, {wire_bytes} wire bytes, {full_reads} GETs, "
          f"GETs flat at {paused - before['table_get']} while paused, "
          f"WASM high-water {after['wasm_memory_bytes']} bytes, "
          f"Python peak RSS {rss_bytes} bytes", flush=True)

    connection, response = worker.submit(request(task))
    with closing(connection), response:
        assert frame(response)[0] == 1
        assert frame(response)[0] == 2
        worker.refuses(request(small), 503, "busy")
    for _ in range(100):
        attempt, reply = worker.submit(request(small))
        with closing(attempt), reply:
            if reply.status == 200:
                decode(reply)
                break
            assert reply.status == 503 and json.load(reply) == {"error": "busy"}
        time.sleep(0.03)
    else:
        raise AssertionError("disconnect did not release the Worker permit")
    settled = worker.metrics()["table_get"]
    time.sleep(0.1)
    assert worker.metrics()["table_get"] == settled
    assert settled - after["table_get"] < full_reads
    print("disconnect_stops_reads_and_releases_stream_permit", flush=True)

    before = worker.metrics()["table_get"]
    connection, response = worker.submit(request(task))
    with closing(connection), response:
        worker.refuses(request(small), 503, "busy")
        await_condition(lambda: worker.metrics()["table_get"] > before,
                        "scan made no table GET before STOP")
        worker.stop(True)
        try:
            # The idle reader lets the cached check expire before any further
            # ranges needed by this stream can start.
            time.sleep(10.1)
            expired = worker.metrics()["table_get"]
            assert expired < before + full_reads
            decode(response, expected_error="stopped")
            assert worker.metrics()["table_get"] == expired
        finally:
            worker.stop(False)
    print("stop_during_stream_blocks_reads_after_ten_seconds", flush=True)

    connection, response = worker.submit(request(task, remaining_ms=1500))
    with closing(connection), response:
        worker.refuses(request(small), 503, "busy")
        time.sleep(1.6)
        decode(response, expected_error="deadline_exceeded")
    print("deadline_during_backpressure_has_failure_frame_and_eof", flush=True)


def storage_errors(worker, task):
    for phase in ("get", "body"):
        for suffix, code in [
            ("(10001)", "storage_unavailable"), ("(10043)", "storage_unavailable"),
            ("(10058)", "storage_unavailable"), ("(10039)", "storage_error"),
            ("(10054)", "storage_error"), ("(10001) followed by text", "storage_error"),
        ]:
            connection, response = worker.submit(request(task), **{
                "x-test-r2-phase": phase, "x-test-r2-suffix": suffix,
            })
            with closing(connection), response:
                _, _, _, metrics = decode(response, expected_error=code)
                assert metrics["table_gets"] == 1 and metrics["bytes_fetched"] == 0
        print(f"r2_numeric_errors_{phase}: retryable allowlist and redaction", flush=True)


def table_read_cap(worker, task):
    # The payload scan reads two footer ranges and one range per selected group.
    for groups, gets, code in [(1, 3, None), (2, 4, None), (3, 4, "limit_exceeded")]:
        selected = copy.deepcopy(task)
        selected["files"][0]["row_groups"] = selected["files"][0]["row_groups"][:groups]
        before = worker.metrics()
        connection, response = worker.submit(request(selected))
        with closing(connection), response:
            _, rows, _, metrics = decode(response, expected_error=code)
            assert metrics["table_gets"] == gets
            if code is None:
                assert rows == groups * 1024
        after = worker.metrics()
        assert after["table_get"] - before["table_get"] == gets
        # Two admission checks, one before the first range and one on success.
        assert after["output_get"] - before["output_get"] == 3 + (code is None)
        print(f"table_read_cap_{groups}_groups: {gets} GETs, {code or 'success'}", flush=True)

    for phase in ("get", "body"):
        before = worker.metrics()
        connection, response = worker.submit(request(task), **{
            "x-test-r2-phase": phase, "x-test-r2-suffix": "(10043)", "x-test-r2-at": "4",
        })
        with closing(connection), response:
            _, _, _, metrics = decode(response, expected_error="storage_unavailable")
            assert metrics["table_gets"] == 4
        after = worker.metrics()
        assert after["table_get"] - before["table_get"] == 4
        assert after["output_get"] - before["output_get"] == 3
        print(f"table_read_cap_counts_failed_{phase}", flush=True)


def await_condition(predicate, failure, timeout=3):
    expires = time.monotonic() + timeout
    while time.monotonic() < expires:
        if predicate():
            return
        time.sleep(0.025)
    raise AssertionError(failure)


def lease_recovery(worker, tasks, large, suite):
    small = tasks["v2"]

    def scan_recovers(case):
        def can_scan():
            result = worker.json("/scan", tasks["v1"], allowed=(200, 503))
            if "error" in result:
                assert result == {"error": "busy"}, result
                return False
            assert "ArrowIpc" in result["outcome"]["Ok"], result
            return True

        await_condition(can_scan, f"{case}: /scan stayed busy after stream expiry")
        print(f"{case}: /scan recovered", flush=True)

    if suite in {"leases", "lease-upload"}:
        admitted = worker.metrics()["admitted"]
        with socket.create_connection(("127.0.0.1", worker.port), timeout=5) as conn:
            conn.sendall((
                f"POST {STREAM} HTTP/1.1\r\nHost: 127.0.0.1\r\n"
                f"x-leaf-shared-secret: {SECRET}\r\nx-test-hold: upload\r\n"
                "Content-Length: 500\r\n\r\n{"
            ).encode("ascii"))
            await_condition(lambda: worker.metrics()["admitted"] == admitted + 1,
                            "partial upload did not take a slot")
            worker.refuses(request(small), 503, "busy")
        scan_recovers("disconnect_during_upload")

    if suite in {"leases", "lease-first-read"}:
        before = worker.metrics()
        conn, response = worker.submit(request(small), **{"x-test-hold": "before-read"})
        with closing(conn), response:
            assert response.status == 200, response.status
            assert frame(response)[0] == 1
            await_condition(lambda: worker.metrics()["output_get"] >= before["output_get"] + 3,
                            "did not stall on the STOP check before the first read")
            assert worker.metrics()["table_get"] == before["table_get"]
            worker.refuses(request(small), 503, "busy")
        scan_recovers("disconnect_before_first_read")

    if suite == "lease-unread":
        # The normal lease is 120 seconds, so this must use the scan deadline.
        conn, response = worker.submit(request(large, remaining_ms=1500))
        with closing(conn), response:
            assert response.status == 200, response.status
            worker.refuses(request(small), 503, "busy")
            scan_recovers("connected_unread_stream")
            settled = worker.metrics()["table_get"]
            decode(response, expected_error="deadline_exceeded")
            assert worker.metrics()["table_get"] == settled


def hosted_stop(worker, task, large, parallel):
    # The one-group payload projection uses exactly three GETs, as in table_read_cap.
    one_group = copy.deepcopy(large)
    one_group["files"][0]["row_groups"] = one_group["files"][0]["row_groups"][:1]
    for case, scan, code, expected_rows, gets in [
        ("before_first_read", task, "stopped", 0, 0),
        ("before_success", one_group, "stopped", 1024, 3),
        ("service_error", task, "stop_unknown", 0, 0),
        ("slow_reply", task, "stop_unknown", 0, 0),
    ]:
        before = worker.metrics()["table_get"]
        conn, response = worker.submit(request(scan))
        with closing(conn), response:
            _, rows, _, metrics = decode(response, expected_error=code)
            assert (rows, metrics["table_gets"]) == (expected_rows, gets), (case, rows, metrics)
        assert worker.metrics()["table_get"] - before == gets
        print(f"hosted_stop_status_{case}: {code}, {gets} table GETs", flush=True)

    # This fixture fits its footer in one tail read. The next two GETs
    # are the separated projected column ranges in one buffered fetch.
    for delay, rows, gets, error in [("1", 0, 1, "stopped"), ("0", 8, 3, None)]:
        before = worker.metrics()["table_get"]
        conn, response = worker.submit(request(parallel), **{"x-test-delay-footer": delay})
        with closing(conn), response:
            _, found_rows, _, metrics = decode(response, expected_error=error)
            assert (found_rows, metrics["table_gets"]) == (rows, gets), (delay, found_rows, metrics)
        assert worker.metrics()["table_get"] - before == gets
    print("hosted_stop_refresh_blocks_both_parallel_ranges", flush=True)


if __name__ == "__main__":
    root = Path(sys.argv[1])
    if len(sys.argv) == 2:
        generate(root)
    else:
        worker = Worker(*map(int, sys.argv[2:4]))
        suite = sys.argv[4]
        cases = json.loads((root / "cases.json").read_text())
        small = cases["generated"]["tasks"][0]
        large = cases["slow"]["tasks"][0]["v2"]
        if suite == "stream":
            verify_rows(worker, cases)
            admission(worker, small["v2"], cases["dv"]["tasks"][0]["v2"])
            slow_stream(worker, large, small["v2"])
        if suite in {"stream", "storage"}:
            storage_errors(worker, small["v2"])
        if suite == "read-cap":
            table_read_cap(worker, large)
        if suite.startswith("lease"):
            lease_recovery(worker, small, large, suite)
        if suite == "hosted-stop":
            hosted_stop(worker, small["v2"], large, cases["parallel-stop"]["tasks"][0]["v2"])
