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
    delta_types = ["long", "timestamp", "decimal(18,2)", "string"]
    for name, rows, width in [("generated", 8, 16), ("slow", SLOW_ROWS, 1024)]:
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
        pq.write_table(arrow, data, row_group_size=1024, compression="snappy", use_dictionary=False)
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

    def submit(self, envelope, secret=SECRET):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        headers = {"Content-Type": "application/json", "Connection": "close"}
        if secret is not None:
            headers["x-leaf-shared-secret"] = secret
        connection.request("POST", STREAM, json.dumps(envelope), headers)
        return connection, connection.getresponse()

    def json(self, path, body=None):
        with closing(http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)) as connection:
            connection.request("GET" if body is None else "POST", path,
                               None if body is None else json.dumps(body),
                               {"x-leaf-shared-secret": SECRET})
            response = connection.getresponse()
            assert response.status == 200, response.status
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
    if expected_error is None:
        assert kind == 3, (kind, payload)
        assert json.loads(payload) == dict(identity=IDENTITY, batches=batches, rows=rows)
    else:
        assert kind == 4, (kind, payload)
        assert json.loads(payload) == dict(identity=IDENTITY, code=expected_error)
    return schema, rows, wire_bytes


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
                    wire_schema, rows, _ = decode(response, actual.append)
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
        schema, rows, wire_bytes = decode(response, read_slowly)
    after = worker.metrics()
    full_reads = after["table_get"] - before["table_get"]
    assert rows == SLOW_ROWS and schema.names == ["payload"] and wire_bytes > 64 << 10
    assert after["wasm_memory_bytes"] < 48 << 20, after
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_bytes = rss if sys.platform == "darwin" else rss * 1024
    print(f"slow_reader: {rows} rows, {wire_bytes} wire bytes, {full_reads} GETs, "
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

    connection, response = worker.submit(request(task))
    with closing(connection), response:
        worker.refuses(request(small), 503, "busy")
        worker.stop(True)
        try:
            decode(response, expected_error="stopped")
        finally:
            worker.stop(False)
    print("stop_during_stream_has_failure_frame_and_eof", flush=True)

    connection, response = worker.submit(request(task, remaining_ms=1500))
    with closing(connection), response:
        worker.refuses(request(small), 503, "busy")
        time.sleep(1.6)
        decode(response, expected_error="deadline_exceeded")
    print("deadline_during_backpressure_has_failure_frame_and_eof", flush=True)


if __name__ == "__main__":
    root = Path(sys.argv[1])
    if len(sys.argv) == 2:
        generate(root)
    else:
        worker = Worker(*map(int, sys.argv[2:]))
        cases = json.loads((root / "cases.json").read_text())
        verify_rows(worker, cases)
        admission(worker, cases["generated"]["tasks"][0]["v2"], cases["dv"]["tasks"][0]["v2"])
        slow_stream(worker, cases["slow"]["tasks"][0]["v2"],
                    cases["generated"]["tasks"][0]["v2"])
