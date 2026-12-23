"""Join real relay/leaf events to current native scan writers, not to historical TIDs."""
import re
from collections import Counter
from decimal import Decimal

from relay_gate import Denied, canonical, require, sha256


WRITER = re.compile(
    r" DEBUG ballista_executor::executor_server\] Task \[TID ([A-Za-z0-9]+)/"
    r"(\d+)\.(\d+)/(\d+)\.(\d+)\], execution statistics: Ok\(\[(.+)\]\)$"
)
BUCKET = re.compile(
    r"ShuffleWritePartition \{ partition_id: (\d+), num_batches: (\d+), "
    r"num_rows: (\d+), num_bytes: (\d+), file_id: Some\((\d+)\), is_sort_shuffle: true \}"
)
METRICS = re.compile(r"\s+=== \[([A-Za-z0-9]+)/(\d+)/(\d+)\] Physical plan with metrics ===$")
READER = re.compile(r"\s+ShuffleReaderExec: upstream_stage: (\d+), .+?, metrics=\[([^\]]+)\]")
SERVE = re.compile(r' DEBUG ballista_executor::flight_service\] FetchPartition reading "[^"]*/'
                   r'([A-Za-z0-9]+)/(\d+)/(\d+)/data\.arrow"$')


def peer_edges(logs, job, scan_stage, stages):
    """Join stock reader metrics and producer serve logs for the pinned sort shuffle."""
    require(set(logs) == {"ax-e1", "ax-e2"} and logs["ax-e1"] != logs["ax-e2"], "peer_log_lanes")
    scan = [s for s in stages["stages"] if int(s["stage_id"]) == scan_stage]
    consuming = [s for s in stages["stages"] if re.search(
        rf"(?m)^\s*ShuffleReaderExec: upstream_stage: {scan_stage},", s.get("stage_plan") or "")]
    require(len(scan) == len(consuming) == 1 and all(s["stage_status"] == "Successful"
            for s in scan + consuming), "peer_stages")
    reader_stage = int(consuming[0]["stage_id"])
    require(reader_stage > scan_stage, "peer_stages")

    def tasks(stage):
        rows = stage["tasks"]
        require(len(rows) == 2 and len({t["id"] for t in rows}) == 2
                and all(t["status"] == "Successful" and t["partition_id"] in ([0], [1])
                        for t in rows) and rows[0]["partition_id"] != rows[1]["partition_id"],
                "peer_task_slots")
        return rows

    writers, metrics, serves = {}, {}, Counter()
    for owner, log in logs.items():
        block = None
        for line in log.splitlines():
            if match := WRITER.search(line):
                jid, stage, epoch, task, attempt, payload = match.groups()
                key = (int(stage), int(task))
                if jid == job and key[0] in {scan_stage, reader_stage}:
                    require(epoch == attempt == "0" and key not in writers, "peer_writer_attempt")
                    writers[key] = (owner, payload)
            if match := METRICS.fullmatch(line):
                jid, stage, task = match.groups()
                block = (owner, int(task)) if (jid, int(stage)) == (job, reader_stage) else None
                if block is not None:
                    require(block not in metrics, "peer_metrics_block")
                    metrics[block] = []
            elif line.startswith("["):
                block = None
            elif block is not None and (match := READER.match(line)) and int(match[1]) == scan_stage:
                fields = re.findall(r"\b(\w+)=([^,]+)", match[2])
                values = dict(fields)
                require(len(values) == len(fields), "peer_reader_metrics")
                metrics[block].append(values)
            if (match := SERVE.search(line)) and (match[1], int(match[2])) == (job, scan_stage):
                serves[(owner, int(match[3]))] += 1

    def writer(stage, task):
        require((stage, task) in writers, "peer_writer_missing")
        return writers[(stage, task)]

    sources = {}
    producer_ids = set()
    for t in tasks(scan[0]):
        task = t["id"]
        owner, payload = writer(scan_stage, task)
        parts = list(BUCKET.finditer(payload))
        require(parts and ", ".join(part[0] for part in parts) == payload, "peer_sort_buckets")
        buckets = {}
        for part in parts:
            bucket, batches, rows, size, file_id = map(int, part.groups())
            require(file_id == task and bucket in {0, 1} and bucket not in buckets
                    and batches > 0 and rows > 0 and size > 0, "peer_sort_buckets")
            buckets[bucket] = rows
        require(sum(buckets.values()) == t["output_rows"], "peer_sort_buckets")
        producer_ids.add(owner)
        for bucket in buckets:
            sources.setdefault(bucket, []).append((owner, task))
    require(producer_ids == set(logs) and set(sources) == {0, 1}, "peer_producer_placement")

    edges, expected_serves = [], Counter()
    for t in sorted(tasks(consuming[0]), key=lambda task: task["partition_id"]):
        task, bucket = t["id"], t["partition_id"][0]
        owner, _ = writer(reader_stage, task)
        found = metrics.get((owner, task), [])
        require(len(found) == 1, "peer_reader_metrics")
        observed = {}
        for field in ("local_partitions", "remote_partitions", "fetch_requests", "fetch_retries"):
            value = found[0].get(field, "")
            require(re.fullmatch(r"[0-9]{1,9}", value), "peer_reader_metrics")
            observed[field] = int(value)
        decoded = found[0].get("decoded_bytes", "")
        amount = re.fullmatch(r"([0-9]{1,12}(?:\.[0-9]{1,4})?)(?: [KMGTPE])?", decoded)
        require(amount, "peer_reader_metrics")
        other = [(source, producer) for source, producer in sources[bucket] if source != owner]
        remote = len(other)
        require(observed["fetch_retries"] == 0, "peer_fetch_retry")
        require(observed["remote_partitions"] == remote
                and observed["local_partitions"] == len(sources[bucket]) - remote
                and observed["fetch_requests"] == remote
                and (Decimal(amount[1]) > 0) == bool(remote), "peer_fetch_counts")
        for source, producer in other:
            expected_serves[(source, producer)] += 1
            edges.append({"job": job, "bucket": bucket, "producer": source,
                          "producer_stage": scan_stage, "producer_task": producer,
                          "served_file": f"{job}/{scan_stage}/{producer}/data.arrow",
                          "consumer": owner, "consumer_stage": reader_stage, "consumer_task": task,
                          "reader_metrics": dict(observed, decoded_bytes_display=decoded)})
    require(edges, "peer_edges_missing")
    require(serves == expected_serves, "peer_serve_mismatch")
    return edges


def one(rows):
    assert len(rows) == 1
    return rows[0]


def verify(expected, job, stages, final, relay, worker, native, native_log, bindings, *, executors=None):
    assert job["status"] == "Completed" and final == expected["output"]
    jid = job["job_id"]
    assert not any(x["event"] == "refused" for x in relay)
    assigned = [x for x in relay if x["event"] == "assignment_readback"]
    assert sorted(x["assignment"]["partition"] for x in assigned) == [0, 1]
    assert len([x for x in relay if x["event"] == "forwarded"]) == 2
    assert len([x for x in relay if x["event"] == "bridge_response"]) == 2
    native_events = [x for source in native.values() for x in source] if executors else native
    assert len([x for x in native_events if x["event"] == "wasm_reply_verified"]) == 2
    assert len([x for x in worker if x["event"] == "leaf-terminal"]) == 2
    accepted = []
    for readback in assigned:
        executor = readback["executor"] if executors else "ax-e1"
        a = readback["assignment"]
        part, task, stage = (a[k] for k in ("partition", "task", "stage"))
        assert a["query"] == jid and a["stage_attempt"] == a["attempt"] == 0
        pin = expected["partitions"][part]
        stage_view = one([s for s in stages["stages"] if int(s["stage_id"]) == stage])
        assert stage_view["stage_status"] == "Successful" and len(stage_view["tasks"]) == 2
        terminal = one([t for t in stage_view["tasks"] if t["id"] == task])
        assert terminal["partition_id"] == [part] and terminal["status"] == "Successful"
        assert terminal["scheduled_time"] == a["scheduled_ms"]
        tid = f"TID {jid}/{stage}.0/{task}.0"
        leaf_id = f"p{part}-s{stage}-0-t{task}"
        request_hash = readback["request_sha256"]
        assert request_hash == sha256(canonical(dict(bindings[part], query_id=jid,
                                                       task_id=leaf_id, attempt=0))).hexdigest()
        events = [e for e in (native[executor] if executors else native) if e["assignment"]["tid"] == tid]
        reply = one([e for e in events if e["event"] == "wasm_reply_verified"])
        tag = reply["assignment"]
        assert tag == {"axon_attempt": 0, "axon_task_id": leaf_id, "executor": executor,
                       "local_partition": 0, "partition": part, "request_sha256": request_hash, "tid": tid}
        assert one([e for e in events if e["event"] == "leaf_requested"])["assignment"] == tag
        assert reply["detail"] == {"input_ipc_sha256": pin["verified_ipc_sha256"], "rows": pin["projected_rows"]}
        yielded = [e["detail"] for e in events if e["event"] == "native_stream_yield" and e["assignment"] == tag]
        assert len({e["batch"] for e in yielded}) == len(yielded)
        assert sum(e["rows"] for e in yielded) == len(pin["projected_rows"])
        log = native_log[executor] if executors else native_log
        trace = one([line for line in log.splitlines() if f"Task [{tid}], execution statistics: Ok(" in line])
        parts = re.findall(r"num_rows: (\d+), num_bytes: (\d+), file_id: (Some\(\d+\)|None)", trace)
        assert parts and all((int(size) > 0 and file == f"Some({task})") for rows,size,file in parts if int(rows))
        assert sum(int(rows) for rows,_,_ in parts) == terminal["output_rows"] == pin["writer_rows"]
        joined = [x for x in worker if x.get("request_sha256") == request_hash]
        lane = relay
        if executors:
            assert all(x["executor"] == executor for x in joined)
            assert all(x["executor"] == executor for x in relay if x.get("request_sha256") == request_hash)
            lane = [x for x in relay if x["executor"] == executor]
        assert all((x["query"], x["task"], x["attempt"], x["leaf"]) == (jid, leaf_id, 0, "leaf") for x in joined)
        reads = [x for x in joined if x["event"] == "table-get"]
        root = expected["root"].split("/", 3)[3]
        assert [{"name": x["key"].removeprefix(root), **x["range"]} for x in reads] == pin["reads"]
        settled = one([x for x in joined if x["event"] == "leaf-terminal"])
        assert settled["settlement"] == "normal_return" and settled["status"] == 200
        tx, rx = (one([x for x in relay if x["event"] == k and x.get("request_sha256") == request_hash])
                  for k in ("forwarded", "bridge_response"))
        assert rx["status"] == 200
        expiry = readback["expires_at_ms"]
        u = one([x for x in lane if x["event"] == "relay_ready"])["uncertainty_ms"]
        assert readback["send_floor_ms"] == a["scheduled_ms"] - u
        assert expiry <= readback["send_floor_ms"] + 10750
        assert tx["send_finished"]["after_ns"] - tx["held_since_ns"] <= 250_000_000
        assert tx["send_finished"]["wall_ns"] + u * 1_000_000 <= (expiry - 10250) * 1_000_000
        assert tx["clock"]["before_ns"] <= reads[0]["observer"]["before_ns"] <= settled["observer"]["after_ns"]
        settle_observer_lag_ns = rx["clock"]["after_ns"] - settled["observer"]["after_ns"]
        if not executors:
            assert settle_observer_lag_ns >= 0
        assert rx["clock"]["wall_ns"] <= (readback["send_floor_ms"] + 11000) * 1_000_000
        accepted.append({"executor": executor, "tid": tid, "partition": part, "terminal": terminal,
                         "writer_trace": trace, "ipc": reply["detail"], "request_sha256": request_hash,
                         "assignment": readback, "forward": tx, "first_leaf_event": reads[0],
                         "leaf_settlement": settled, "relay_received_response": rx})
        if executors:
            # The leaf awaits the terminal event callback before reply. Reading its stdout can lag.
            accepted[-1]["relay_sample_minus_worker_sample_ns"] = settle_observer_lag_ns
    result = {"job": jid, "native_typed": final, "accepted": accepted, "admission": "bracket_only"}
    if executors:
        assert {a["executor"] for a in accepted} == set(executors) == {"ax-e1", "ax-e2"}
        result["held_overlap"] = overlap(worker)
        assert {e["request_sha256"] for e in result["held_overlap"]["held"]} == {
            a["request_sha256"] for a in accepted
        }
        scan_stages = {a["assignment"]["assignment"]["stage"] for a in accepted}
        require(len(scan_stages) == 1, "peer_stages")
        try:
            result["peer_edges"] = peer_edges(native_log, jid, scan_stages.pop(), stages)
        except Denied:
            raise
        except (KeyError, TypeError, ValueError):
            raise Denied("peer_receipt_shape") from None
    return result


def overlap(worker):
    """Prove both actual get results were held before either was allowed back to WASM."""
    assert not any(e["event"] == "gate-expired" for e in worker)
    held = [e for e in worker if e["event"] == "gate-held"]
    assert len(held) == 2 and {e["executor"] for e in held} == {"ax-e1", "ax-e2"}
    assert len({e["request_sha256"] for e in held}) == 2
    opened = []
    for e in held:
        begin, end, returned = (
            one([p for p in worker if p["event"] == name and
                 (p["executor"], p.get("request_sha256")) == (e["executor"], e["request_sha256"])])
            for name in ("range-ready", "gate-open", "range-returned")
        )
        assert (begin["observer"]["after_ns"] <= e["observer"]["before_ns"] <=
                e["observer"]["after_ns"] <= end["observer"]["before_ns"] <=
                end["observer"]["after_ns"] <= returned["observer"]["before_ns"])
        opened.append(end)
    assert max(e["observer"]["after_ns"] for e in held) < min(
        e["observer"]["before_ns"] for e in opened)
    return {"held": held, "opened": opened}
