"""Join real relay/leaf events to current native scan writers, not to historical TIDs."""
import re

from relay_gate import canonical, sha256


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
        assert tx["clock"]["before_ns"] <= reads[0]["observer"]["before_ns"] <= settled["observer"]["after_ns"] <= rx["clock"]["after_ns"]
        assert rx["clock"]["wall_ns"] <= (readback["send_floor_ms"] + 11000) * 1_000_000
        accepted.append({"executor": executor, "tid": tid, "partition": part, "terminal": terminal,
                         "writer_trace": trace, "ipc": reply["detail"], "request_sha256": request_hash,
                         "assignment": readback, "forward": tx, "first_leaf_event": reads[0],
                         "leaf_settlement": settled, "relay_received_response": rx})
    result = {"job": jid, "native_typed": final, "accepted": accepted, "admission": "bracket_only"}
    if executors:
        assert {a["executor"] for a in accepted} == set(executors) == {"ax-e1", "ax-e2"}
        result["held_overlap"] = overlap(worker)
        assert {e["request_sha256"] for e in result["held_overlap"]["held"]} == {
            a["request_sha256"] for a in accepted
        }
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
