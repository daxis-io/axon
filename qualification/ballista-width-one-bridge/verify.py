"""Join real relay/leaf events to current native scan writers, not to historical TIDs."""
import re

from relay_gate import canonical, sha256


def one(rows):
    assert len(rows) == 1
    return rows[0]


def verify(expected, job, stages, final, relay, worker, native, native_log, bindings):
    assert job["status"] == "Completed" and final == expected["output"]
    jid = job["job_id"]
    assert not any(x["event"] == "refused" for x in relay)
    assigned = [x for x in relay if x["event"] == "assignment_readback"]
    assert sorted(x["assignment"]["partition"] for x in assigned) == [0, 1]
    assert len([x for x in relay if x["event"] == "forwarded"]) == 2
    assert len([x for x in relay if x["event"] == "bridge_response"]) == 2
    assert len([x for x in native if x["event"] == "wasm_reply_verified"]) == 2
    assert len([x for x in worker if x["event"] == "leaf-terminal"]) == 2
    accepted = []
    for readback in assigned:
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
        events = [e for e in native if e["assignment"]["tid"] == tid]
        reply = one([e for e in events if e["event"] == "wasm_reply_verified"])
        tag = reply["assignment"]
        assert tag == {"axon_attempt": 0, "axon_task_id": leaf_id, "executor": "ax-e1",
                       "local_partition": 0, "partition": part, "request_sha256": request_hash, "tid": tid}
        assert one([e for e in events if e["event"] == "leaf_requested"])["assignment"] == tag
        assert reply["detail"] == {"input_ipc_sha256": pin["verified_ipc_sha256"], "rows": pin["projected_rows"]}
        yielded = [e["detail"] for e in events if e["event"] == "native_stream_yield" and e["assignment"] == tag]
        assert len({e["batch"] for e in yielded}) == len(yielded)
        assert sum(e["rows"] for e in yielded) == len(pin["projected_rows"])
        trace = one([line for line in native_log.splitlines() if f"Task [{tid}], execution statistics: Ok(" in line])
        parts = re.findall(r"num_rows: (\d+), num_bytes: (\d+), file_id: (Some\(\d+\)|None)", trace)
        assert parts and all((int(size) > 0 and file == f"Some({task})") for rows,size,file in parts if int(rows))
        assert sum(int(rows) for rows,_,_ in parts) == terminal["output_rows"] == pin["writer_rows"]
        joined = [x for x in worker if x.get("request_sha256") == request_hash]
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
        u = one([x for x in relay if x["event"] == "relay_ready"])["uncertainty_ms"]
        assert readback["send_floor_ms"] == a["scheduled_ms"] - u
        assert expiry <= readback["send_floor_ms"] + 10750
        assert tx["send_finished"]["after_ns"] - tx["held_since_ns"] <= 250_000_000
        assert tx["send_finished"]["wall_ns"] + u * 1_000_000 <= (expiry - 10250) * 1_000_000
        assert tx["clock"]["before_ns"] <= reads[0]["observer"]["before_ns"] <= settled["observer"]["after_ns"] <= rx["clock"]["after_ns"]
        assert rx["clock"]["wall_ns"] <= (readback["send_floor_ms"] + 11000) * 1_000_000
        accepted.append({"executor": "ax-e1", "tid": tid, "partition": part, "terminal": terminal,
                         "writer_trace": trace, "ipc": reply["detail"], "request_sha256": request_hash,
                         "assignment": readback, "forward": tx, "first_leaf_event": reads[0],
                         "leaf_settlement": settled, "relay_received_response": rx})
    return {"job": jid, "native_typed": final, "accepted": accepted, "admission": "bracket_only"}
