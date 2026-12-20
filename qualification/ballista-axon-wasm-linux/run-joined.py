"""Loopback observer for the revised fixture. No task, retry or shuffle control beyond stock APIs."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
import urllib.request
import urllib.error
from settlement import SettlementTimeout, identity, observe
from proof_identity import verify as verify_proof

here = Path(__file__).resolve().parent
work = Path(sys.argv[1]).resolve()
out = Path(sys.argv[2]).resolve()
expected_head, review_label = sys.argv[3:5]
out.mkdir(exist_ok=False)
assets = work / "assets"
binary = work / "axon-ballista-spike"
(out / "leaf-artifact.json").write_bytes((here / "leaf-artifact.json").read_bytes())
deps, candidate, payload = assets/"tools", assets/"candidate", assets
processes = {}
env = {k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR") if k in os.environ}
env["RUST_LOG"] = "info,ballista_scheduler=debug,ballista_executor=debug"
ports = []
with contextlib.ExitStack() as stack:
    for _ in range(5):
        s = stack.enter_context(socket.socket())
        s.bind(("127.0.0.1", 0))
        ports.append(s.getsockname()[1])
scheduler, a_flight, a_grpc, b_flight, b_grpc = ports
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
receipt = {"scheduler_ports": ports, "runs": {}, "gates": {}, "status": "incomplete",
           "build_identity":verify_proof(work/"build-identity.json", binary, expected_head, review_label),
           "adapter_sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest()}

def write(name, value):
    (out / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n")

def call(path, method="GET"):
    req = urllib.request.Request(f"http://127.0.0.1:{scheduler}{path}", method=method)
    with opener.open(req, timeout=2) as response:
        return json.load(response)

def until(check, seconds=15):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            observed = check()
            if observed:
                return observed
        except (urllib.error.URLError, FileNotFoundError, json.JSONDecodeError):
            pass
        time.sleep(.025)
    raise TimeoutError(check)

def launch(label, *args):
    with (out / (label + ".log")).open("xb") as log:
        proc = subprocess.Popen(args, cwd=out, env=env, stdout=log, stderr=subprocess.STDOUT)
    processes[label] = proc
    return proc

def expect_executors(n):
    def check():
        report = call("/api/executors")
        return report if len(report) == n else None
    write("executors-" + str(n), until(check))

def executor(label, flight, grpc, host_port):
    scratch = out / (label + "-scratch")
    scratch.mkdir()
    # No optional adapter hold path. Only the Workerd read wrapper gates cancellation.
    return launch(label, binary, "executor", str(scheduler), label, str(flight), str(grpc),
                  str(host_port), scratch, out / "bindings.json")

def client(label):
    before = {j["job_id"] for j in call("/api/jobs")}
    proc = launch(label, binary, "client", str(scheduler))
    def job_id():
        jobs = [j for j in call("/api/jobs") if j["job_id"] not in before]
        assert len(jobs) <= 1, jobs
        return jobs[0]["job_id"] if jobs else None
    return proc, until(job_id)

def terminal(job_id):
    value = call("/api/job/" + job_id)
    return value if value["status"] in {"Completed", "Failed"} else None

def capture(label, job_id):
    job = until(lambda: terminal(job_id))
    stages = call(f"/api/job/{job_id}/stages")
    write(label + "-job", job)
    write(label + "-stages", stages)
    return job, stages

TID = re.compile(r"TID ([A-Za-z0-9]+)/(\d+)\.(\d+)/(\d+)\.(\d+)$")
FINAL = [[None,1000,1,1],["north",20000,2,2],["west",None,1,0]]
EXPECTED_SCHEMA = [["region","Utf8",True],["revenue_cents","Int64",True],
                   ["row_count","Int64",False],["amount_count","Int64",False]]
PARTS = [
    {"rows":[["north",12000],["west",None]],"ipc":"25e42140c17e176022d314d3f60178f61eb570cf3ce344a93b0b649aa487e31d"},
    {"rows":[[None,1000],["north",8000]],"ipc":"52e900a35b358b8d6570c318101628cf343759a1b4862776fa23459b9877d0b9"},
]

def bind_independent_oracle():
    check = json.loads((assets/"oracle/typed-parity.json").read_text())
    direct = json.loads((assets/"oracle/leaf-rows-receipt.json").read_text())
    for i, part in enumerate(PARTS):
        cells = [[row["region"],row["amount_cents"]] for row in check["part_rows"][i]]
        assert sorted(map(json.dumps,cells)) == sorted(map(json.dumps,part["rows"]))
        assert direct["serial"][i]["ipc_sha256"] == part["ipc"]
    assert [[p["region"],p["revenue_cents"]] for p in check["whole_result_oracle_check"]] == [p[:2] for p in FINAL]

def events(job, phase=None):
    found = []
    for owner in ("ax-e1","ax-e2"):
        f = out/(owner + ".log")
        if not f.exists():
            continue
        for line in f.read_text().splitlines():
            if not line.startswith('{"assignment"') or not line.endswith("}"):
                continue  # Can be polled between log writes.
            event = json.loads(line)
            act = event["assignment"]
            if not act["tid"].startswith(f"TID {job}/") or (phase and event["event"] != phase):
                continue
            assert act["executor"] == owner
            found.append(event)
    return found

def task_id(tid):
    m = TID.fullmatch(tid)
    assert m, tid
    return m.group(1), *map(int,m.groups()[1:])

def assert_width(accepted, width):
    assert sorted(x["input_partition"] for x in accepted) == [0,1], accepted
    owners = {x["executor"] for x in accepted}
    assert len(owners) == width, ("actual scan placement", sorted(owners), width)
    return sorted(owners)

def writer_trace(tid, owner):
    lines = (out/(owner + ".log")).read_text().splitlines()
    return [line for line in lines if f"Task [{tid}], execution statistics: Ok(" in line]

def native_partitions(line):
    return [{"downstream_partition":int(p),"num_batches":int(b),"num_rows":int(r),
             "num_bytes":int(n),"file_id":None if f == "None" else int(f[5:-1])}
            for p,b,r,n,f in re.findall(
              r"ShuffleWritePartition \{ partition_id: (\d+), num_batches: (\d+), "
              r"num_rows: (\d+), num_bytes: (\d+), file_id: (None|Some\(\d+\))", line)]

def summarize(jid, stages):
    replies = events(jid,"wasm_reply_verified")
    assert replies
    assert len({task_id(e["assignment"]["tid"])[1] for e in replies}) == 1
    stage = task_id(replies[0]["assignment"]["tid"])[1]
    stage_dto = next(s for s in stages if str(s["stage_id"]) == str(stage))
    successes = [t for t in stage_dto["tasks"] if t["status"] == "Successful"]
    accepted = []
    for t in successes:
        assert len(t["partition_id"]) == 1
        part = t["partition_id"][0]
        joined = [e for e in replies if task_id(e["assignment"]["tid"])[3] == t["id"]
                  and e["assignment"]["partition"] == part]
        assert len(joined) == 1, (joined,t)
        reply = joined[0]
        action = reply["assignment"]
        owner, tid = action["executor"],action["tid"]
        _,_,stage_attempt,append_slot,task_attempt = task_id(tid)
        assert action["local_partition"] == 0
        assert action["axon_attempt"] == task_attempt
        assert action["axon_task_id"] == f"p{part}-s{stage}-{stage_attempt}-t{append_slot}"
        assert reply["detail"] == {"rows":PARTS[part]["rows"],"input_ipc_sha256":PARTS[part]["ipc"]}
        yields = [e for e in events(jid,"native_stream_yield") if e["assignment"] == action]
        assert yields and len({e["detail"]["batch"] for e in yields}) == len(yields)
        assert sum(e["detail"]["rows"] for e in yields) == len(PARTS[part]["rows"])
        reports = writer_trace(tid, owner)
        assert len(reports) == 1, (tid,reports)
        metadata = native_partitions(reports[0])
        assert metadata and any(m["file_id"] is not None for m in metadata)
        assert all(m["file_id"]==append_slot for m in metadata if m["num_rows"]>0), (tid,metadata)
        assert sum(m["num_rows"] for m in metadata) == t["output_rows"], (metadata,t)
        dispatch = f'Launching multi task on executor "{owner}" for ["{jid}/{stage}/[{append_slot}]"]'
        assert dispatch in (out/"scheduler.log").read_text(), dispatch
        accepted.append({"executor":owner,"tid":tid,"stage":stage,"stage_attempt":stage_attempt,"task":append_slot,
                         "task_attempt":task_attempt,"input_partition":part,
                         "input_ipc_sha256":reply["detail"]["input_ipc_sha256"],
                         "projected_rows":reply["detail"]["rows"],"native_writer_metadata":metadata,
                         "native_writer_trace":reports[0],"scheduler_dispatch":dispatch,
                         "terminal_stage_task":t,"job":jid})
    assert sorted(a["input_partition"] for a in accepted) == [0,1], accepted
    return accepted

def completed(label, proc, jid, width):
    rc = proc.wait(timeout=25)
    job, stages = capture(label,jid)
    output = (out / (label+".log")).read_text()
    results = [json.loads(s) for s in output.splitlines() if s.startswith('{"rows"')]
    assert rc == 0 and job["status"] == "Completed", (jid,rc,job,output)
    assert results == [{"rows":FINAL,"schema":EXPECTED_SCHEMA}], results
    receipt["gates"][label+"_typed_parity"]="pass"
    accepted = summarize(jid,stages["stages"])
    receipt["gates"][label+"_ipc_writer_acceptance"]="pass"
    owners=assert_width(accepted,width)
    receipt["gates"][label+"_actual_scan_placement"]="pass"
    result = {"job":jid,"whole_typed_result":results[0],"accepted":accepted,
              "actual_scan_executors":owners}
    write(label+"-evidence",result)
    return result

import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import select
import threading

proxies = []
threads = []
wire = []
mu = threading.Lock()

def log(phase, **fields):
    with mu:
        wire.append({"phase":phase, "at":time.monotonic(), **fields})

def wire_events(jid):
    with mu:
        return [dict(x) for x in wire if x["job"]==jid]

def worker_events(jid):
    path = out/"worker-gate.jsonl"
    if not path.exists():
        return []
    return [x for line in path.read_text().splitlines() if line.endswith("}")
            if (x:=json.loads(line))["query"]==jid]

def proxy(backend, leaf):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            size = int(self.headers["Content-Length"])
            if self.path != "/scan" or not 0 < size <= 1_048_576:
                self.send_error(400)
                return
            body = self.rfile.read(size)
            assert len(body) == size
            task = json.loads(body)
            assignment = {"job":task["query_id"], "query":task["query_id"], "task":task["task_id"],
                          "attempt":task["attempt"],"backend":backend,"leaf":leaf,
                          "request_sha256":hashlib.sha256(body).hexdigest()}
            upstream = http.client.HTTPConnection("127.0.0.1",backend,timeout=9)
            try:
                upstream.request("POST","/scan",body,{"Content-Type":"application/json",
                    "x-leaf-shared-secret":self.headers["x-leaf-shared-secret"]})
                log("upstream_requested",**assignment)
                ready,_,_ = select.select([self.connection, upstream.sock],[],[],8)
                if self.connection in ready:
                    try:
                        assert self.connection.recv(1,socket.MSG_PEEK)==b""
                        peer = "peer_eof"
                    except ConnectionResetError:
                        peer = "peer_reset"
                    log("downstream_closed",signal=peer,**assignment)
                    log("upstream_readable_at_close", readable=upstream.sock in ready, **assignment)
                    upstream.sock.shutdown(socket.SHUT_RDWR)
                    upstream.close()
                    log("upstream_closed_by_proxy", **assignment)
                    return
                assert upstream.sock in ready
                response = upstream.getresponse()
                raw = response.read(262145)
                assert len(raw) <= 262144
                log("upstream_response",status=response.status,length=len(raw),**assignment)
                self.send_response(response.status)
                self.send_header("Content-Type","application/json")
                self.send_header("Content-Length",str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
            except Exception as exc:
                log("proxy_error",error=repr(exc),**assignment)
                raise
            finally:
                upstream.close()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1",0),Handler)
    proxies.append(server)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    threads.append(thread)
    return server.server_port

def pending(jid):
    items = [x for x in worker_events(jid) if x["event"]=="gate-held"]
    return items if len(items)==2 else None

def let_read_return(jid):
    (out/("release-"+jid)).write_text("1\n")

try:
    bind_independent_oracle()
    assert launch("adapter-self-check",binary,"self-check").wait(timeout=10)==0
    receipt["gates"]["adapter_self_check"]="pass"
    launch("workerd","node",here/"serve-leaves.mjs",deps,candidate,out,payload)
    leaf_ports=until(lambda:json.loads((out/"ports.json").read_text()))
    gateway=json.loads((out/"gateway.json").read_text())
    tcp=[proxy(port,leaf) for port,leaf in zip(leaf_ports,("wasm-rows-a","wasm-rows-b"),strict=True)]
    assert len(set(ports+leaf_ports+tcp+[gateway])) == 10
    receipt.update(leaf_ports=leaf_ports, workerd_gateway_port=gateway, proxy_ports=tcp,
                   runtime=json.loads((out/"runtime.json").read_text()))
    receipt["gates"]["leaf_auth_stop"] = json.loads((out/"leaf-controls.json").read_text())
    launch("scheduler",binary,"scheduler",str(scheduler))
    until(lambda:call("/api/version"))
    executor("ax-e1",a_flight,a_grpc,tcp[0])
    expect_executors(1)
    proc,jid=client("width1")
    receipt["runs"]["width1"]=completed("width1",proc,jid,1)
    executor("ax-e2",b_flight,b_grpc,tcp[1])
    expect_executors(2)
    proc,jid=client("width2")
    receipt["runs"]["width2"]=completed("width2",proc,jid,2)

    (out/"arm-cancel").touch()
    proc,jid=client("cancel-active-read")
    reads=until(lambda:pending(jid),seconds=4)
    pre=call(f"/api/job/{jid}")
    requested=events(jid,"leaf_requested")
    assert pre["status"]=="Running" and len(requested)==2
    assert {(x["assignment"]["axon_task_id"],x["assignment"]["axon_attempt"]) for x in requested}=={
        (x["task"],x["attempt"]) for x in reads}
    assert {x["assignment"]["partition"] for x in requested}=={0,1}
    assert {x["assignment"]["executor"] for x in requested}=={"ax-e1","ax-e2"}
    assert all(x["key"].endswith("/sales.parquet") and x["range"] for x in reads)
    assert not any(x["event"] in {"range-returned","leaf-terminal","harness-gate-expired"} for x in worker_events(jid))
    requests=[x for x in wire_events(jid) if x["phase"]=="upstream_requested"]
    assert len(requests)==2 and {identity(x) for x in requests}=={identity(x) for x in reads}
    actual_ranges=[x for x in worker_events(jid) if x["event"]=="range-ready"]
    assert len(actual_ranges)==2 and {identity(x) for x in actual_ranges}=={identity(x) for x in reads}
    assert not any(x["phase"]=="upstream_response" for x in wire_events(jid))
    write("active-read-before-cancel",{"job":pre,"ranges":actual_ranges,"held":reads,"proxy":wire_events(jid)})
    patch=call(f"/api/job/{jid}","PATCH")
    assert patch.get("cancelled") is True
    until(lambda:len([x for x in wire_events(jid) if x["phase"]=="upstream_closed_by_proxy"])==2,seconds=3)
    assert len([x for x in wire_events(jid) if x["phase"]=="upstream_readable_at_close" and not x["readable"]])==2
    job,stages=capture("cancel-active-read",jid)
    assert job["status"]=="Failed" and "cancelled" in job["job_status"].lower()
    assert proc.wait(timeout=5)!=0
    assert not any(x.startswith('{"rows"') for x in (out/"cancel-active-read.log").read_text().splitlines())
    for item in requested:
        assignment=item["assignment"]
        trace=f'Task [{assignment["tid"]}], execution statistics: Err(Cancelled)'
        until(lambda:trace in (out/(assignment["executor"]+".log")).read_text(),seconds=3)
        assert not writer_trace(assignment["tid"],assignment["executor"])
    assert not any(t and t["status"]=="Successful" for s in stages["stages"] for t in s["tasks"])
    assert not events(jid,"wasm_reply_verified") and not events(jid,"native_stream_yield")
    assert not any(path.is_file() for owner in ("ax-e1","ax-e2") for path in (out/(owner+"-scratch")/jid).rglob("*"))
    assert not any(x["phase"]=="upstream_response" for x in wire_events(jid))
    assert not any(x["event"] in {"range-returned","leaf-terminal","harness-gate-expired"} for x in worker_events(jid))
    receipt["gates"]["active_rowless_cancel"]="pass"
    receipt["runs"]["cancel"]={"job":jid,"patch":patch,"native_terminal":job["job_status"],"rows":0,"writer_outputs":0}
    receipt["gates"]["worker_settled_after_release"]="not_observed"
    receipt["gates"]["fresh_parity"]="not_run_pending_worker_settlement"
    release_ms=time.time_ns()//1_000_000
    let_read_return(jid)
    try:
        ended=observe(lambda:worker_events(jid),reads,release_ms)
    except SettlementTimeout as err:
        receipt["gates"]["worker_settled_after_release"]="failed_missing_settlement"
        receipt["runs"]["cancel"]["worker_partial_outcomes"]=err.observed
        receipt["runs"]["cancel"]["worker_missing_identities"]=err.missing
        raise
    except (KeyError,ValueError):
        receipt["gates"]["worker_settled_after_release"]="failed_invalid_settlement"
        raise
    assert not any(e["event"]=="harness-gate-expired" for e in worker_events(jid))
    receipt["gates"]["worker_settled_after_release"]="pass"
    receipt["runs"]["cancel"]["worker_outcomes"]=ended
    receipt["runs"]["cancel"]["range_gets_observed"]=len([e for e in worker_events(jid) if e["event"]=="table-get" and e["range"] is not None])
    receipt["runs"]["cancel"]["held_range_count"]=len(reads)
    receipt["runs"]["cancel"]["gated_range_returns_observed"]=len([e for e in worker_events(jid) if e["event"]=="range-returned"])
    (out/"arm-cancel").unlink()
    receipt["gates"]["fresh_parity"]="in_progress"
    proc,fresh=client("fresh-width2")
    receipt["runs"]["fresh_width2"]=completed("fresh-width2",proc,fresh,2)
    receipt["gates"]["fresh_parity"]="pass"
    receipt["status"]="passed"
finally:
    for server in proxies:
        server.shutdown()
        server.server_close()
    for thread in threads:
        thread.join(timeout=5)
    forced=[]
    for label,proc in reversed(list(processes.items())):
        if proc.poll() is None:
            proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            forced.append(label)
            proc.kill()
            proc.wait(timeout=5)
    write("proxy-events",wire)
    listeners=ports+receipt.get("leaf_ports",[])+receipt.get("proxy_ports",[])
    if "workerd_gateway_port" in receipt:
        listeners.append(receipt["workerd_gateway_port"])
    left=[]
    for p in listeners:
        with socket.socket() as sock:
            sock.settimeout(.3)
            if sock.connect_ex(("127.0.0.1",p))==0:
                left.append(p)
    receipt["teardown"]={"ports_still_listening":left,"listeners_checked":listeners,"forced":forced,
                         "owned_processes":{key:p.returncode for key,p in processes.items()}}
    receipt["gates"]["drain"]="pass" if not left and not forced else "failed"
    if left or forced:
        receipt["status"]="incomplete"
    write("joined-receipt",receipt)
    assert not left and not forced
