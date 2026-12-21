from copy import deepcopy
import json
from pathlib import Path
import unittest

from relay_gate import canonical, sha256
from verify import verify

HERE = Path(__file__).parent / "setup"
EXPECTED = json.loads((HERE / "Expected.json").read_bytes())
BINDINGS = json.loads((HERE / "bindings.json").read_bytes())


def sample():
    tasks, worker, native, log = [], [], [], []
    relay = [{"event": "relay_ready", "uncertainty_ms": 5}]
    for part, task in enumerate((17, 25)):
        t = 100000 + 100 * part
        tid = f"TID Demo/1.0/{task}.0"
        task_id = f"p{part}-s1-0-t{task}"
        req = sha256(canonical(dict(BINDINGS[part], query_id="Demo", task_id=task_id, attempt=0))).hexdigest()
        obs = EXPECTED["partitions"][part]
        a = dict(query="Demo", partition=part, task=task, stage=1, stage_attempt=0, attempt=0, scheduled_ms=t)
        tasks.append(dict(id=task, scheduled_time=t, status="Successful", partition_id=[part], output_rows=2))
        relay.extend([
            dict(event="assignment_readback", assignment=a, request_sha256=req,
                 expires_at_ms=t+10745, send_floor_ms=t-5),
            dict(event="forwarded", request_sha256=req, held_since_ns=0, clock={"before_ns": 1},
                 send_finished={"after_ns": 3, "wall_ns": (t+10)*10**6}),
            dict(event="bridge_response", request_sha256=req, status=200,
                 clock={"after_ns": 6, "wall_ns": (t+20)*10**6}),
        ])
        tag = dict(axon_attempt=0, axon_task_id=task_id, executor="ax-e1", local_partition=0,
                   partition=part, request_sha256=req, tid=tid)
        native.extend([
            dict(event="leaf_requested", assignment=tag),
            dict(event="wasm_reply_verified", assignment=tag,
                 detail=dict(input_ipc_sha256=obs["verified_ipc_sha256"], rows=obs["projected_rows"])),
            dict(event="native_stream_yield", assignment=tag, detail={"batch": 0, "rows": 2}),
        ])
        identity = dict(query="Demo", task=task_id, attempt=0, leaf="leaf", request_sha256=req,
                        observer={"before_ns": 4, "after_ns": 5})
        for r in obs["reads"]:
            worker.append(dict(identity, event="table-get", key=EXPECTED["root"].split("/", 3)[3]+r["name"],
                               range={key:r[key] for key in ("offset","length")}))
        worker.append(dict(identity, event="leaf-terminal", settlement="normal_return", status=200))
        log.append(f"Task [{tid}], execution statistics: Ok([num_rows: 2, num_bytes: 400, file_id: Some({task})])")
    return [EXPECTED, {"status": "Completed", "job_id": "Demo"},
            {"stages": [{"stage_id": "1", "stage_status": "Successful", "tasks": tasks}]},
            deepcopy(EXPECTED["output"]), relay, worker, native, "\n".join(log), BINDINGS]


class Acceptance(unittest.TestCase):
    def test_positive_and_discriminators(self):
        case = sample()
        self.assertEqual([a["partition"] for a in verify(*case)["accepted"]], [0, 1])
        mutations = [
            lambda x: x[5][0].update(task="other"),
            lambda x: x[2]["stages"][0]["tasks"][0].update(output_rows=1),
            lambda x: x[4][2]["send_finished"].update(after_ns=251000000),
            lambda x: x[6][1]["assignment"].update(executor="ax-e2"),
            lambda x: x[3]["rows"][2].__setitem__(2, 0),
        ]
        for mutate in mutations:
            changed = deepcopy(case)
            mutate(changed)
            with self.assertRaises(AssertionError):
                verify(*changed)
