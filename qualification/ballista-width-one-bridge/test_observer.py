import copy
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from relay_gate import Assignment, Denied, Gate, Sample, canonical, NS
from scheduler_observer import observe, submitted

JOB = "038MGTVJA2000"
TRACE = "[2026-12-20T00:25:32Z TRACE ballista_scheduler::state::task_manager] "
DEBUG = "[2026-12-20T00:25:32Z DEBUG ballista_scheduler::state::task_manager] "
ROOT = Path(__file__).resolve().parent


def events(task, attempt=0):
    return [
        TRACE + f"With task details [TaskDescription[session_id: s,job: {JOB}, stage: 1.0, "
                f"task_id: {task}, task attempt {attempt}]",
        "    AxonWasmScan [0, 1]",
        DEBUG + f'Launching multi task on executor "ax-e1" for ["{JOB}/1/[{task}]"]',
    ]


def stage(*tasks):
    return {"stages": [{"stage_id": "1", "stage_status": "Running",
                        "stage_plan": "AggregateExec\n  AxonWasmScan [0, 1]\n", "tasks": tasks}]}


def scan(task, part, status="Running"):
    return {"id": task, "partition_id": [part], "scheduled_time": 1797726332072, "status": status}


class ObserverTest(unittest.TestCase):
    def test_debug_is_insufficient_without_trace(self):
        one = [f"Job submitted: [{JOB}]", events(0)[-1]]
        self.assertEqual(submitted(one), JOB)
        self.assertIsNone(observe(one, JOB, stage(scan(0, 0)), set()))

    def test_independently_observed_partition_and_send_floor(self):
        current = scan(17, 1)
        result = observe(events(17), JOB, stage(current), set())
        self.assertEqual(result, Assignment(JOB, 1, 0, 17, 0, 1, current["scheduled_time"]))
        self.assertEqual(result.task_id(), "p1-s1-0-t17")

    def test_second_assignment_needs_matching_first_success(self):
        view = stage(scan(17, 0, "Successful"), scan(29, 1))
        lines = events(17) + events(29)
        self.assertEqual(observe(lines, JOB, view, {0}).task, 29)
        with self.assertRaisesRegex(Denied, "unattributed_prior_scan"):
            observe(lines, JOB, view, set())

    def test_launch_and_trace_must_agree(self):
        entries = events(17)
        self.assertIsNone(observe(entries[:2], JOB, stage(scan(17, 0)), set()))
        self.assertIsNone(observe(events(19), JOB, stage(scan(17, 0)), set()))
        with self.assertRaisesRegex(Denied, "wrong_executor_or_log_order"):
            observe(entries[::-1], JOB, stage(scan(17, 0)), set())
        with self.assertRaisesRegex(Denied, "wrong_executor_or_log_order"):
            observe([s.replace("ax-e1","ax-e2") for s in entries], JOB, stage(scan(17, 0)), set())
        with self.assertRaisesRegex(Denied, "duplicate_scheduler_evidence"):
            observe(entries + events(17, 1), JOB, stage(scan(17, 0)), set())

    def test_no_guessing_attempt_or_scan_plan(self):
        self.assertEqual(observe(events(17, 2), JOB, stage(scan(17, 0)), set()).attempt, 2)
        view = copy.deepcopy(stage(scan(17, 0)))
        view["stages"][0]["stage_plan"] = "ShuffleReaderExec\n"
        self.assertIsNone(observe(events(17), JOB, view, set()))
        with self.assertRaisesRegex(Denied, "not_serial_or_failed_scan"):
            observe(events(17), JOB, stage(scan(17, 0), scan(18, 1)), set())

    def test_multiple_jobs_fail(self):
        with self.assertRaisesRegex(Denied, "multiple_submitted_jobs"):
            submitted([f"Job submitted: [{JOB}]", "Job submitted: [OtherJob]"])

    def test_two_lanes_follow_launch_evidence_not_partition_order_or_post(self):
        first = events(17)
        second = [line.replace("ax-e1", "ax-e2") for line in events(29)]
        view = stage(scan(17, 1), scan(29, 0))
        lanes = [observe(first + second, JOB, view, set(), executor=f"ax-e{i}") for i in (1, 2)]
        self.assertEqual([(lane.task, lane.partition) for lane in lanes], [(17, 1), (29, 0)])
        self.assertIsNone(observe(first, JOB, view, set(), executor="ax-e1"))
        with self.assertRaisesRegex(Denied, "collapsed_placement"):
            observe(first + events(29), JOB, view, set(), executor="ax-e1")
        with self.assertRaisesRegex(Denied, "scan_completed_before_overlap"):
            observe(first + second, JOB, stage(scan(17, 1, "Successful"), scan(29, 0)),
                    set(), executor="ax-e2")
        with self.assertRaisesRegex(Denied, "reused_lane"):
            observe(first + second, JOB, view, {1}, executor="ax-e1")
        with TemporaryDirectory() as directory:
            templates = [{"group": 0}, {"group": 1}]
            wall = lanes[0].scheduled_ms * NS
            gate = Gate(directory, templates, lanes[0].scheduled_ms + 20000, Sample(wall, 0, 0), 5)
            wrong = canonical(dict(templates[0], query_id=JOB, attempt=0, task_id=lanes[1].task_id()))
            with self.assertRaisesRegex(Denied, "request_mismatch"):
                gate.permit(lanes[0], wrong, NS, lambda: Sample(wall + NS, NS, NS))
            self.assertFalse((Path(directory) / "assignment.sha256").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
