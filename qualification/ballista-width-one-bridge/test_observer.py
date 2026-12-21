import copy
from pathlib import Path
import unittest

from relay_gate import Assignment, Denied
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
