import json
from pathlib import Path
import tempfile
import unittest
from dataclasses import replace

from relay_gate import Assignment, Denied, Gate, NS, Sample, canonical

ROOT = Path(__file__).resolve().parent
TEMPLATES = json.loads((ROOT / "setup" / "bindings.json").read_bytes())
READY = Assignment("SyntheticJob", 1, 0, 17, 0, 0, 100_000)
NEXT = replace(READY, task=24, partition=1, scheduled_ms=100_300)


def sample(elapsed, drift=0):
    return Sample((99_900 + elapsed + drift) * NS, elapsed * NS, elapsed * NS)


def body(a):
    return canonical(dict(TEMPLATES[a.partition], query_id=a.query, task_id=a.task_id(), attempt=a.attempt))


class TestGate(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.p = Path(self.tmp.name)
        self.g = Gate(self.p, TEMPLATES, 140_000, sample(0), 1)

    def permit(self, a=READY, content=None, before=150, after=190, held_at=140, drift=0):
        times = iter([sample(before, drift), sample(after, drift)])
        return self.g.permit(a, content if content is not None else body(a),
                             held_at * NS, times.__next__)

    def test_exact_two_independent_width_one_records(self):
        start = self.permit()
        self.assertEqual(start["send_floor_ms"], 99_999)
        self.assertEqual(start["expires_at_ms"], 110_749)
        nxt = self.permit(NEXT, before=420, after=450, held_at=411)
        self.assertNotEqual(start["assignment_sha256"], nxt["assignment_sha256"])
        ptr = self.p / "assignment.sha256"
        self.assertEqual(ptr.read_text().strip(), nxt["assignment_sha256"])
        active = json.loads((self.p / f"{nxt['assignment_sha256']}.json").read_bytes())
        self.assertEqual(active["tasks"], [{"partition": 1, "task_id": "p1-s1-0-t24", "attempt": 0}])

    def test_missing_assignment_does_not_publish(self):
        with self.assertRaisesRegex(Denied, "missing_scheduler_assignment"):
            self.permit(None, content=body(READY))
        self.assertFalse((self.p / "assignment.sha256").exists())

    def test_body_cannot_replace_scheduler_partition(self):
        with self.assertRaisesRegex(Denied, "request_mismatch"):
            self.permit(content=body(NEXT))
        self.assertFalse((self.p / "assignment.sha256").exists())

    def test_current_partition_is_not_replayed(self):
        self.permit()
        with self.assertRaisesRegex(Denied, "wrong_or_repeated_partition"):
            self.permit()
        self.assertFalse((self.p / "assignment.sha256").exists())
        with self.assertRaisesRegex(Denied, "run_already_refused"):
            self.permit(NEXT)

    def test_unexpected_attempt(self):
        with self.assertRaisesRegex(Denied, "unexpected_attempt"):
            self.permit(replace(READY, attempt=1))

    def test_clock_jump_refuses(self):
        with self.assertRaisesRegex(Denied, "clock_drift"):
            self.permit(drift=2)

    def test_hold_timeout_on_readback_revokes_pointer(self):
        with self.assertRaisesRegex(Denied, "hold_timeout"):
            self.permit(after=391)
        self.assertFalse((self.p / "assignment.sha256").exists())

    def test_forward_cutoff_overrides_hold(self):
        with self.assertRaisesRegex(Denied, "missed_forward_cutoff"):
            self.permit(before=600, after=600, held_at=590)

    def test_run_expiry_shortens_assignment(self):
        self.g = Gate(self.p, TEMPLATES, 110_500, sample(0), 1)
        self.assertEqual(self.permit()["expires_at_ms"], 110_500)


if __name__ == "__main__":
    unittest.main(verbosity=2)
