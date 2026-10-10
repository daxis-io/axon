"""Diagnostic evidence cannot turn vanished memory into a measurement."""
import errno
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import process_memory_sampler as sampler
import qualification_pairs as pairs
from test_sampler_lifecycle import stat
from test_qualification_pairs import complete_memory_receipt, memory_contract


def parent_stat(start=99):
    return stat(start=start).replace("2 (child) S 1", "1 (parent) S 0")


class DisappearanceTraceTests(unittest.TestCase):
    def trace_type(self):
        trace = getattr(sampler, "LinuxDisappearanceTrace", None)
        self.assertTrue(callable(trace), "Linux lifetime diagnostic is missing")
        return trace

    def test_vanished_read_retains_identity_and_ordered_absence_checks(self):
        trace_type = self.trace_type()
        record = sampler.linux_stat(stat(), "boot")
        parent = sampler.linux_stat(parent_stat(), "boot")
        missing = FileNotFoundError(errno.ENOENT, "gone", "/proc/2/stat")
        poll = Mock()
        poll.poll.return_value = [(9, 17)]
        binding = True
        def read(path, *args, **kwargs):
            nonlocal binding
            if str(path) == "/proc/1/stat":
                return parent_stat(start=101)
            if binding:
                binding = False
                return stat()
            raise missing
        with patch("process_memory_sampler.os.pidfd_open", return_value=9, create=True), \
                patch("process_memory_sampler.os.close") as close, \
                patch("process_memory_sampler.select.poll", return_value=poll, create=True), \
                patch.object(Path, "read_text", read), \
                patch.object(Path, "iterdir", side_effect=FileNotFoundError(errno.ENOENT, "gone", "/proc/2/task")), \
                patch("process_memory_sampler.sys.platform", "linux"), \
                patch("process_memory_sampler.os.readlink", return_value="/browser"):
            with trace_type("boot", {record["identity"]}) as trace:
                trace.observe(parent, parent_stat(), 99)
                trace.observe(record, stat(), 100)
                result = sampler.memory(record, {"browser"}, trace)
                evidence = trace.evidence(record)
                self.assertEqual(evidence["enumeration_stat"], stat())
                self.assertEqual(evidence["enumerated_at_ns"], 100)
                self.assertEqual(evidence["binding_stat"], stat())
                self.assertTrue(evidence["identity_bound"])
                self.assertEqual(evidence["parent_enumeration"]["stat"], parent_stat())
                self.assertEqual(evidence["parent_enumeration"]["identity"], "boot:1:99")
                self.assertEqual(evidence["parent_enumeration"]["at_ns"], 99)
                self.assertFalse(evidence["parent_reread"]["identity_matches_enumeration"])
                self.assertEqual(evidence["first_state_error"]["errno"], errno.ENOENT)
                self.assertEqual(evidence["first_state_error"]["path"], "/proc/2/stat")
                self.assertGreaterEqual(evidence["first_state_error"]["at_ns"], evidence["pidfd_opened_at_ns"])
                self.assertEqual(len(evidence["absence_checks"]), 2)
                previous = evidence["first_state_error"]["at_ns"]
                for check in evidence["absence_checks"]:
                    self.assertGreaterEqual(check["started_ns"], previous)
                    self.assertGreaterEqual(check["finished_ns"], check["started_ns"])
                    previous = check["finished_ns"]
                    self.assertEqual(check["pidfd_events"], [(9, 17)])
                    self.assertEqual([r["errno"] for r in check["reads"]], [2, 2])
                    self.assertEqual([r["path"] for r in check["reads"]], ["/proc/2/stat", "/proc/2/task"])
                self.assertIsNone(result["rss_bytes"])
                self.assertIsNone(result["pss_bytes"])
                self.assertNotIn("linux_disappearance_trace", result)
                self.assertIsNone(sampler.totals([result], True)["tree_rss_bytes"])
            close.assert_called_once_with(9)

    def test_reused_or_absent_pid_is_unbound_and_descriptor_closed(self):
        trace_type = self.trace_type()
        for binding in [stat(start=101), FileNotFoundError(errno.ENOENT, "gone", "/proc/2/stat")]:
            record = sampler.linux_stat(stat(), "boot")
            with self.subTest(binding=str(binding)), \
                    patch("process_memory_sampler.os.pidfd_open", return_value=9, create=True), \
                    patch("process_memory_sampler.os.close") as close, \
                    patch.object(Path, "read_text", side_effect=[binding]):
                with trace_type("boot", {record["identity"]}) as trace:
                    trace.observe(record, stat(), 100)
                    evidence = trace.evidence(record)
                    self.assertFalse(evidence["identity_bound"])
                    self.assertIn("binding_error", evidence)
                close.assert_called_once_with(9)

    def test_pidfd_failure_and_unrelated_process_do_not_claim_binding(self):
        trace_type = self.trace_type()
        for known in [{"boot:2:100"}, {"boot:8:99"}]:
            record = sampler.linux_stat(stat(), "boot")
            with self.subTest(known=known), \
                    patch("process_memory_sampler.os.pidfd_open", side_effect=OSError(errno.ENOSYS, "unsupported"), create=True) as opening, \
                    patch("process_memory_sampler.os.close") as close:
                with trace_type("boot", known) as trace:
                    trace.observe(record, stat(), 100)
                    self.assertFalse(trace.evidence(record)["identity_bound"])
                close.assert_not_called()
                self.assertEqual(opening.call_count, int(record["identity"] in known))

    def test_budget_counts_attempts_deduplicates_and_closes_on_exception(self):
        trace_type = self.trace_type()
        def line(pid):
            return stat().replace("2 (child)", f"{pid} (child)")
        with patch("process_memory_sampler.os.pidfd_open", side_effect=lambda pid: pid + 1000, create=True) as opening, \
                patch("process_memory_sampler.os.close") as close, \
                patch.object(Path, "read_text", new=lambda p: line(int(p.parent.name))):
            with self.assertRaisesRegex(RuntimeError, "injected"):
                with trace_type("boot", {"boot:1:99"}) as trace:
                    for pid in range(2, 131):
                        row = sampler.linux_stat(line(pid), "boot")
                        trace.observe(row, line(pid), pid)
                        trace.observe(row, line(pid), pid)
                    self.assertEqual(opening.call_count, 128)
                    self.assertEqual(trace.attempts, 128)
                    self.assertTrue(trace.evidence(row)["descriptor_budget_exceeded"])
                    raise RuntimeError("injected")
            self.assertEqual(close.call_count, 128)
            self.assertEqual(sorted(c.args[0] for c in close.call_args_list), list(range(1002, 1130)))
        with patch("process_memory_sampler.os.pidfd_open", side_effect=OSError(errno.ESRCH, "gone"), create=True) as opening:
            with trace_type("boot", {"boot:1:99"}) as trace:
                for pid in range(2, 131):
                    row = sampler.linux_stat(line(pid), "boot")
                    trace.observe(row, line(pid), pid)
                self.assertEqual(opening.call_count, 128)
                self.assertTrue(trace.evidence(row)["descriptor_budget_exceeded"])

    def test_permission_error_is_not_a_disappearance(self):
        trace_type = self.trace_type()
        row = sampler.linux_stat(stat(), "boot")
        with patch("process_memory_sampler.sys.platform", "linux"), \
                patch("process_memory_sampler.os.readlink", return_value="/browser"), \
                patch.object(Path, "read_text", side_effect=PermissionError(errno.EACCES, "denied", "/proc/2/stat")):
            with trace_type("boot", set()) as trace:
                trace.observe(row, stat(), 100)
                sampled = sampler.memory(row, set(), trace)
                evidence = trace.evidence(row)
                self.assertEqual(evidence["first_state_error"]["errno"], errno.EACCES)
                self.assertNotIn("absence_checks", evidence)
                self.assertIsNone(sampled["rss_bytes"])

    def test_default_snapshot_opens_no_pidfds_and_keeps_schema(self):
        with patch("process_memory_sampler.sys.platform", "linux"), \
                patch.object(Path, "iterdir", return_value=iter([Path("/proc/2")])), \
                patch.object(Path, "read_text", return_value=stat()), \
                patch("process_memory_sampler.os.pidfd_open", create=True) as opening:
            rows, errors = sampler.snapshot("boot")
        self.assertEqual(rows, [sampler.linux_stat(stat(), "boot")])
        self.assertEqual(errors, [])
        opening.assert_not_called()

    def test_diagnostic_mode_rejects_non_linux_before_launch(self):
        self.trace_type()
        with patch("process_memory_sampler.sys.platform", "darwin"), \
                patch("process_memory_sampler.subprocess.Popen") as launch:
            with self.assertRaisesRegex(ValueError, "Linux"):
                sampler.run(SimpleNamespace(linux_disappearance_diagnostic=True))
            launch.assert_not_called()

    def test_diagnostic_mode_requires_pidfd_api_before_launch(self):
        with patch("process_memory_sampler.sys.platform", "linux"), \
                patch.dict(os.__dict__), patch("process_memory_sampler.subprocess.Popen") as launch:
            os.__dict__.pop("pidfd_open", None)
            with self.assertRaisesRegex(ValueError, "pidfd_open"):
                sampler.run(SimpleNamespace(linux_disappearance_diagnostic=True))
            launch.assert_not_called()

    def test_later_read_failure_is_not_a_first_state_disappearance(self):
        row = sampler.linux_stat(stat(), "boot")
        reads = 0
        def read(path):
            nonlocal reads
            if str(path) == "/proc/2/stat":
                reads += 1
                if reads < 3:
                    return stat()
            raise FileNotFoundError(errno.ENOENT, "gone", str(path))
        with patch("process_memory_sampler.sys.platform", "linux"), \
                patch("process_memory_sampler.os.pidfd_open", return_value=9, create=True), \
                patch("process_memory_sampler.os.close"), \
                patch("process_memory_sampler.os.readlink", return_value="/browser"), \
                patch.object(Path, "read_text", read):
            with self.trace_type()("boot", {row["identity"]}) as trace:
                trace.observe(row, stat(), 100)
                sampled = sampler.memory(row, set(), trace)
                self.assertIsNone(sampled["rss_bytes"])
                self.assertNotIn("first_state_error", trace.evidence(row))

    def test_diagnostic_stream_cannot_be_qualified_if_tags_are_removed(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "memory").mkdir()
            (root / "memory/diagnostics.jsonl").touch()
            with self.assertRaisesRegex(ValueError, "diagnostic"):
                pairs.verify_memory(root, {})
            with self.assertRaisesRegex(ValueError, "diagnostic"):
                sampler.verify_raw_memory(root / "memory", complete_memory_receipt())

    def test_diagnostic_values_and_plans_cannot_be_qualified(self):
        for tag in [{"diagnostic_only": True}, {"measurement_mode": "linux-disappearance-diagnostic"}]:
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                pairs.validate_memory(dict(complete_memory_receipt(), **tag), "query", memory_contract())
        plan = dict(schema_version=1, pair_count=100, order_seed=2026091401,
                    cell="checkpoint-tail-latest-7", environment="linux-firefox",
                    cache_state="fresh-browser-process-profile", measurement_scope="public-dom-query-overhead",
                    diagnostic_only=True)
        with self.assertRaises(ValueError):
            pairs.validate_plan(plan)
        plan.pop("diagnostic_only")
        plan["commands"] = {"total-on": {"argv": ["python", "sampler.py", "--linux-disappearance-diagnostic"]}}
        with self.assertRaises(ValueError):
            pairs.validate_plan(plan)

    @unittest.skipUnless(sys.platform == "linux" and hasattr(os, "pidfd_open"), "requires real Linux pidfds")
    def test_controlled_child_exits_and_is_reaped_before_first_memory_read(self):
        trace_type = self.trace_type()
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        reader, writer = os.pipe()
        pid = os.fork()
        if pid == 0:
            os.close(writer)
            os.read(reader, 1)
            os._exit(0)
        os.close(reader)
        reaped = False
        try:
            parent_line = Path(f"/proc/{os.getpid()}/stat").read_text()
            parent = sampler.linux_stat(parent_line, boot)
            line = Path(f"/proc/{pid}/stat").read_text()
            row = sampler.linux_stat(line, boot)
            with trace_type(boot, {row["identity"]}) as trace:
                trace.observe(parent, parent_line, sampler.time.monotonic_ns())
                trace.observe(row, line, sampler.time.monotonic_ns())
                self.assertTrue(trace.evidence(row)["identity_bound"])
                os.write(writer, b"x")
                os.waitpid(pid, 0)
                reaped = True
                result = sampler.memory(row, set(), trace)
                evidence = trace.evidence(row)
                self.assertIsNone(result["rss_bytes"])
                self.assertIsNone(result["pss_bytes"])
                self.assertTrue(all(c["pidfd_events"] for c in evidence["absence_checks"]))
                self.assertTrue(all(r["errno"] == errno.ENOENT for c in evidence["absence_checks"] for r in c["reads"]))
        finally:
            os.close(writer)
            if not reaped:
                os.kill(pid, 9)
                os.waitpid(pid, 0)
