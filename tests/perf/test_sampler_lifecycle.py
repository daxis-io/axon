"""Prospective Linux lifecycle evidence; old samples are never reclassified."""
import copy
import errno
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import process_memory_sampler as sampler


def stat(state="S", start=100, threads=1):
    fields = [state, "1"] + ["0"] * 17 + [str(start), "0", "0"]
    fields[17] = str(threads)
    return "2 (child) " + " ".join(fields)


class LifecycleTests(unittest.TestCase):
    def read(self, before, smaps, after, statm=None, tasks=None):
        values = {"stat": iter([before, after]), "smaps_rollup": iter([smaps]), "statm": iter([statm])}
        task_sets = iter(tasks if tasks is not None else [{"2": before}, {"2": after}])
        current_tasks = {}
        def iterdir(path):
            nonlocal current_tasks
            current_tasks = next(task_sets)
            if isinstance(current_tasks, BaseException): raise current_tasks
            return iter(path/name for name in current_tasks)
        def read_text(path, *args, **kwargs):
            if path.parent.parent.name == "task":
                value = current_tasks[path.parent.name]
                if isinstance(value, BaseException): raise value
                return value
            value = next(values[path.name])
            if isinstance(value, BaseException): raise value
            return value
        with patch("process_memory_sampler.sys.platform", "linux"), patch("process_memory_sampler.os.readlink", return_value="/browser"), patch.object(Path, "read_text", read_text), patch.object(Path, "iterdir", iterdir):
            return sampler.memory(dict(pid=2, ppid=1, comm="child", identity="boot:2:100"), {"browser"})

    def test_live_read_preserves_both_states_and_raw_memory(self):
        result = self.read(stat(), "Rss: 20 kB\nPss: 10 kB\n", stat("R"))
        self.assertEqual(result["rss_bytes"], 20480)
        self.assertEqual(result["pss_bytes"], 10240)
        self.assertEqual(result.get("memory_source"), "smaps_rollup")
        self.assertEqual(result.get("linux_memory", {}).get("stat_before"), stat())
        self.assertEqual(result.get("linux_memory", {}).get("stat_after"), stat("R"))
        self.assertEqual(result.get("linux_memory", {}).get("smaps_rollup"), "Rss: 20 kB\nPss: 10 kB\n")

    def test_only_same_identity_single_thread_terminal_zero_is_admitted(self):
        missing_mm = ProcessLookupError(errno.ESRCH, "No such process")
        result = self.read(stat("Z"), missing_mm, stat("Z"), "0 0 0 0 0 0 0\n")
        self.assertEqual((result["rss_bytes"], result["pss_bytes"]), (0, 0))
        self.assertEqual(result.get("memory_source"), "terminal_zombie")
        self.assertEqual(result.get("linux_memory", {}).get("statm"), "0 0 0 0 0 0 0\n")
        self.assertNotIn("memory_error", result)
        for before, error, after, pages in [
            (stat("S"), missing_mm, stat("Z"), "0 0 0 0 0 0 0"),
            (stat("Z"), missing_mm, stat("Z", start=101), "0 0 0 0 0 0 0"),
            (stat("Z", threads=2), missing_mm, stat("Z", threads=2), "0 0 0 0 0 0 0"),
            (stat("Z"), missing_mm, stat("Z"), "1 1 0 0 0 0 0"),
            (stat("Z"), missing_mm, stat("Z"), "0 0"),
            (stat("Z"), PermissionError(errno.EACCES, "denied"), stat("Z"), "0 0 0 0 0 0 0"),
            (stat("Z"), FileNotFoundError(errno.ENOENT, "gone"), FileNotFoundError(errno.ENOENT, "gone"), "0 0 0 0 0 0 0"),
        ]:
            with self.subTest(before=before, after=str(after), pages=pages):
                bad = self.read(before, error, after, pages)
                self.assertIsNone(bad["rss_bytes"])
                self.assertIsNone(bad["pss_bytes"])
                self.assertIn("memory_error", bad)

    def test_zombie_leader_with_live_sibling_or_task_churn_is_unavailable(self):
        leader = stat("Z")
        sibling = stat("S").replace("2 (child)", "3 (child)", 1)
        for tasks in [
            [{"2": leader, "3": sibling}, {"2": leader, "3": sibling}],
            [{"2": leader}, {"2": leader, "3": sibling}],
            [{"2": leader}, PermissionError(errno.EACCES, "task census denied")],
            [{"2": leader}, {"2": FileNotFoundError(errno.ENOENT, "task exited")}],
        ]:
            with self.subTest(tasks=str(tasks)):
                result = self.read(leader, ProcessLookupError(errno.ESRCH, "no mm"), leader, "0 0 0 0 0 0 0", tasks)
                self.assertIsNone(result["rss_bytes"])
                self.assertIsNone(result["pss_bytes"])
                self.assertIn("memory_error", result)



def write_raw_fixture(directory):
    directory.mkdir(parents=True, exist_ok=True)
    cycles = []
    for index in range(22):
        rss, pss = (30720, 15360) if index == 5 else (20480, 10240)
        record = dict(pid=2, ppid=1, comm="child", identity="boot:2:100", state="S", num_threads=1,
            executable="/browser", role="browser", classification_source="executable_basename",
            rss_bytes=rss, pss_bytes=pss, memory_source="smaps_rollup",
            linux_memory=dict(read_started_ns=index*250_000_000+1000, read_finished_ns=index*250_000_000+9_000_000, stat_before=stat(), stat_after=stat(), smaps_rollup=f"Rss: {rss//1024} kB\nPss: {pss//1024} kB\n"))
        aggregate = dict(process_count=1, unknown_role_count=0,
            tree_rss_bytes=rss, tree_pss_bytes=pss, known_browser_rss_bytes=rss, known_browser_pss_bytes=pss,
            partial_tree_rss_bytes=rss, partial_tree_pss_bytes=pss, partial_known_browser_rss_bytes=rss, partial_known_browser_pss_bytes=pss)
        cycles.append(dict(start_ns=index*250_000_000, end_ns=index*250_000_000+10_000_000,
            scheduled_ns=index*250_000_000, duration_ns=10_000_000, interval_ms=250,
            missed_deadline=False, processes=[record], enumeration_errors=[], all_enumeration_errors=[], aggregates=aggregate))
    markers = [dict(event="terminal_cleanup_complete", execution_id="query", writer_id="writer", emitted_ns=1),
        dict(event="retained_interval_complete", execution_id="query", writer_id="writer", emitted_ns=5_250_000_001, holds_context_until_ack=True)]
    acks = [dict(markers[0], received_ns=5_000_000), dict(markers[1], received_ns=5_260_000_000)]
    metrics = {}
    for name in ("tree_rss_bytes", "tree_pss_bytes", "known_browser_rss_bytes", "known_browser_pss_bytes"):
        pss = name.endswith("pss_bytes")
        metrics[name] = dict(peak_scope="first observed known-browser cycle through retained end" if name.startswith("known_browser") else "command launch through retained end",
            sampled_peak=15360 if pss else 30720, peak_cycle_start_ns=1_250_000_000,
            retained_median=10240 if pss else 20480, final_retained_sample=10240 if pss else 20480, retained_sample_count=21)
    memory = dict(platform="linux", interval_ms=250, timeout_seconds=240, drain_seconds=5,
        browser_executable_allowlist=["browser"], required_browser_executables=[], exclusive_executable_root=None, argv=["browser", "query"],
        child_exit_status=0, timed_out=False, errors=[], survivors_at_drain_deadline=[], cleanup_remaining=[],
        command_launch_ns=0, root_identity=dict(pid=2, ppid=1, comm="child", identity="boot:2:100"), markers=acks,
        retained_intervals=[dict(execution_id="query", start_ns=5_000_000, end_ns=5_260_000_000)],
        estimates=[dict(execution_id="query", peak_scope="command launch through retained end", metrics=metrics)])
    for name, rows in [("samples.jsonl", cycles), ("markers.jsonl", markers), ("acks.jsonl", acks)]:
        (directory/name).write_text("".join(json.dumps(row)+"\n" for row in rows))
    (directory/"result.json").write_text(json.dumps(memory))
    return memory


class RawRecomputationTests(unittest.TestCase):
    def test_recomputes_raw_values_and_rejects_tampered_estimates_cycles_and_markers(self):
        self.assertTrue(callable(getattr(sampler, "verify_raw_memory", None)), "raw recomputation is missing")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)/"memory"; memory = write_raw_fixture(directory)
            sampler.verify_raw_memory(directory, memory)
            bad = copy.deepcopy(memory); bad["estimates"][0]["metrics"]["tree_rss_bytes"]["sampled_peak"] += 1
            with self.assertRaises(ValueError): sampler.verify_raw_memory(directory, bad)
            samples = directory/"samples.jsonl"; original = samples.read_text(); cycles = [json.loads(line) for line in original.splitlines()]
            for change in ("aggregate", "raw-value", "duration", "cadence", "order", "missing-state", "unproved-zero"):
                altered = copy.deepcopy(cycles)
                if change == "aggregate": altered[5]["aggregates"]["tree_rss_bytes"] += 1
                if change == "raw-value": altered[5]["processes"][0]["rss_bytes"] += 1
                if change == "duration": altered[5]["duration_ns"] += 1
                if change == "cadence": altered[5]["scheduled_ns"] = 0
                if change == "order": altered[4], altered[5] = altered[5], altered[4]
                if change == "missing-state": del altered[5]["processes"][0]["linux_memory"]["stat_after"]
                if change == "unproved-zero": altered[5]["processes"][0].update(rss_bytes=0, pss_bytes=0, memory_source="terminal_zombie")
                samples.write_text("".join(json.dumps(row)+"\n" for row in altered))
                with self.subTest(change=change), self.assertRaises(ValueError): sampler.verify_raw_memory(directory, memory)
            samples.write_text(original)
            acknowledgements = directory/"acks.jsonl"; rows = [json.loads(line) for line in acknowledgements.read_text().splitlines()]
            rows[1]["execution_id"] = "substituted"
            acknowledgements.write_text("".join(json.dumps(row)+"\n" for row in rows))
            with self.assertRaises(ValueError): sampler.verify_raw_memory(directory, memory)


if __name__ == "__main__":
    unittest.main()
