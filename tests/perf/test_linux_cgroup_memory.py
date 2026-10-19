import copy
import importlib
import importlib.util
import json
import hashlib
from pathlib import Path
import tempfile
import os
import sys
import time
import subprocess
import shutil
import signal
import unittest
from types import SimpleNamespace
from unittest.mock import patch, Mock

import qualification_pairs
import process_memory_sampler
from test_qualification_pairs import complete_memory_receipt, memory_contract


METHOD = "linux-cgroup-v2-charge-v1"


class LauncherFailureTests(unittest.TestCase):
    def test_failure_record_retries_interrupted_write_and_preserves_original_error(self):
        compiler = shutil.which("cc")
        self.assertIsNotNone(compiler, "native launcher regression requires the existing C compiler")
        source = Path(__file__).with_name("linux_cgroup_launcher.c").read_text()
        start = source.index("static void failed(")
        helper = source[start:source.index("\n\nint main(", start)]
        scaffold = '''
#include <errno.h>
#include <stdint.h>
#include <stdlib.h>
#include <unistd.h>
struct ready { int stage, error; uint64_t at_ns; };
static int calls;
static struct ready captured;
static uint64_t now_ns(void) { return 123; }
ssize_t write(int fd, const void *buffer, size_t size) __attribute__((warn_unused_result));
ssize_t write(int fd, const void *buffer, size_t size) {
    (void)fd;
    calls++;
    if (calls == 1) { errno = EINTR; return -1; }
    captured = *(const struct ready *)buffer;
    return (ssize_t)size;
}
void _exit(int code) {
    _Exit(code == 125 && calls == 2 && captured.stage == 16 && captured.error == EIO && captured.at_ns == 123 ? 0 : 42);
}
'''
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); file = root/"failure.c"; binary = root/"failure"
            file.write_text(scaffold + helper + "\nint main(void) { struct ready r = {0}; errno = EIO; failed(1, &r, 16); }\n")
            build = subprocess.run([compiler, "-std=c11", "-O2", "-Wall", "-Wextra", "-Werror", str(file), "-o", str(binary)],
                                   capture_output=True, text=True, timeout=20)
            self.assertEqual(build.returncode, 0, build.stderr)
            self.assertEqual(subprocess.run([str(binary)], timeout=5).returncode, 0)


class RemovalCensusTests(unittest.TestCase):
    def test_subsystem_counts_do_not_imply_descendants(self):
        result, cycles, markers = complete_cgroup_receipt()
        result["cgroup_removed"]["census"]["cgroup.stat"] += "nr_subsys_memory 1\nnr_subsys_perf_event 1\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_cgroup_receipt(root, result, cycles, markers)
            verified = importlib.import_module("linux_cgroup_memory").verify_raw_memory(root, result)
            self.assertEqual(verified["status"], "verified-proposal")
            for field in ("nr_descendants", "nr_dying_descendants"):
                result["cgroup_removed"]["census"]["cgroup.stat"] = result["cgroup_removed"]["census"]["cgroup.stat"].replace(field + " 0\n", field + " 1\n")
                with self.subTest(field=field), self.assertRaises(ValueError):
                    importlib.import_module("linux_cgroup_memory").verify_raw_memory(root, result)
                result["cgroup_removed"]["census"]["cgroup.stat"] = result["cgroup_removed"]["census"]["cgroup.stat"].replace(field + " 1\n", field + " 0\n")


def raw(start, current=200, peak=400, populated=1):
    return dict(started_ns=start, finished_ns=start + 10,
                peak_read_started_ns=start + 2, peak_read_finished_ns=start + 5,
                controller_sha256="0"*64,
                parent=dict(identity=dict(device=7, inode=8, uid=0, path="/sys/fs/cgroup/axon-qualification"), files={
                    "cgroup.type":"domain\n", "cgroup.procs":"", "cgroup.events":f"populated {populated}\nfrozen 0\n",
                    "cgroup.stat":"nr_descendants 1\nnr_dying_descendants 0\n",
                    "memory.current":f"{current}\n", "memory.peak":f"{peak}\n",
                    "memory.stat":"anon 150\nfile 50\nkernel 0\n", "memory.events":"low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n",
                    "memory.max":"max\n", "memory.high":"max\n", "memory.low":"0\n", "memory.min":"0\n",
                    "memory.swap.max":"max\n", "memory.swap.current":"0\n", "memory.swap.peak":"0\n",
                    "memory.swap.events":"high 0\nmax 0\nfail 0\n", "memory.zswap.current":"0\n", "memory.zswap.max":"max\n",
                    "cgroup.subtree_control":"memory\n"}),
                identity=dict(device=7, inode=9, path="/sys/fs/cgroup/axon-qualification/axon-test"),
                files={"memory.current": f"{current}\n", "memory.peak": f"{peak}\n",
                       "memory.stat": "anon 150\nfile 50\nkernel 0\n",
                       "memory.events": "low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n",
                       "memory.swap.current": "0\n", "memory.swap.peak": "0\n",
                       "memory.swap.max": "0\n",
                       "memory.swap.events": "high 0\nmax 0\nfail 0\n",
                       "memory.zswap.current": "0\n", "memory.zswap.max": "0\n",
                       "cgroup.type": "domain\n", "cgroup.events": f"populated {populated}\nfrozen 0\n",
                       "cgroup.stat": "nr_descendants 0\nnr_dying_descendants 0\n",
                       "cgroup.procs": "100\n" if populated else "",
                       "cgroup.max.depth": "0\n", "cgroup.max.descendants": "0\n",
                       "memory.max": "max\n", "memory.high": "max\n",
                       "memory.low": "0\n", "memory.min": "0\n"})


def fixture():
    cycles = [dict(start_ns=100 + 100*i, end_ns=150 + 100*i,
                   scheduled_ns=100 + 100*i, missed_deadline=False,
                   cgroup=raw(120 + 100*i, current=200 + i, peak=400)) for i in range(12)]
    # A new allocation after the final periodic read must be captured before ACK.
    terminal = raw(1300, current=250, peak=900)
    marker = dict(execution_id="query", event="retained_interval_complete", received_ns=1290,
                  cgroup_terminal=terminal, acknowledged_ns=1320)
    return cycles, dict(execution_id="query", start_ns=90, end_ns=1305), marker


def complete_cgroup_receipt():
    module = importlib.import_module("linux_cgroup_memory")
    initial = raw(100_000_000, 0, 0, 0)
    controller = dict(boot_id="12345678-1234-1234-1234-123456789abc", kernel_release="test-kernel",
                      kernel_version="test-version", machine="x86_64", parent_identity=initial["parent"]["identity"],
                      mountinfo="1 0 0:1 / /sys/fs/cgroup rw - cgroup2 cgroup rw\n")
    chash = hashlib.sha256(json.dumps(controller, sort_keys=True).encode()).hexdigest()
    initial["controller_sha256"] = chash
    cycles = []
    for i in range(23):
        start = 1_000_000_000 + i*250_000_000
        charge = raw(start+20_000_000, 0 if i == 22 else 200+i,
                     1200 if i == 22 else 400, 0 if i == 22 else 1)
        charge["controller_sha256"] = chash
        cycles.append(dict(start_ns=start, end_ns=start+70_000_000, scheduled_ns=start,
                           duration_ns=70_000_000, missed_deadline=False, interval_ms=250,
                           cgroup=charge, processes=[], enumeration_errors=[], all_enumeration_errors=[],
                           aggregates=process_memory_sampler.totals([], True)))
    terminal = raw(6_300_000_000, 250, 900); terminal["controller_sha256"] = chash
    acks = [dict(event="terminal_cleanup_complete", execution_id="query", writer_id="writer",
                 emitted_ns=1_030_000_000, received_ns=1_040_000_000, acknowledged_ns=1_050_000_000),
            dict(event="retained_interval_complete", execution_id="query", writer_id="writer",
                 emitted_ns=6_280_000_000, received_ns=6_290_000_000, acknowledged_ns=6_320_000_000,
                 holds_context_until_ack=True, cgroup_terminal=terminal)]
    intervals = process_memory_sampler.retained_intervals(acks)
    cg_interval = dict(intervals[0], end_ns=terminal["peak_read_finished_ns"])
    birth = dict(child_pid=100, uid=65534, gid=65534, no_new_privs=1, cap_eff=0, cap_prm=0,
                 cap_inh=0, cap_amb=0, cgroup_read_only=True, clone_into_cgroup=True,
                 born_cgroup="0::/axon-qualification/axon-test\n", clone_requested_ns=900_000_000,
                 ready_ns=910_000_000, exec_handshake_ns=920_000_000)
    parent_initial = copy.deepcopy(initial["parent"])
    parent_initial["files"]["cgroup.stat"] = "nr_descendants 0\nnr_dying_descendants 0\n"
    parent_after = copy.deepcopy(cycles[-1]["cgroup"]["parent"])
    parent_after["files"]["cgroup.stat"] = "nr_descendants 0\nnr_dying_descendants 1\n"
    binding = dict(launcher="/pinned/launcher", launcher_sha256="a"*64, command=["/pinned/node", "query.js"],
                   environment={"HOME":"/run/workload/home", "TMPDIR":"/run/workload/tmp"},
                   controller_uid=0, identity=initial["identity"])
    result = dict(memory_method=METHOD, methodology_accepted=False, platform="linux", interval_ms=250,
                  timeout_seconds=20, drain_seconds=2, browser_executable_allowlist=[], required_browser_executables=[], exclusive_executable_root=None,
                  cgroup_initial=initial, cgroup_final=cycles[-1]["cgroup"], cgroup_last_read=cycles[-1]["cgroup"],
                  cgroup_birth=birth, markers=acks, retained_intervals=intervals, cgroup_intervals=[cg_interval],
                  cgroup_controller=controller, cgroup_parent_initial=parent_initial,
                  launch_binding=binding, argv=binding["command"], command_launch_ns=0,
                  root_identity=dict(pid=100, identity=controller["boot_id"]+":100:1"), native_controller_pid=99,
                  cgroup_removed=dict(status="removed", identity=initial["identity"], at_ns=7_000_000_000,
                    census={k:cycles[-1]["cgroup"]["files"][k] for k in ("cgroup.events", "cgroup.procs", "cgroup.stat")},
                    path_absent=True, parent_after=parent_after, visible_children=[],
                    protected_workload=True, uid_after=dict(uid=65534, processes=[])),
                  cgroup_uid_before=dict(uid=65534, processes=[]),
                  child_exit_status=0, timed_out=False, errors=[], survivors_at_drain_deadline=[], cleanup_remaining=[],
                  cgroup_estimate=module.estimate(cycles, cg_interval, acks[-1], 250_000_000, birth["clone_requested_ns"]))
    raw_markers = [{k:v for k,v in ack.items() if k not in ("received_ns", "acknowledged_ns", "cgroup_terminal")} for ack in acks]
    return result, cycles, raw_markers


def write_cgroup_receipt(root, result, cycles, markers):
    for name, obj in (("native-launch.json", result["cgroup_birth"]), ("launch-binding.json", result["launch_binding"])):
        (root/name).write_text(json.dumps(obj)+"\n")
    for name, rows in (("samples.jsonl", cycles), ("markers.jsonl", markers), ("acks.jsonl", result["markers"])):
        (root/name).write_text("".join(json.dumps(row)+"\n" for row in rows))


class ProposalFenceTests(unittest.TestCase):
    def test_cgroup_proposal_cannot_enter_legacy_memory_admission(self):
        receipt = complete_memory_receipt()
        receipt.update(memory_method=METHOD, methodology_accepted=False)
        with self.assertRaisesRegex(ValueError, "cgroup|proposal"):
            qualification_pairs.validate_memory(receipt, "query", memory_contract())

    def test_cgroup_proposal_cannot_enter_campaign(self):
        plan = dict(schema_version=1, pair_count=100, order_seed=2026091401,
                    cell="checkpoint-tail-latest-7", cache_state="fresh-browser-process-profile",
                    measurement_scope="public-dom-query-overhead", environment="linux-firefox",
                    memory_contract=dict(memory_method=METHOD, methodology_accepted=False))
        with self.assertRaisesRegex(ValueError, "cgroup|proposal"):
            qualification_pairs.validate_plan(plan)
        plan["commands"] = {"total-on": {"argv": ["sampler", "--linux-cgroup-parent=/delegated"]}}
        with self.assertRaisesRegex(ValueError, "cgroup|proposal"):
            qualification_pairs.validate_plan(plan)
        plan.pop("memory_contract")
        plan["commands"] = {"total-on": {"argv": ["sampler", "--linux-cgroup-parent", "/delegated"]}}
        with self.assertRaisesRegex(ValueError, "cgroup|proposal"):
            qualification_pairs.validate_plan(plan)
        plan["commands"]["total-on"]["argv"] = ["sampler", "--linux-cgroup-parent=/delegated"]
        with self.assertRaisesRegex(ValueError, "cgroup|proposal"):
            qualification_pairs.validate_plan(plan)

    def test_cgroup_mode_rejects_unsupported_platform_before_launch(self):
        args = SimpleNamespace(linux_cgroup_parent=Path("/sys/fs/cgroup/axon-qualification"),
                               linux_cgroup_launcher=Path("/pinned/launcher"),
                               interval_ms=250, timeout_seconds=240, drain_seconds=5, command=[])
        with patch.object(process_memory_sampler.sys, "platform", "darwin"), patch("subprocess.Popen") as launch:
            with self.assertRaisesRegex(ValueError, "cgroup.*Linux"):
                process_memory_sampler.run(args)
        launch.assert_not_called()

    def test_native_sampler_command_places_options_before_remainder(self):
        case = NativeSamplerTests()
        case.root, case.parent = Path("/retained/case"), Path("/sys/fs/cgroup/fresh")
        with patch.dict(os.environ, AXON_CGROUP_TEST_LAUNCHER="/pinned/launcher"):
            argv = case.command("import time; time.sleep(1)")
        with tempfile.TemporaryDirectory() as tmp:
            argv[argv.index("/retained/case/memory")] = str(Path(tmp)/"memory")
            proc = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=5)
        self.assertNotIn("the following arguments are required", proc.stderr)
        self.assertNotEqual(proc.returncode, 0)


class ChargeEvidenceTests(unittest.TestCase):
    def module(self):
        self.assertIsNotNone(importlib.util.find_spec("linux_cgroup_memory"), "cgroup evidence module missing")
        return importlib.import_module("linux_cgroup_memory")

    def test_current_charge_and_kernel_peak_have_distinct_semantics(self):
        values = self.module().values(raw(100))
        self.assertEqual(values, (200, 400, 1))

    def test_missing_malformed_and_pressure_swap_evidence_fail(self):
        module = self.module()
        variants = [("memory.current", "-1"), ("memory.peak", "NaN"),
                    ("memory.stat", "anon 1\nanon 2\n"), ("memory.events", "oom 1\n"),
                    ("memory.swap.current", "1"), ("memory.swap.peak", "1"),
                    ("memory.swap.events", "fail 1\n"), ("memory.zswap.current", "1"),
                    ("cgroup.type", "threaded"), ("cgroup.stat", "nr_descendants 1\nnr_dying_descendants 0\n"),
                    ("cgroup.events", "populated 1\nfrozen 1\n"), ("memory.high", "1000"),
                    ("cgroup.max.depth", "max")]
        for name, value in variants:
            bad = raw(100); bad["files"][name] = value
            with self.subTest(name=name), self.assertRaises(ValueError): module.values(bad)
        for name in raw(100)["files"]:
            bad = raw(100); del bad["files"][name]
            with self.subTest(missing=name), self.assertRaises(ValueError): module.values(bad)

    def test_terminal_peak_captures_allocation_after_periodic_read(self):
        cycles, interval, marker = fixture()
        metric = self.module().estimate(cycles, interval, marker, period_ns=100, launch_ns=80)
        self.assertEqual(metric["metric"], "linux_cgroup_v2_charge_bytes")
        self.assertEqual(metric["kernel_peak"], 900)
        self.assertEqual(metric["retained_median"], 205.5)
        self.assertEqual(metric["retained_sample_count"], 12)
        self.assertNotIn("sampled_peak", metric)

    def test_read_before_marker_or_after_ack_cannot_supply_terminal_peak(self):
        module = self.module()
        for start in (1280, 1330):
            cycles, interval, marker = fixture(); marker["cgroup_terminal"] = raw(start, peak=900)
            with self.subTest(start=start), self.assertRaises(ValueError):
                module.estimate(cycles, interval, marker, period_ns=100, launch_ns=80)

    def test_retained_context_requires_live_populated_cgroup(self):
        module = self.module()
        for changed in ("terminal-empty", "terminal-exited", "cycle-exited"):
            cycles, interval, marker = fixture()
            if changed == "terminal-empty": marker["cgroup_terminal"]["files"]["cgroup.procs"] = ""
            if changed == "terminal-exited": marker["cgroup_terminal"] = raw(1300, current=250, peak=900, populated=0)
            if changed == "cycle-exited": cycles[4]["cgroup"] = raw(520, populated=0)
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                module.estimate(cycles, interval, marker, period_ns=100, launch_ns=80)

    def test_output_paths_cannot_escape_fresh_workload(self):
        module = self.module()
        self.assertTrue(callable(getattr(module, "validate_output", None)), "canonical output confinement missing")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve(); work = root/"workload"; work.mkdir()
            outside = root/"outside"; outside.mkdir()
            (work/"link").symlink_to(outside, target_is_directory=True)
            module.validate_output(work/"results", work)
            for path in (work/"../outside/results", work/"link/results", Path("relative/results")):
                with self.subTest(path=str(path)), self.assertRaises(ValueError): module.validate_output(path, work)

    def test_replacement_cadence_missing_samples_and_peak_regression_fail(self):
        module = self.module()
        for change in ("identity", "cadence", "count", "peak"):
            cycles, interval, marker = fixture()
            if change == "identity": cycles[3]["cgroup"]["identity"]["inode"] = 10
            if change == "cadence": cycles[3]["end_ns"] += 100
            if change == "count": cycles = cycles[:9]
            if change == "peak": cycles[3]["cgroup"]["files"]["memory.peak"] = "300"
            with self.subTest(change=change), self.assertRaises(ValueError):
                module.estimate(cycles, interval, marker, period_ns=100, launch_ns=80)

    def test_ancestor_limit_or_swap_contamination_fails(self):
        module = self.module()
        for name, value in [("memory.high", "1"), ("memory.max", "1000"),
                            ("memory.swap.current", "1"), ("memory.swap.peak", "1")]:
            changed = raw(100); changed["parent"]["files"][name] = value
            with self.subTest(name=name), self.assertRaises(ValueError): module.values(changed)

    def test_charge_never_supplies_unavailable_rss_pss(self):
        cycles, interval, marker = fixture()
        for cycle in cycles:
            cycle["aggregates"] = dict(tree_rss_bytes=None, tree_pss_bytes=None)
        original = copy.deepcopy(cycles)
        self.module().estimate(cycles, interval, marker, period_ns=100, launch_ns=80)
        self.assertEqual(cycles, original)

    def test_launch_proof_requires_birth_containment_and_empty_capabilities(self):
        module = self.module()
        self.assertTrue(callable(getattr(module, "validate_birth", None)), "launch proof verifier missing")
        identity = raw(1)["identity"]
        birth = dict(child_pid=100, uid=65534, gid=65534, no_new_privs=1,
                     cap_eff=0, cap_prm=0, cap_inh=0, cap_amb=0, cgroup_read_only=True,
                     born_cgroup="0::/axon-qualification/axon-test\n", clone_into_cgroup=True)
        module.validate_birth(birth, identity)
        for key, value in [("uid", 0), ("cap_prm", 1), ("cap_amb", 1), ("cgroup_read_only", False),
                           ("born_cgroup", "0::/\n"), ("clone_into_cgroup", False), ("child_pid", True)]:
            bad = dict(birth, **{key: value})
            with self.subTest(key=key), self.assertRaises(ValueError): module.validate_birth(bad, identity)

    def test_end_marker_reads_peak_before_writing_ack(self):
        module = self.module()
        self.assertTrue(callable(getattr(module, "acknowledge", None)), "pre-ACK read missing")
        marker = dict(event="retained_interval_complete", execution_id="query", received_ns=100)
        with tempfile.TemporaryDirectory() as tmp:
            ack = Path(tmp)/"acks"
            ack.touch()
            class Group:
                def read(self):
                    self.test.assertEqual(ack.read_text(), "")
                    return raw(110, peak=900)
            group = Group(); group.test = self
            with patch.object(module.time, "monotonic_ns", return_value=130):
                module.acknowledge(marker, group, ack)
            written = json.loads(ack.read_text())
            self.assertEqual(written["cgroup_terminal"]["files"]["memory.peak"], "900\n")
            self.assertEqual(written["acknowledged_ns"], 130)

    def test_proposal_verifier_loads_only_checked_module_bytes(self):
        self.assertTrue(callable(getattr(qualification_pairs, "verify_cgroup_proposal_memory", None)),
                        "checked proposal verifier missing")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); source = root/"linux_cgroup_memory.py"
            source.write_text("def verify_raw_memory(*args): return {'status':'trusted'}\n")
            expected = qualification_pairs.digest(source)
            (root/"process_memory_sampler.py").write_text("# sampler\n")
            (root/"linux_cgroup_launcher.c").write_text("/* launcher */\n")
            (root/"qualification_pairs.py").write_text("# verifier\n")
            run = root/"run/memory"; run.mkdir(parents=True)
            binding = dict(launcher_sha256="binary", launcher="/launcher", command=["/node"], environment={"HOME":"/owned"})
            controller = dict(kernel_release="pinned")
            (run/"result.json").write_text(json.dumps(dict(memory_method=METHOD, launch_binding=binding, cgroup_controller=controller)))
            plan = dict(memory_contract=dict(memory_method=METHOD, methodology_accepted=False, command=binding["command"],
                        environment=binding["environment"], controller=controller), analysis_sha256=dict(cgroup=expected,
                        sampler=qualification_pairs.digest(root/"process_memory_sampler.py"),
                        launcher_source=qualification_pairs.digest(root/"linux_cgroup_launcher.c"), launcher="binary"))
            plan["analysis_sha256"]["verifier"] = qualification_pairs.digest(root/"qualification_pairs.py")
            plan["memory_contract"].update(launcher=binding["launcher"], run={k:None for k in qualification_pairs.CGROUP_RUN_FIELDS})
            original = Path.read_bytes
            def replaced(path):
                data = original(path)
                if path == source: source.write_text("raise RuntimeError('untrusted module executed')\n")
                return data
            with patch.object(qualification_pairs, "__file__", str(root/"qualification_pairs.py")), patch.object(Path, "read_bytes", replaced):
                self.assertEqual(qualification_pairs.verify_cgroup_proposal_memory(root/"run", plan), {"status":"trusted"})
            with patch.object(qualification_pairs, "__file__", str(root/"qualification_pairs.py")):
                with self.assertRaisesRegex(ValueError, "identity"):
                    qualification_pairs.verify_cgroup_proposal_memory(root/"run", plan)

    def test_proposal_verifier_requires_frozen_launch_and_controller(self):
        module = self.module()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp); (path/"memory").mkdir()
            result, cycles, markers = complete_cgroup_receipt()
            write_cgroup_receipt(path/"memory", result, cycles, markers)
            (path/"memory/result.json").write_text(json.dumps(result))
            sources = Path(qualification_pairs.__file__).parent
            plan = dict(memory_contract=dict(memory_method=METHOD, methodology_accepted=False,
                        command=result["argv"], environment=result["launch_binding"]["environment"],
                        controller=result["cgroup_controller"]),
                        analysis_sha256={role:qualification_pairs.digest(sources/name) for role,name in
                          (("verifier","qualification_pairs.py"),("cgroup","linux_cgroup_memory.py"),("sampler","process_memory_sampler.py"),("launcher_source","linux_cgroup_launcher.c"))})
            plan["analysis_sha256"]["launcher"] = result["launch_binding"]["launcher_sha256"]
            plan["memory_contract"].update(launcher=result["launch_binding"]["launcher"],
                run={k:result[k] for k in qualification_pairs.CGROUP_RUN_FIELDS})
            self.assertEqual(qualification_pairs.verify_cgroup_proposal_memory(path, plan)["status"], "verified-proposal")
            with patch.object(process_memory_sampler, "totals", side_effect=AssertionError("mutable sampler used")):
                self.assertEqual(qualification_pairs.verify_cgroup_proposal_memory(path, plan)["status"], "verified-proposal")
            for field in ("command", "environment", "controller", "methodology_accepted"):
                bad = copy.deepcopy(plan)
                bad["memory_contract"][field] = True if field == "methodology_accepted" else "changed"
                with self.subTest(field=field), self.assertRaises(ValueError): qualification_pairs.verify_cgroup_proposal_memory(path, bad)
            for field in ("interval_ms", "timeout_seconds", "drain_seconds"):
                bad = copy.deepcopy(plan); bad["memory_contract"]["run"][field] += 1
                with self.subTest(field=field), self.assertRaises(ValueError): qualification_pairs.verify_cgroup_proposal_memory(path, bad)
            for field in ("launcher", "parent"):
                bad = copy.deepcopy(plan)
                if field == "launcher": bad["memory_contract"]["launcher"] += "-other"
                else: bad["memory_contract"]["controller"]["parent_identity"]["path"] += "-other"
                with self.subTest(field=field), self.assertRaises(ValueError): qualification_pairs.verify_cgroup_proposal_memory(path, bad)

    def test_failed_cleanup_still_reaps_controller_and_restores_signal_handlers(self):
        module = self.module()
        self.assertTrue(callable(getattr(module.CgroupMemory, "abort", None)), "best-effort cleanup missing")
        group = object.__new__(module.CgroupMemory)
        group.removal = None; group.fd = 5
        group.read_file = Mock(return_value="populated 0\nfrozen 0\n")
        group.kill = Mock(side_effect=OSError("kill failed"))
        group.remove = Mock(side_effect=OSError("remove failed"))
        group.controller_child = Mock()
        group.controller_child.poll.return_value = None
        group.controller_child.wait.return_value = 0
        group.close = Mock()
        before = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
        errors = group.abort()
        self.assertEqual(len(errors), 2)
        group.controller_child.kill.assert_called_once()
        group.controller_child.wait.assert_called_once()
        group.close.assert_called_once()
        self.assertEqual(before, {s: signal.getsignal(s) for s in before})

    def test_result_write_is_atomic_and_synced_before_signal_handlers_restore(self):
        module = self.module()
        self.assertTrue(callable(getattr(module, "write_result", None)), "durable result writing missing")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)/"result.json"
            with patch.object(module.os, "fsync", wraps=os.fsync) as synced:
                module.write_result(path, {"errors": ["cancelled"]})
            self.assertEqual(json.loads(path.read_text()), {"errors": ["cancelled"]})
            self.assertEqual(synced.call_count, 2)
            self.assertFalse(path.with_suffix(".pending").exists())

    def test_signal_latches_through_the_complete_sampler_run(self):
        args = SimpleNamespace(linux_cgroup_parent=Path("/sys/fs/cgroup/owned"), linux_cgroup_launcher=None)
        before = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
        def cancelled(_args):
            handler = signal.getsignal(signal.SIGINT)
            with self.assertRaises(InterruptedError): handler(signal.SIGINT, None)
            self.assertEqual(signal.getsignal(signal.SIGINT), signal.SIG_IGN)
            self.assertEqual(signal.getsignal(signal.SIGTERM), signal.SIG_IGN)
            return 1
        with patch.object(process_memory_sampler, "_run", side_effect=cancelled, create=True):
            self.assertEqual(process_memory_sampler.run(args), 1)
        self.assertEqual(before, {s: signal.getsignal(s) for s in before})

    def test_full_raw_verifier_binds_protocol_controller_birth_and_cleanup(self):
        module = self.module()
        mutations = ("writer", "raw-marker", "hold", "clock", "birth-clock", "binding", "controller", "parent",
                     "parent-swap", "parent-after", "removed", "census", "root-pid", "uid-before", "duration", "terminal-parent", "controller-pid")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result, cycles, markers = complete_cgroup_receipt()
            write_cgroup_receipt(root, result, cycles, markers)
            self.assertEqual(module.verify_raw_memory(root, result)["status"], "verified-proposal")
            for mutation in mutations:
                result, cycles, markers = complete_cgroup_receipt()
                if mutation == "writer": result["markers"][-1]["writer_id"] = "other"
                if mutation == "raw-marker": markers[-1]["emitted_ns"] -= 1
                if mutation == "hold": result["markers"][-1]["holds_context_until_ack"] = False
                if mutation == "clock": result["markers"][-1]["acknowledged_ns"] += 1_000_000_000
                if mutation == "birth-clock": result["cgroup_birth"]["ready_ns"] = 0
                if mutation == "binding": result["argv"] = ["/other/command"]
                if mutation == "controller": cycles[3]["cgroup"]["controller_sha256"] = "b"*64
                if mutation == "parent": cycles[3]["cgroup"]["parent"]["identity"]["inode"] += 1
                if mutation == "parent-swap": result["cgroup_parent_initial"]["files"]["memory.swap.peak"] = "1"
                if mutation == "parent-after": result["cgroup_removed"]["parent_after"]["files"]["cgroup.stat"] = "nr_descendants 0\nnr_dying_descendants 2\n"
                if mutation == "removed": result["cgroup_removed"]["path_absent"] = False
                if mutation == "census": result["cgroup_removed"]["census"]["cgroup.procs"] = "100\n"
                if mutation == "root-pid": result["root_identity"]["pid"] = 99
                if mutation == "uid-before": result["cgroup_uid_before"]["processes"] = [dict(pid=101)]
                if mutation == "duration": cycles[4]["duration_ns"] += 1
                if mutation == "terminal-parent": result["markers"][-1]["cgroup_terminal"]["parent"]["files"]["cgroup.events"] = "populated 0\nfrozen 0\n"
                if mutation == "controller-pid": result["native_controller_pid"] = -1
                write_cgroup_receipt(root, result, cycles, markers)
                with self.subTest(mutation=mutation), self.assertRaises(ValueError): module.verify_raw_memory(root, result)


@unittest.skipUnless(sys.platform == "linux" and os.environ.get("AXON_CGROUP_TEST_PARENT")
                     and os.environ.get("AXON_CGROUP_TEST_LAUNCHER") and os.environ.get("AXON_CGROUP_TEST_RECEIPTS"),
                     "requires bounded Linux cgroup host packet")
class NativeLaunchTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(os.environ["AXON_CGROUP_TEST_RECEIPTS"])/self._testMethodName
        self.root.mkdir(mode=0o755, parents=True, exist_ok=False)
        self.output = self.root/"memory"; self.output.mkdir(mode=0o755)
        for name in ("markers.jsonl", "acks.jsonl"): (self.output/name).touch()
        self.parent = Path(os.environ["AXON_CGROUP_TEST_PARENT"] + "-" + self._testMethodName)
        self.parent.mkdir(mode=0o755)
        (self.parent/"cgroup.subtree_control").write_text("+memory")
        try:
            self.group = importlib.import_module("linux_cgroup_memory").CgroupMemory(self.parent, self.output)
        except BaseException:
            if not any(p.is_dir() for p in self.parent.iterdir()): self.parent.rmdir()
            raise
        self.child = None

    def tearDown(self):
        if self.group.removal is not None:
            (self.root/"native-case.json").write_text(json.dumps(dict(initial=self.group.initial,
                last_read=self.group.last_read, removal=self.group.removal), indent=2)+"\n")
            self.assertFalse(self.group.path.exists())
            self.parent.rmdir()
            return
        before = self.group.read()
        self.group.kill()
        if self.child is not None: self.child.wait(timeout=5)
        deadline = time.monotonic() + 3
        while importlib.import_module("linux_cgroup_memory").values(self.group.read())[2] and time.monotonic() < deadline:
            time.sleep(.05)
        final = self.group.read()
        (self.root/"native-case.json").write_text(json.dumps(dict(initial=self.group.initial,
                                                                  before_kill=before, final=final), indent=2)+"\n")
        self.assertEqual(importlib.import_module("linux_cgroup_memory").values(final)[2], 0)
        self.group.remove()
        self.assertFalse(self.group.path.exists())

        self.parent.rmdir()

    def launch(self, code):
        env = dict(PATH="/usr/bin:/bin", AXON_JOB_SCOPE=str(self.group.path))
        with (self.root/"stdout").open("wb") as out, (self.root/"stderr").open("wb") as err:
            self.child, birth, _ = self.group.launch(Path(os.environ["AXON_CGROUP_TEST_LAUNCHER"]),
                                                   [sys.executable, "-E", "-s", "-B", "-c", code],
                                                   env, out, err, self.output)
        return birth

    def test_birth_credentials_mount_view_and_inherited_fds(self):
        birth = self.launch('''
import os
from pathlib import Path
assert os.getuid() == os.getgid() == 65534
assert int(next(line.split()[1] for line in Path('/proc/self/status').read_text().splitlines() if line.startswith('SigBlk:')),16) == 0
assert Path('/proc/self/cgroup').read_text() == '0::' + os.environ['AXON_JOB_SCOPE'].removeprefix('/sys/fs/cgroup') + '\\n'
for path in ['/sys/fs/cgroup/cgroup.procs', os.environ['AXON_JOB_SCOPE'] + '/cgroup.procs']:
    try: open(path, 'w')
    except OSError: pass
    else: raise AssertionError('writable cgroup view')
try: os.mkdir(os.environ['AXON_JOB_SCOPE'] + '/nested')
except OSError: pass
else: raise AssertionError('nested cgroup allowed')
for f in Path('/proc/self/fd').iterdir():
    try: target = os.readlink(f)
    except FileNotFoundError: continue
    assert not target.startswith('/sys/fs/cgroup')
Path(os.environ['HOME'], 'probe').write_text('owned home')
Path(os.environ['TMPDIR'], 'probe').write_text('owned temp')
''')
        self.assertEqual(birth["uid"], 65534)
        self.assertEqual(self.child.wait(timeout=5), 0, (self.root/"stderr").read_text())

    def test_reparented_separate_session_descendant_remains_accounted_and_killable(self):
        self.launch('''
import os,time
if os.fork() == 0:
    os.setsid()
    if os.fork() != 0: os._exit(0)
    pages = bytearray(32*1024*1024)
    for i in range(0,len(pages),4096): pages[i]=1
    time.sleep(20)
    os._exit(0)
time.sleep(1)
''')
        self.assertEqual(self.child.wait(timeout=5), 0)
        current, peak, populated = importlib.import_module("linux_cgroup_memory").values(self.group.read())
        self.assertEqual(populated, 1)
        self.assertGreaterEqual(current, 32*1024*1024)
        self.assertGreaterEqual(peak, current)

    def test_exec_failure_has_bounded_handshake_and_no_remaining_tasks(self):
        before = time.monotonic()
        with (self.root/"stdout").open("wb") as out, (self.root/"stderr").open("wb") as err:
            with self.assertRaises(ValueError):
                self.group.launch(Path(os.environ["AXON_CGROUP_TEST_LAUNCHER"]), ["/no-such-cgroup-test-command"],
                                  dict(PATH="/usr/bin:/bin"), out, err, self.output)
        self.assertLess(time.monotonic()-before, 8)
        self.assertEqual(self.group.removal["status"], "removed")
        self.assertFalse(self.group.path.exists())

    def test_preexisting_workload_uid_rejects_before_creating_a_child_group(self):
        module = importlib.import_module("linux_cgroup_memory")
        child = subprocess.Popen([sys.executable, "-E", "-s", "-B", "-c", "import time;time.sleep(20)"],
                                 user=65534, group=65534, extra_groups=[], stdin=subprocess.DEVNULL)
        try:
            census = module.uid_census()
            (self.root/"external-uid-census.json").write_text(json.dumps(census, indent=2)+"\n")
            self.assertIn(child.pid, [row["pid"] for row in census["processes"]])
            before = [p.name for p in self.parent.iterdir() if p.is_dir()]
            rejected = self.root/"rejected"; rejected.mkdir()
            with self.assertRaisesRegex(ValueError, "workload UID"):
                module.CgroupMemory(self.parent, rejected)
            self.assertEqual([p.name for p in self.parent.iterdir() if p.is_dir()], before)
        finally:
            child.terminate()
            try: child.wait(timeout=3)
            except subprocess.TimeoutExpired: child.kill(); child.wait(timeout=3)


@unittest.skipUnless(sys.platform == "linux" and os.environ.get("AXON_CGROUP_TEST_PARENT")
                     and os.environ.get("AXON_CGROUP_TEST_LAUNCHER") and os.environ.get("AXON_CGROUP_TEST_RECEIPTS"),
                     "requires bounded Linux cgroup host packet")
class NativeSamplerTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(os.environ["AXON_CGROUP_TEST_RECEIPTS"])/self._testMethodName
        self.root.mkdir(mode=0o755, parents=True, exist_ok=False)
        self.parent = Path(os.environ["AXON_CGROUP_TEST_PARENT"] + "-" + self._testMethodName)
        self.parent.mkdir(mode=0o755)
        (self.parent/"cgroup.subtree_control").write_text("+memory")

    def tearDown(self):
        # The sampler must remove its exact child; a leak is retained as a failed case.
        children = [p.name for p in self.parent.iterdir() if p.is_dir()]
        (self.root/"parent-after.json").write_text(json.dumps(dict(children=children,
            events=(self.parent/"cgroup.events").read_text(), stat=(self.parent/"cgroup.stat").read_text()))+"\n")
        self.assertEqual(children, [])
        self.assertIn("populated 0", (self.parent/"cgroup.events").read_text())
        self.parent.rmdir()

    def command(self, code):
        return [sys.executable, "-E", "-s", "-B", str(Path(process_memory_sampler.__file__)),
                "--interval-ms", "250", "--timeout-seconds", "20", "--drain-seconds", "2",
                "--linux-cgroup-parent", str(self.parent), "--linux-cgroup-launcher", os.environ["AXON_CGROUP_TEST_LAUNCHER"],
                str(self.root/"memory"), "--", sys.executable, "-E", "-s", "-B", "-c", code]

    def test_pre_ack_kernel_peak_excludes_post_ack_allocation(self):
        code = '''
import os,json,time
from pathlib import Path
def marker(event, **extra):
    row=dict(event=event, execution_id='native', writer_id='native-writer', emitted_ns=time.monotonic_ns(), **extra)
    with open(os.environ['AXON_QUALIFICATION_MARKERS'],'a') as f: f.write(json.dumps(row)+'\\n')
    deadline=time.monotonic()+3
    while time.monotonic()<deadline:
        rows=[json.loads(line) for line in Path(os.environ['AXON_QUALIFICATION_ACKS']).read_text().splitlines()]
        if any(r['event']==event for r in rows): return
        time.sleep(.01)
    raise AssertionError('ACK missing')
marker('terminal_cleanup_complete')
time.sleep(5.1)
pages=bytearray(32*1024*1024)
marker('retained_interval_complete', holds_context_until_ack=True)
post=bytearray(128*1024*1024)
time.sleep(.4)
'''
        with (self.root/"sampler.log").open("wb") as log:
            completed = subprocess.run(self.command(code), stdout=log, stderr=subprocess.STDOUT, timeout=25)
        self.assertEqual(completed.returncode, 0, (self.root/"sampler.log").read_text())
        result = json.loads((self.root/"memory/result.json").read_text())
        verified = importlib.import_module("linux_cgroup_memory").verify_raw_memory(self.root/"memory", result)
        self.assertLess(verified["metric"]["kernel_peak"], 100*1024*1024)
        self.assertGreaterEqual(verified["metric"]["kernel_peak"], 32*1024*1024)
        self.assertGreater(int(result["cgroup_final"]["files"]["memory.peak"]), verified["metric"]["kernel_peak"])

    def test_repeated_cancellation_kills_and_removes_owned_group(self):
        code = "import time; time.sleep(20)"
        with (self.root/"sampler.log").open("wb") as log:
            child = subprocess.Popen(self.command(code), stdout=log, stderr=subprocess.STDOUT)
            try:
                deadline = time.monotonic()+6
                receipt = self.root/"memory/native-launch.json"
                while (not receipt.exists() or not receipt.stat().st_size) and child.poll() is None and time.monotonic()<deadline:
                    time.sleep(.01)
                self.assertIsNone(child.poll())
                self.assertGreater(receipt.stat().st_size, 0)
                child.send_signal(signal.SIGINT)
                time.sleep(.02)
                if child.poll() is None: child.send_signal(signal.SIGTERM)
                self.assertNotEqual(child.wait(timeout=8), 0)
            finally:
                if child.poll() is None: child.kill(); child.wait(timeout=3)
        result = json.loads((self.root/"memory/result.json").read_text())
        self.assertIsNone(result["cgroup_estimate"])
        self.assertTrue(result["errors"])
        self.assertEqual(result["cgroup_removed"]["status"], "removed")



if __name__ == "__main__":
    unittest.main()
