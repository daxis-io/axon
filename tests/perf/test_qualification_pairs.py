import json
import tempfile
import unittest
from pathlib import Path
from qualification_pairs import pair_schedule, read_public_result


def memory_contract():
    return dict(platform="linux", interval_ms=250, timeout_seconds=240, drain_seconds=5,
        browser_executable_allowlist=["browser"], required_browser_executables=[], exclusive_executable_root=None, argv=["browser", "query"])


def complete_memory_receipt():
    return dict(**memory_contract(), child_exit_status=0, timed_out=False, errors=[], survivors_at_drain_deadline=[], cleanup_remaining=[],
        retained_intervals=[dict(execution_id="query", start_ns=10, end_ns=20)],
        estimates=[dict(execution_id="query", metrics={name: dict(sampled_peak=200, retained_median=100, retained_sample_count=20)
            for name in ("tree_rss_bytes", "tree_pss_bytes", "known_browser_rss_bytes", "known_browser_pss_bytes")})])


class MemoryAdmissionTests(unittest.TestCase):
    def test_missing_or_invalid_memory_cannot_pass_clean_sampler_exit(self):
        import copy
        import qualification_pairs as module
        self.assertTrue(callable(getattr(module, "validate_memory", None)), "shared memory admission is missing")
        valid = complete_memory_receipt()
        module.validate_memory(valid, "query", memory_contract())
        for name in valid["estimates"][0]["metrics"]:
            for field in ("sampled_peak", "retained_median"):
                for value in (None, True, -1, float("nan"), float("inf"), "100"):
                    bad = copy.deepcopy(valid); bad["estimates"][0]["metrics"][name][field] = value
                    with self.subTest(metric=name, field=field, value=value), self.assertRaises(ValueError):
                        module.validate_memory(bad, "query", memory_contract())
            bad = copy.deepcopy(valid); del bad["estimates"][0]["metrics"][name]
            with self.assertRaises(ValueError): module.validate_memory(bad, "query", memory_contract())
        for field, value in [("child_exit_status", True), ("timed_out", True), ("errors", ["failed"]),
                ("cleanup_remaining", [{}]), ("survivors_at_drain_deadline", [{}]), ("estimates", []), ("estimates", [valid["estimates"][0]]*2)]:
            bad = dict(valid, **{field: value})
            with self.subTest(field=field), self.assertRaises(ValueError): module.validate_memory(bad, "query", memory_contract())
        for count in (None, True, 0, 9, 10.5):
            bad = copy.deepcopy(valid); bad["estimates"][0]["metrics"]["tree_rss_bytes"]["retained_sample_count"] = count
            with self.assertRaises(ValueError): module.validate_memory(bad, "query", memory_contract())
        bad = copy.deepcopy(valid)
        bad["estimates"][0]["metrics"]["tree_rss_bytes"]["retained_median"] = 201
        with self.assertRaises(ValueError): module.validate_memory(bad, "query", memory_contract())
        for field, value in [("retained_intervals", []), ("retained_intervals", valid["retained_intervals"]*2),
                ("argv", ["other-query"]), ("interval_ms", 500), ("platform", "darwin"), ("timeout_seconds", 1),
                ("drain_seconds", 1), ("browser_executable_allowlist", []), ("required_browser_executables", ["wrong"]),
                ("exclusive_executable_root", "/wrong")]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                module.validate_memory(dict(valid, **{field:value}), "query", memory_contract())
        other = copy.deepcopy(valid)
        other["estimates"][0]["execution_id"] = "other"
        other["retained_intervals"][0]["execution_id"] = "other"
        with self.assertRaises(ValueError): module.validate_memory(other, "query", memory_contract())
        # Zero is retained as an absolute value, never converted into a ratio here.
        zero = copy.deepcopy(valid)
        for metric in zero["estimates"][0]["metrics"].values(): metric.update(sampled_peak=0, retained_median=0)
        module.validate_memory(zero, "query", memory_contract())


    def test_sampler_executes_the_same_bytes_that_were_verified(self):
        from unittest.mock import patch
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root/"process_memory_sampler.py"
            trusted, untrusted = root/"trusted", root/"untrusted"
            source.write_text(f"from pathlib import Path\ndef verify_raw_memory(*args): Path({str(trusted)!r}).touch()\n")
            original_digest, original_read = module.digest, Path.read_bytes
            expected = original_digest(source)
            def replace_source():
                source.write_text(f"from pathlib import Path\ndef verify_raw_memory(*args): Path({str(untrusted)!r}).touch()\n")
            def digest_then_replace(path):
                value = original_digest(path)
                if Path(path) == source: replace_source()
                return value
            def read_then_replace(path):
                value = original_read(path)
                if path == source: replace_source()
                return value
            query = root/"results/query"; query.mkdir(parents=True)
            (query/"retained-interval.json").write_text(json.dumps({"execution_id":"query"}))
            (root/"memory").mkdir()
            (root/"memory/result.json").write_text(json.dumps(complete_memory_receipt()))
            plan = {"memory_contract":memory_contract(), "analysis_sha256":{"sampler":expected}}
            with patch.object(module, "__file__", str(root/"qualification_pairs.py")), patch.object(module, "digest", digest_then_replace), patch.object(Path, "read_bytes", read_then_replace):
                module.verify_memory(root, plan)
            self.assertFalse(untrusted.exists(), "executed replacement bytes after identity check")
            self.assertTrue(trusted.exists())


    def test_live_observation_rejects_missing_memory_before_measurement_receipt(self):
        import sys
        from unittest.mock import patch, Mock
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); output = root/"observation"
            guard = root/"guard.json"; guard.write_text(json.dumps({"exit_status": 0}))
            assets = root/"assets.json"; assets.write_text("{}")
            oracle = root/"oracle.arrow"; oracle.write_bytes(b"independent test oracle")
            env = {"AXON_QUALIFY_PYTHON": sys.executable, "AXON_QUALIFY_OUTPUT": "{run}/results",
                "AXON_QUALIFY_HTTP_RECEIPTS": "{run}/http.jsonl", "AXON_QUALIFY_CAPTURE_IPC": "1",
                "AXON_QUALIFY_PROBE": "1", "AXON_QUALIFY_OVERHEAD_MODE": "total-on"}
            plan = {"python": sys.executable, "identities": {__file__: module.digest(__file__)},
                "deadline_utc": "2099-01-01T00:00:00+00:00", "commands": {"total-on": {"argv": [sys.executable], "env": env}},
                "cwd": str(root), "process_markers": ["unused-memory-admission-test"], "guard_receipt": str(guard),
                "memory_contract": memory_contract(), "asset_manifests": {"total-on": str(assets)}, "oracle_ipc": str(oracle), "oracle_sha256": module.digest(oracle)}
            def launch(*args, **kwargs):
                (output/"http.jsonl").write_text("")
                query = output/"results/query"; query.mkdir(parents=True)
                (query/"retained-interval.json").write_text(json.dumps({"execution_id":"query"}))
                (query/"query-capture.json").write_text(json.dumps({"frames": [{"worker": "worker", "message": {"success": {"request_id": "query"}}}]}))
                (query/"public-timing.json").write_text(json.dumps({"mode": "total-on", "cell": "checkpoint-tail-latest-7",
                    "receipt": {"status": "passed", "started_at_ms": 10, "public_dom_complete_at_ms": 20,
                        "public_running_seen": True, "observer_disconnected": True, "worker_observer_unchanged": True}}))
                bad = complete_memory_receipt(); bad["estimates"][0]["metrics"]["tree_rss_bytes"]["sampled_peak"] = None
                (output/"memory").mkdir(); (output/"memory/result.json").write_text(json.dumps(bad))
                return Mock(returncode=0)
            with patch("subprocess.Popen", side_effect=launch), patch.object(module, "process_inventory", return_value=[]), \
                    patch.object(module, "verify_guard"), patch("check_loaded_assets.check_assets", return_value={"passed": True}), \
                    patch("check_browser_query_capture.check_capture", return_value={"passed": True}):
                with self.assertRaisesRegex(ValueError, "memory"):
                    module.run_observation(plan, output, "total-on")
            self.assertFalse((output/"measurement.json").exists())
            self.assertTrue((output/"memory/result.json").exists(), "failed evidence must survive")


class PairTests(unittest.TestCase):
    def test_schedule_is_fixed_balanced_and_keeps_whole_pairs(self):
        schedule = pair_schedule(2026091401)
        self.assertEqual(schedule, pair_schedule(2026091401))
        self.assertEqual(len(schedule), 100)
        self.assertEqual(sum(p == ["total-off", "total-on"] for p in schedule), 50)
        self.assertEqual(sum(p == ["total-on", "total-off"] for p in schedule), 50)
        self.assertNotEqual(schedule, pair_schedule(2026091402))
        for invalid in [-1, True, 1.5, 2**32]:
            with self.assertRaises(ValueError): pair_schedule(invalid)

    def test_public_result_requires_unambiguous_complete_off_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); path = root / "results" / "query" / "public-timing.json"
            path.parent.mkdir(parents=True)
            valid = dict(mode="total-off", cell="checkpoint-tail-latest-7",
                receipt=dict(status="passed", started_at_ms=100, public_dom_complete_at_ms=130,
                    public_running_seen=True, observer_disconnected=True, worker_observer_unchanged=True),
                capture_absent=True, probe_absent=True, original_worker_listener_unchanged=True,
                playwright_worker_listeners_unchanged=True)
            path.write_text(json.dumps(valid))
            self.assertEqual(read_public_result(root, "total-off")["latency_ms"], 30)
            for key in ["capture_absent", "probe_absent", "original_worker_listener_unchanged", "playwright_worker_listeners_unchanged"]:
                invalid = dict(valid, **{key: False}); path.write_text(json.dumps(invalid))
                with self.assertRaises(ValueError): read_public_result(root, "total-off")
            for key, value in [("status", "failed"), ("public_running_seen", False), ("observer_disconnected", False), ("worker_observer_unchanged", False), ("public_dom_complete_at_ms", 99), ("started_at_ms", None), ("public_dom_complete_at_ms", float("nan"))]:
                invalid = dict(valid, receipt=dict(valid["receipt"], **{key: value})); path.write_text(json.dumps(invalid))
                with self.assertRaises(ValueError): read_public_result(root, "total-off")
            path.write_text(json.dumps(valid))
            with self.assertRaises(ValueError): read_public_result(root, "total-on")
            extra = root / "results" / "other" / "public-timing.json"; extra.parent.mkdir(); extra.write_text(json.dumps(valid))
            with self.assertRaises(ValueError): read_public_result(root, "total-off")


class CollectionTests(unittest.TestCase):
    def test_failure_is_retained_without_retry_or_partial_pair(self):
        from unittest.mock import patch
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "new"
            plan = {"order_seed": 2026091401}
            def observation(_plan, path, arm):
                path.mkdir()
                if arm == module.pair_schedule(2026091401)[0][1]:
                    raise RuntimeError("deliberate terminal failure")
                return {"latency_ms": 30, "receipt": {}}
            with patch.object(module, "verify_runtime", return_value={"test": "runtime"}), patch.object(module, "run_observation", side_effect=observation) as run:
                with self.assertRaisesRegex(RuntimeError, "deliberate"):
                    module.collect(plan, root)
                self.assertEqual(run.call_count, 3)
            self.assertEqual(json.loads((root / "status.json").read_text())["status"], "failed")
            self.assertEqual((root / "pairs.jsonl").read_text(), "")
            self.assertTrue((root / "schedule.json").is_file())
            with self.assertRaises(FileExistsError): module.collect(plan, root)

    def test_complete_pairs_keep_both_orders_and_negative_raw_differences(self):
        from unittest.mock import patch
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "new"
            def observation(_plan, path, arm):
                path.mkdir()
                return {"latency_ms": 10 if arm == "total-on" else 20, "receipt": {}}
            with patch.object(module, "verify_runtime", return_value={"test": "runtime"}), patch.object(module, "run_observation", side_effect=observation) as run:
                module.collect({"order_seed": 2026091401}, root)
                self.assertEqual(run.call_count, 201)
            pairs = [json.loads(x) for x in (root / "pairs.jsonl").read_text().splitlines()]
            self.assertEqual(len(pairs), 100)
            self.assertTrue(all(x["raw_delta_ms"] == -10 for x in pairs))
            self.assertEqual(json.loads((root / "status.json").read_text())["status"], "collected")


class FailureReceiptTests(unittest.TestCase):
    def test_failed_guard_log_and_effective_environment_are_retained(self):
        import hashlib, os, sys
        from unittest.mock import patch
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); path = root/"observation"; guard = root/"result.json"
            source = root/"source"; source.write_text("frozen")
            script = "from pathlib import Path; import json,os; Path("+repr(str(guard))+").write_text(json.dumps({'exit_status':1})); Path("+repr(str(root/"output.log"))+").write_text('failed test details'); print(json.dumps(dict(os.environ))); raise SystemExit(1)"
            spec = {"argv": [sys.executable, "-E", "-s", "-B", "-c", script], "env": {
                "AXON_QUALIFY_OUTPUT": "{run}/results", "AXON_QUALIFY_HTTP_RECEIPTS": "{run}/http.jsonl",
                "AXON_QUALIFY_CAPTURE_IPC": "0", "AXON_QUALIFY_PROBE": "0", "AXON_QUALIFY_OVERHEAD_MODE": "total-off",
                "LC_ALL": "C.UTF-8", "AXON_QUALIFY_PYTHON": sys.executable}}
            plan = {"python": sys.executable, "process_markers": ["axon-unused-test-marker"], "identities": {str(source): hashlib.sha256(source.read_bytes()).hexdigest()},
                "deadline_utc": "2099-01-01T00:00:00+00:00", "commands": {"total-off": spec},
                "cwd": str(root), "guard_receipt": str(guard)}
            with patch.dict(os.environ, {"NODE_OPTIONS": "injected", "PYTHONPATH": "injected"}):
                with self.assertRaises(RuntimeError): module.run_observation(plan, path, "total-off")
            self.assertTrue((path/"guard.json").is_file(), "failed guard receipt was omitted")
            self.assertEqual((path/"guard-output.log").read_text(), "failed test details")
            self.assertEqual(json.loads((path/"command.json").read_text())["env"], json.loads((path/"launcher.log").read_text()))

    def test_successful_parent_with_leaked_child_is_rejected_and_cleaned(self):
        import sys, uuid
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); marker="axon-leaked-child-"+str(uuid.uuid4()); path=root/"observation"
            script="import subprocess,sys; subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)',"+repr(marker)+"],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True)"
            spec={"argv":[sys.executable,"-E","-s","-B","-c",script],"env":{
                "AXON_QUALIFY_PYTHON":sys.executable,"AXON_QUALIFY_OUTPUT":"{run}/results","AXON_QUALIFY_HTTP_RECEIPTS":"{run}/http.jsonl",
                "AXON_QUALIFY_CAPTURE_IPC":"0","AXON_QUALIFY_PROBE":"0","AXON_QUALIFY_OVERHEAD_MODE":"total-off"}}
            plan={"python":sys.executable,"process_markers":[marker],"identities":{__file__:module.digest(__file__)},
                "deadline_utc":"2099-01-01T00:00:00+00:00","commands":{"total-off":spec},"cwd":str(root),"guard_receipt":str(root/"result.json")}
            with self.assertRaisesRegex(ValueError,"owned process survived"):
                module.run_observation(plan,path,"total-off")
            receipt=json.loads((path/"process-after.json").read_text())
            self.assertEqual(len(receipt["after_grace"]),1)
            self.assertEqual(receipt["cleanup_remaining"],[])
            self.assertEqual(module.process_inventory([marker]),[])

    def test_each_arm_requires_the_pinned_python_before_launch(self):
        import sys
        from unittest.mock import patch
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            for arm in ["total-on","total-off","corroboration"]:
                for index,(argv,env) in enumerate([(["python3"],{}),([sys.executable],{}),([sys.executable],{"AXON_QUALIFY_PYTHON":"/wrong/python"})]):
                    plan={"python":sys.executable,"identities":{__file__:module.digest(__file__)},"deadline_utc":"2099-01-01T00:00:00+00:00",
                        "commands":{arm:{"argv":argv,"env":env}}}
                    with patch("subprocess.Popen") as launch:
                        with self.assertRaisesRegex(ValueError,"pinned absolute Python"):
                            module.run_observation(plan,Path(tmp)/(arm+str(index)),arm)
                        launch.assert_not_called()

    def test_seal_failure_cannot_return_success(self):
        from unittest.mock import patch
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)/"study"
            def observation(_plan, path, arm):
                path.mkdir()
                if arm == "corroboration": (path/"link").symlink_to(Path(tmp), target_is_directory=True)
                return {"latency_ms": 10}
            with patch.object(module, "verify_runtime", return_value={"test": "runtime"}), patch.object(module, "run_observation", side_effect=observation):
                with self.assertRaises(ValueError): module.collect({"order_seed": 2026091401}, root)
            self.assertEqual(json.loads((root/"status.json").read_text())["status"], "failed")


class FollowupReviewTests(unittest.TestCase):
    def test_methodology_rejects_unfrozen_seed_and_environment(self):
        import qualification_pairs as module
        self.assertTrue(callable(getattr(module, "validate_plan", None)))
        plan = {"schema_version": 1, "pair_count": 100, "order_seed": 2026091401,
                "cell": "checkpoint-tail-latest-7", "environment": "linux-chromium",
                "cache_state": "fresh-browser-process-profile", "measurement_scope": "public-dom-query-overhead"}
        module.validate_plan(plan)
        for key, value in [("order_seed", 7), ("environment", "unknown"), ("pair_count", 99), ("cell", "other"), ("measurement_scope", "startup")]:
            with self.assertRaises(ValueError): module.validate_plan(dict(plan, **{key:value}))

    def test_sigterm_retains_failed_status_and_partial_seal(self):
        import subprocess, sys, time
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"study"; ready=Path(tmp)/"ready"
            code="import sys,signal; from pathlib import Path; sys.path.insert(0,sys.argv[1]); import qualification_pairs as q; q.verify_runtime=lambda plan: {'test':'runtime'}; q.run_observation=lambda plan,path,arm: (path.mkdir(),Path(sys.argv[3]).write_text('ready'),signal.pause()); q.collect({'order_seed':2026091401},Path(sys.argv[2]))"
            child=subprocess.Popen([sys.executable,"-B","-c",code,str(Path(__file__).parent),str(root),str(ready)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                deadline=time.monotonic()+5
                while not ready.exists() and time.monotonic()<deadline: time.sleep(.02)
                self.assertTrue(ready.exists())
                child.terminate(); child.wait(timeout=10)
                self.assertNotEqual(child.returncode,0)
                self.assertTrue((root/"status.json").is_file(), "SIGTERM lost the terminal receipt")
                status=json.loads((root/"status.json").read_text())
                self.assertEqual(status["status"],"failed")
                self.assertIn("evidence_sha256",status)
            finally:
                if child.poll() is None: child.kill(); child.wait()

    def test_directory_symlink_root_is_rejected(self):
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); target=root/"real"; target.mkdir(); (target/"binary").write_text("installed")
            link=root/"link"; link.symlink_to(target, target_is_directory=True)
            with self.assertRaises(ValueError): module.runtime_snapshot([str(link)])

    def test_process_inventory_and_cleanup_bind_pid_start_time(self):
        import subprocess, sys, uuid
        import qualification_pairs as module
        self.assertTrue(callable(getattr(module, "process_inventory", None)))
        marker="axon-cleanup-test-"+str(uuid.uuid4())
        child=subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", marker])
        try:
            owned=module.process_inventory([marker])
            self.assertEqual([p["pid"] for p in owned], [child.pid])
            self.assertTrue(owned[0]["start_time"])
            self.assertEqual(module.cleanup_processes(owned, [marker]), [])
            child.wait(timeout=5)
        finally:
            if child.poll() is None: child.kill(); child.wait()


class EvidenceIntegrityTests(unittest.TestCase):
    def test_environment_is_explicit_and_records_expanded_values(self):
        import os
        from unittest.mock import patch
        import qualification_pairs as module
        self.assertTrue(callable(getattr(module, "observation_environment", None)))
        with patch.dict(os.environ, {key: "injected" for key in
                ["NODE_OPTIONS", "PYTHONPATH", "PYTHONHOME", "LD_PRELOAD", "HTTP_PROXY", "CI"]}):
            spec = {"env": {"HOME": "/root", "PATH": "/usr/bin", "AXON_QUALIFY_OUTPUT": "{run}/results"}}
            actual = module.observation_environment(spec, Path("/tmp/pair"))
            self.assertEqual(actual, {"HOME": "/root", "PATH": "/usr/bin", "AXON_QUALIFY_OUTPUT": "/tmp/pair/results"})
            for key in ["NODE_OPTIONS", "PYTHONPATH", "PYTHONHOME", "LD_PRELOAD"]:
                with self.assertRaises(ValueError):
                    module.observation_environment({"env": {key: "injected"}}, Path("/tmp/pair"))

    def test_runtime_closure_detects_changes_additions_and_symlink_substitution(self):
        import qualification_pairs as module
        self.assertTrue(callable(getattr(module, "runtime_snapshot", None)))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ["python", "playwright/cli.js", "browser/lib/helper.so"]:
                p = root/name; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(name)
            roots = [str(root)]
            frozen = module.runtime_snapshot(roots)
            plan = {"runtime_roots": roots, "runtime": frozen}
            module.verify_runtime(plan)
            for name in ["python", "playwright/cli.js", "browser/lib/helper.so"]:
                p = root/name; p.write_text("changed")
                self.assertNotEqual(module.runtime_snapshot(roots), frozen)
                with self.assertRaises(ValueError): module.verify_runtime(plan)
                p.write_text(name)
            extra = root/"browser/new.so"; extra.write_text("new")
            self.assertNotEqual(module.runtime_snapshot(roots), frozen); extra.unlink()
            p = root/"python"; p.unlink(); p.symlink_to(root/"playwright/cli.js")
            self.assertNotEqual(module.runtime_snapshot(roots), frozen)

    def test_sealed_study_rejects_substitution_failed_status_and_wrong_schedule(self):
        import hashlib
        import qualification_pairs as module
        self.assertTrue(callable(getattr(module, "verify_study", None)))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            import sys, shutil
            plan = {"schema_version": 1, "measurement_scope": "public-dom-query-overhead", "runtime": {"test": "runtime"}, "order_seed": 2026091401, "environment": "linux-chromium", "cell": "checkpoint-tail-latest-7",
                    "cache_state": "fresh-browser-process-profile", "pair_count": 100}
            perf = Path(module.__file__).parent
            plan["analysis_sha256"] = {"python": module.digest(sys.executable), "node": module.digest(shutil.which("node")),
                "sampler": module.digest(perf/"process_memory_sampler.py"), "verifier": module.digest(perf/"qualification_pairs.py"), "cli": module.digest(perf/"analyze_qualification_pairs.mjs"),
                "statistics": module.digest(perf.parent.parent/"apps/axon-web/tests/worker-pool-benchmark-analysis.ts")}
            plan["memory_contract"] = memory_contract()
            plan.update(python=sys.executable, cwd=str(root), deadline_utc="2099-01-01T00:00:00+00:00")
            plan["commands"] = {arm: {"argv": [sys.executable,"-E","-s","-B","/guard.py","{label}","browser",str(root),shutil.which("node")],
                "env": {"AXON_QUALIFY_OUTPUT": "{run}/results", "AXON_QUALIFY_PYTHON": sys.executable}}
                for arm in ["corroboration","total-on","total-off"]}
            (root/"manifest.json").write_text(json.dumps(plan))
            for name in ["runtime-before.json", "runtime-after.json"]:
                (root/name).write_text(json.dumps(plan["runtime"]))
            schedule = module.pair_schedule(plan["order_seed"])
            (root/"schedule.json").write_text(json.dumps(schedule))
            (root/"corroboration").mkdir()
            for name in ["full-result.json", "loaded-assets.json"]:
                (root/"corroboration"/name).write_text(json.dumps({"passed": True}))
            (root/"corroboration/guard.json").write_text(json.dumps({"exit_status": 0}))
            (root/"corroboration/process-before.json").write_text("[]")
            (root/"corroboration/process-after.json").write_text(json.dumps({"after_grace": [], "cleanup_remaining": []}))
            pairs = []
            for index, order in enumerate(schedule):
                observations = {}
                for arm in order:
                    path = root/f"pair-{index:03d}-{arm}"; path.mkdir()
                    raw = dict(mode=arm, cell=plan["cell"],
                        receipt=dict(status="passed", started_at_ms=100, public_dom_complete_at_ms=200,
                            public_running_seen=True, observer_disconnected=True, worker_observer_unchanged=True),
                        capture_absent=True, probe_absent=True, original_worker_listener_unchanged=True,
                        playwright_worker_listeners_unchanged=True)
                    public = path/"results/query/public-timing.json"; public.parent.mkdir(parents=True)
                    public.write_text(json.dumps(raw))
                    observations[arm] = {"latency_ms": 100, "receipt": raw}
                    (path/"measurement.json").write_text(json.dumps(observations[arm]))
                    if arm == "total-on":
                        from test_sampler_lifecycle import write_raw_fixture
                        write_raw_fixture(path/"memory")
                        (path/"results/query/retained-interval.json").write_text(json.dumps({"execution_id":"query"}))
                    (path/"guard.json").write_text(json.dumps({"exit_status": 0}))
                    (path/"process-before.json").write_text("[]")
                    (path/"process-after.json").write_text(json.dumps({"after_grace": [], "cleanup_remaining": []}))
                    for name in ["loaded-assets.json", "full-result.json"]:
                        (path/name).write_text(json.dumps({"passed": True}))
                pairs.append({"pair": index, "order": order, "observations": observations, "raw_delta_ms": 0})
            journal = root/"pairs.jsonl"
            journal.write_text("".join(json.dumps(p)+"\n" for p in pairs))
            import datetime
            for path in (p for p in root.iterdir() if p.is_dir()):
                arm="corroboration" if path.name=="corroboration" else path.name.split("-",2)[2]
                spec=plan["commands"][arm]
                argv=[v.replace("{run}",str(path)).replace("{label}",path.name) for v in spec["argv"]]
                (path/"command.json").write_text(json.dumps({"argv":argv,"cwd":plan["cwd"],"env":module.observation_environment(spec,path)}))
                (path/"guard.json").write_text(json.dumps({"exit_status":0,"argv":argv[8:],"cwd":plan["cwd"],"class":"browser","hard_deadline_epoch":datetime.datetime.fromisoformat(plan["deadline_utc"]).timestamp()}))
            hashes = {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob("*") if p.is_file()}
            status = {"root": str(root), "status": "collected", "complete_pairs": 100, "manifest_sha256": hashes["manifest.json"], "evidence_sha256": hashes}
            status_path = root/"status.json"; status_path.write_text(json.dumps(status))
            # A clean exit and internally consistent seal must not hide missing measurements.
            memory_path = root/"pair-000-total-on/memory/result.json"
            original_memory = memory_path.read_bytes()
            invalid_memory = complete_memory_receipt()
            invalid_memory["estimates"][0]["metrics"]["tree_rss_bytes"]["sampled_peak"] = None
            memory_path.write_text(json.dumps(invalid_memory))
            status_path.write_text(json.dumps(dict(status, evidence_sha256=module.evidence_hashes(root))))
            with self.assertRaisesRegex(ValueError, "memory"):
                module.verify_study(root)
            memory_path.write_bytes(original_memory); status_path.write_text(json.dumps(status))
            retained_path = root/"pair-000-total-on/results/query/retained-interval.json"
            retained_original = retained_path.read_bytes()
            retained_path.write_text(json.dumps({"execution_id":"different-observation"}))
            status_path.write_text(json.dumps(dict(status, evidence_sha256=module.evidence_hashes(root))))
            with self.assertRaisesRegex(ValueError, "memory"):
                module.verify_study(root)
            retained_path.write_bytes(retained_original); status_path.write_text(json.dumps(status))
            extra_retained = root/"pair-000-total-on/results/extra/retained-interval.json"
            extra_retained.parent.mkdir(); extra_retained.write_bytes(retained_original)
            status_path.write_text(json.dumps(dict(status, evidence_sha256=module.evidence_hashes(root))))
            with self.assertRaisesRegex(ValueError, "memory"):
                module.verify_study(root)
            extra_retained.unlink(); extra_retained.parent.rmdir(); status_path.write_text(json.dumps(status))
            # A consistent outer seal cannot make altered raw samples agree with the declared estimate.
            samples_path = root/"pair-000-total-on/memory/samples.jsonl"
            original_samples = samples_path.read_bytes()
            raw_cycles = [json.loads(line) for line in original_samples.splitlines()]
            raw_cycles[5]["aggregates"]["tree_rss_bytes"] += 1
            samples_path.write_text("".join(json.dumps(row)+"\n" for row in raw_cycles))
            status_path.write_text(json.dumps(dict(status, evidence_sha256=module.evidence_hashes(root))))
            with self.assertRaisesRegex(ValueError, "memory"):
                module.verify_study(root)
            samples_path.write_bytes(original_samples); status_path.write_text(json.dumps(status))
            result = module.verify_study(root)
            self.assertEqual(result["binding"]["environment"], "linux-chromium")
            self.assertEqual(result["binding"]["pairs_sha256"], hashes["pairs.jsonl"])
            import shutil, subprocess, sys
            node = shutil.which("node")
            self.assertIsNotNone(node, "Node 22 is required for the report integration check")
            script = Path(__file__).with_name("analyze_qualification_pairs.mjs")
            output = root.parent/(root.name+"-report.json")
            command = [node, "--experimental-strip-types", str(script), sys.executable, str(root), str(output)]
            try:
                good = subprocess.run(command, capture_output=True, text=True)
                self.assertEqual(good.returncode, 0, good.stderr)
                report = json.loads(output.read_text())
                self.assertEqual(report["status"], "passed")
                self.assertEqual(report["binding"], result["binding"])
                output.unlink()
                inside = subprocess.run(command[:-1]+[str(root/"report.json")], capture_output=True, text=True)
                self.assertNotEqual(inside.returncode, 0, "report must not mutate a sealed study")
                self.assertFalse((root/"report.json").exists())
                original_manifest = (root/"manifest.json").read_text()
                for role in plan["analysis_sha256"]:
                    altered = json.loads(original_manifest); altered["analysis_sha256"][role] = "0"*64
                    (root/"manifest.json").write_text(json.dumps(altered))
                    changed = dict(status, evidence_sha256=module.evidence_hashes(root))
                    changed["manifest_sha256"] = changed["evidence_sha256"]["manifest.json"]
                    status_path.write_text(json.dumps(changed))
                    bad = subprocess.run(command, capture_output=True, text=True)
                    self.assertNotEqual(bad.returncode, 0, role+" substitution accepted")
                    self.assertFalse(output.exists())
                (root/"manifest.json").write_text(original_manifest)
                status_path.write_text(json.dumps(dict(status, status="failed")))
                bad = subprocess.run(command, capture_output=True, text=True)
                self.assertNotEqual(bad.returncode, 0)
                self.assertFalse(output.exists())
                status_path.write_text(json.dumps(status))
            finally:
                output.unlink(missing_ok=True)
            extra = root/"unexpected.json"; extra.write_text("{}")
            with self.assertRaises(ValueError): module.verify_study(root)
            extra.unlink()
            for name in ["pairs.jsonl", "manifest.json", "schedule.json", "corroboration/full-result.json", "pair-000-total-off/measurement.json"]:
                p = root/name; original = p.read_bytes(); p.write_bytes(original+b" ")
                with self.assertRaises(ValueError): module.verify_study(root)
                p.write_bytes(original)
            for changes in [{"status": "failed"}, {"complete_pairs": 99}, {"manifest_sha256": "0"*64}]:
                status_path.write_text(json.dumps(dict(status, **changes)))
                with self.assertRaises(ValueError): module.verify_study(root)
            status_path.write_text(json.dumps(status))
            missing = root/"corroboration/full-result.json"; missing.unlink()
            with self.assertRaises((ValueError, FileNotFoundError)): module.verify_study(root)
            missing.write_text(json.dumps({"passed": True}))
            # Even a re-sealed balanced journal must match the original seeded order.
            pairs[0]["order"] = list(reversed(pairs[0]["order"]))
            journal.write_text("".join(json.dumps(p)+"\n" for p in pairs))
            status["evidence_sha256"]["pairs.jsonl"] = hashlib.sha256(journal.read_bytes()).hexdigest()
            status_path.write_text(json.dumps(status))
            with self.assertRaises(ValueError): module.verify_study(root)

if __name__ == "__main__": unittest.main()

