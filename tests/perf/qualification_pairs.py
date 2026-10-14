"""Paired total-instrumentation overhead preparation; no engine qualification claim."""
import hashlib
import json
import math
import random
from pathlib import Path

CGROUP_RUN_FIELDS = ("platform", "interval_ms", "timeout_seconds", "drain_seconds", "browser_executable_allowlist",
                     "required_browser_executables", "exclusive_executable_root")

def pair_schedule(seed):
    if type(seed) is not int or not 0 <= seed < 2**32:
        raise ValueError("seed must be an unsigned 32-bit integer")
    pairs = [["total-off", "total-on"] for _ in range(50)]
    pairs += [["total-on", "total-off"] for _ in range(50)]
    random.Random(seed).shuffle(pairs)
    return pairs


def validate_plan(plan):
    if (plan.get("memory_contract", {}).get("memory_method", "").startswith("linux-cgroup")
        or any(any(isinstance(a, str) and a.split("=", 1)[0] in ("--linux-cgroup-parent", "--linux-cgroup-launcher") for a in spec.get("argv", []))
               for spec in plan.get("commands", {}).values())):
        raise ValueError("cgroup proposal cannot qualify a campaign")
    if (plan.get("diagnostic_only") or plan.get("measurement_mode") == "linux-disappearance-diagnostic"
        or any("--linux-disappearance-diagnostic" in spec.get("argv", []) for spec in plan.get("commands", {}).values())):
        raise ValueError("diagnostic plans cannot qualify a study")
    required = {"schema_version": 1, "pair_count": 100, "order_seed": 2026091401,
                "cell": "checkpoint-tail-latest-7", "cache_state": "fresh-browser-process-profile",
                "measurement_scope": "public-dom-query-overhead"}
    if any(plan.get(k) != v for k, v in required.items()) or plan.get("environment") not in ("linux-chromium", "linux-firefox"):
        raise ValueError("only the frozen Linux 100-pair checkpoint overhead study is admitted")


def read_public_result(root, arm):
    paths = list(Path(root).glob("results/*/public-timing.json"))
    if len(paths) != 1:
        raise ValueError("exactly one public timing receipt is required")
    result = json.loads(paths[0].read_text())
    receipt = result.get("receipt") or {}
    if result.get("mode") != arm or result.get("cell") != "checkpoint-tail-latest-7":
        raise ValueError("public timing mode or cell mismatch")
    if receipt.get("status") != "passed" or any(receipt.get(k) is not True for k in (
        "public_running_seen", "observer_disconnected", "worker_observer_unchanged"
    )):
        raise ValueError("incomplete public result or observer cleanup")
    start, end = receipt.get("started_at_ms"), receipt.get("public_dom_complete_at_ms")
    if any(type(v) not in (int, float) or not math.isfinite(v) for v in (start, end)) or start < 0 or end <= start:
        raise ValueError("invalid public timing boundary")
    if arm == "total-off" and any(result.get(k) is not True for k in (
        "capture_absent", "probe_absent", "original_worker_listener_unchanged",
        "playwright_worker_listeners_unchanged"
    )):
        raise ValueError("instrumentation present in total-off arm")
    if arm == "capture-only" and (result.get("capture_absent") is not False or result.get("probe_absent") is not True):
        raise ValueError("capture-only requires IPC capture without the private probe")
    return {"latency_ms": end - start, "receipt": result}


def collect(plan, root):
    import os, signal, sys
    root = Path(root).resolve()
    root.mkdir(exist_ok=False)
    frozen = json.dumps(plan, sort_keys=True, indent=2)
    (root / "manifest.json").write_text(frozen)
    schedule = pair_schedule(plan["order_seed"])
    (root / "schedule.json").write_text(json.dumps(schedule))
    status = {"root": str(root), "status": "running", "manifest_sha256": hashlib.sha256(frozen.encode()).hexdigest(), "complete_pairs": 0}
    def save_status():
        with (root / "status.json").open("w") as stream:
            json.dump(status, stream, indent=2); stream.flush(); os.fsync(stream.fileno())
    def interrupted(signum, _frame):
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise InterruptedError(f"signal {signum}")
    save_status()
    handlers = {sig: signal.signal(sig, interrupted) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        snapshot = verify_runtime(plan)
        (root / "runtime-before.json").write_text(json.dumps(snapshot, sort_keys=True))
        run_observation(plan, root / "corroboration", "corroboration")
        with (root / "pairs.jsonl").open("x") as journal:
            for index, order in enumerate(schedule):
                observations = {}
                for arm in order:
                    path = root / f"pair-{index:03d}-{arm}"
                    observations[arm] = run_observation(plan, path, arm)
                pair = {"pair": index, "order": order, "observations": observations,
                        "raw_delta_ms": observations["total-on"]["latency_ms"] - observations["total-off"]["latency_ms"]}
                journal.write(json.dumps(pair) + "\n"); journal.flush(); os.fsync(journal.fileno())
                status["complete_pairs"] = index + 1
                save_status()
                print(json.dumps({"complete_pairs": index + 1}), flush=True)
        snapshot = verify_runtime(plan)
        (root / "runtime-after.json").write_text(json.dumps(snapshot, sort_keys=True))
        status["status"] = "collected"
    except BaseException as error:
        status.update(status="failed", error=str(error))
        raise
    finally:
        active_error = sys.exception()
        seal_error = None
        try:
            status["evidence_sha256"] = evidence_hashes(root)
        except Exception as error:
            status.update(status="failed", seal_error=str(error))
            seal_error = error
        for sig, handler in handlers.items(): signal.signal(sig, handler)
        save_status()
        if seal_error is not None and active_error is None: raise seal_error


def verify_identities(plan):
    if not plan.get("identities"):
        raise ValueError("frozen input identities are required")
    for filename, expected in plan["identities"].items():
        with Path(filename).open("rb") as stream:
            actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != expected:
            raise ValueError(f"input identity mismatch: {filename}")


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def runtime_snapshot(roots):
    """Freeze installed bytes, including additions and file symlink targets."""
    if not roots: raise ValueError("runtime roots required")
    result = {}
    for name in roots:
        root = Path(name)
        if root.is_symlink() and root.is_dir(): raise ValueError("runtime directory roots must be resolved")
        if not root.is_absolute() or not root.exists():
            raise ValueError(f"missing absolute runtime root: {root}")
        entries = [root] if root.is_file() else sorted(root.rglob("*"))
        for path in entries:
            if path.is_symlink() and path.is_dir():
                raise ValueError(f"declare directory symlink target as a separate runtime root: {path}")
            if path.is_dir(): continue
            if not path.is_file(): raise ValueError(f"unsupported runtime entry: {path}")
            result[str(path)] = {"sha256": digest(path),
                                 "link": str(path.readlink()) if path.is_symlink() else None}
    if not result: raise ValueError("empty runtime closure")
    return result


def verify_runtime(plan):
    actual = runtime_snapshot(plan["runtime_roots"])
    if actual != plan["runtime"]:
        raise ValueError("installed runtime closure changed")
    return actual


def observation_environment(spec, path):
    allowed = {"HOME", "TMPDIR", "PATH", "LANG", "LC_ALL", "TZ", "NO_PROXY",
               "PYTHONDONTWRITEBYTECODE", "PYTHONNOUSERSITE"}
    env = {}
    for key, value in spec["env"].items():
        if key not in allowed and not key.startswith(("AXON_", "PLAYWRIGHT_")):
            raise ValueError(f"unapproved observation environment variable: {key}")
        env[key] = value.replace("{run}", str(path)).replace("{label}", path.name)
    return env


def validate_memory(memory, execution_id, contract):
    """Reject incomplete Linux sampler receipts; zero remains an absolute value."""
    if "memory_method" in memory or any(k.startswith("cgroup_") for k in memory) or "memory_method" in contract:
        raise ValueError("cgroup proposal cannot qualify legacy memory")
    if memory.get("diagnostic_only") or memory.get("measurement_mode") == "linux-disappearance-diagnostic":
        raise ValueError("diagnostic evidence cannot qualify memory")
    if type(memory.get("child_exit_status")) is not int or memory["child_exit_status"] != 0 or memory.get("timed_out") is not False or any(memory.get(k) != [] for k in ("errors", "survivors_at_drain_deadline", "cleanup_remaining")):
        raise ValueError("memory sampler execution or cleanup failed")
    for name in ("argv", "platform", "interval_ms", "timeout_seconds", "drain_seconds",
                 "browser_executable_allowlist", "required_browser_executables", "exclusive_executable_root"):
        if name not in contract or name not in memory or memory[name] != contract[name]:
            raise ValueError(f"memory contract mismatch: {name}")
    if contract["platform"] != "linux":
        raise ValueError("memory admission requires the declared Linux lane")
    estimates, intervals = memory.get("estimates"), memory.get("retained_intervals")
    if not isinstance(estimates, list) or len(estimates) != 1 or not isinstance(intervals, list) or len(intervals) != 1:
        raise ValueError("memory requires one estimate and retained interval")
    if not isinstance(execution_id, str) or not execution_id or any(not isinstance(value, dict) or value.get("execution_id") != execution_id for value in (estimates[0], intervals[0])):
        raise ValueError("memory execution identity mismatch")
    metrics = estimates[0].get("metrics")
    if not isinstance(metrics, dict):
        raise ValueError("memory metrics missing")
    for name in ("tree_rss_bytes", "tree_pss_bytes", "known_browser_rss_bytes", "known_browser_pss_bytes"):
        metric = metrics.get(name)
        if not isinstance(metric, dict):
            raise ValueError(f"memory metric missing: {name}")
        peak, retained, count = (metric.get(k) for k in ("sampled_peak", "retained_median", "retained_sample_count"))
        if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in (peak, retained)):
            raise ValueError(f"memory metric unavailable or invalid: {name}")
        if type(count) is not int or count < 10 or retained > peak:
            raise ValueError(f"memory retained samples invalid: {name}")


def verify_memory(path, plan):
    if (path/"memory/native-launch.json").exists() or (path/"memory/launch-binding.json").exists():
        raise ValueError("cgroup proposal cannot qualify legacy memory")
    if (path / "memory/diagnostics.jsonl").exists():
        raise ValueError("diagnostic evidence cannot qualify memory")
    retained = list(path.glob("results/*/retained-interval.json"))
    if len(retained) != 1:
        raise ValueError("memory requires exactly one browser retained receipt")
    execution_id = json.loads(retained[0].read_text()).get("execution_id")
    result = json.loads((path / "memory/result.json").read_text())
    validate_memory(result, execution_id, plan.get("memory_contract", {}))
    source = Path(__file__).with_name("process_memory_sampler.py")
    code = source.read_bytes()
    if hashlib.sha256(code).hexdigest() != plan.get("analysis_sha256", {}).get("sampler"):
        raise ValueError("analysis sampler identity mismatch")
    # Execute the checked bytes, even if the path changes after this read.
    namespace = {"__name__": "qualification_memory_sampler", "__file__": str(source)}
    exec(compile(code, str(source), "exec"), namespace)
    namespace["verify_raw_memory"](path / "memory", result)


def verify_cgroup_proposal_memory(path, plan):
    """Verify a proposal receipt separately; it cannot produce measurement.json."""
    contract = plan.get("memory_contract", {})
    if contract.get("memory_method") != "linux-cgroup-v2-charge-v1" or contract.get("methodology_accepted") is not False:
        raise ValueError("cgroup proposal contract mismatch")
    directory = Path(path)/"memory"
    if (Path(path)/"measurement.json").exists() or (Path(path)/"pairs.jsonl").exists():
        raise ValueError("cgroup proposal cannot contain campaign admission artifacts")
    result = json.loads((directory/"result.json").read_text())
    root = Path(__file__).parent
    checked = {}
    for role, name in (("verifier", "qualification_pairs.py"), ("cgroup", "linux_cgroup_memory.py"), ("sampler", "process_memory_sampler.py"),
                       ("launcher_source", "linux_cgroup_launcher.c")):
        code = (root/name).read_bytes()
        if hashlib.sha256(code).hexdigest() != plan.get("analysis_sha256", {}).get(role):
            raise ValueError(f"cgroup {role} source identity mismatch")
        checked[role] = code
    if result.get("launch_binding", {}).get("launcher_sha256") != plan.get("analysis_sha256", {}).get("launcher"):
        raise ValueError("cgroup native launcher identity mismatch")
    binding = result.get("launch_binding", {})
    if (any(binding.get(k) != contract.get(k) for k in ("command", "environment"))
        or result.get("cgroup_controller") != contract.get("controller")
        or binding.get("launcher") != contract.get("launcher")
        or {k:result.get(k) for k in CGROUP_RUN_FIELDS} != contract.get("run")):
        raise ValueError("cgroup launch/controller differs from frozen proposal")
    sampler = {"__name__":"qualification_checked_sampler", "__file__":str(root/"process_memory_sampler.py")}
    exec(compile(checked["sampler"], sampler["__file__"], "exec"), sampler)
    namespace = {"__name__": "qualification_cgroup_proposal", "__file__": str(root/"linux_cgroup_memory.py")}
    exec(compile(checked["cgroup"], namespace["__file__"], "exec"), namespace)
    return namespace["verify_raw_memory"](directory, result, sampler)


def evidence_hashes(root):
    result = {}
    for path in sorted(root.rglob("*")):
        if path == root / "status.json": continue
        if path.is_symlink(): raise ValueError("study evidence cannot contain symlinks")
        if path.is_dir(): continue
        if not path.is_file(): raise ValueError("study evidence must be regular files")
        result[str(path.relative_to(root))] = digest(path)
    return result


def verify_study(root):
    """Read a completed, sealed study without requiring its original machine."""
    root = Path(root)
    status = json.loads((root / "status.json").read_text())
    hashes = evidence_hashes(root)
    if status.get("status") != "collected" or status.get("complete_pairs") != 100:
        raise ValueError("only a completed study can be analyzed")
    if hashes != status.get("evidence_sha256") or hashes.get("manifest.json") != status.get("manifest_sha256"):
        raise ValueError("study evidence seal mismatch")
    plan = json.loads((root / "manifest.json").read_text())
    validate_plan(plan)
    import sys
    for role, path in (("python", sys.executable), ("verifier", __file__), ("sampler", Path(__file__).with_name("process_memory_sampler.py"))):
        if digest(path) != plan["analysis_sha256"][role]:
            raise ValueError(f"analysis {role} identity mismatch")
    schedule = json.loads((root / "schedule.json").read_text())
    if plan["pair_count"] != 100 or schedule != pair_schedule(plan["order_seed"]):
        raise ValueError("study schedule differs from frozen seed")
    for name in ["runtime-before.json", "runtime-after.json"]:
        if not plan.get("runtime") or json.loads((root / name).read_text()) != plan["runtime"]:
            raise ValueError("runtime verification is missing or changed")
    pairs = [json.loads(line) for line in (root / "pairs.jsonl").read_text().splitlines()]
    expected_dirs = {f"pair-{i:03d}-{arm}" for i in range(100) for arm in ("total-off", "total-on")}
    expected_dirs.add("corroboration")
    if {p.name for p in root.iterdir() if p.is_dir()} != expected_dirs or len(pairs) != 100:
        raise ValueError("study must contain exactly 100 pairs and one corroboration")
    for index, pair in enumerate(pairs):
        if pair["pair"] != index or pair["order"] != schedule[index]:
            raise ValueError("journal order differs from frozen schedule")
        for arm in schedule[index]:
            path = root / f"pair-{index:03d}-{arm}"
            measured = read_public_result(path, arm)
            if measured != pair["observations"][arm] or measured != json.loads((path / "measurement.json").read_text()):
                raise ValueError("journal disagrees with public timing receipt")
    for name in sorted(expected_dirs):
        path = root / name
        guard = json.loads((path / "guard.json").read_text())
        arm = "corroboration" if name == "corroboration" else name.split("-", 2)[2]
        original = Path(status["root"]) / name
        spec = plan["commands"][arm]
        argv = [v.replace("{run}", str(original)).replace("{label}", original.name) for v in spec["argv"]]
        command = {"argv": argv, "cwd": plan["cwd"], "env": observation_environment(spec, original)}
        if json.loads((path / "command.json").read_text()) != command:
            raise ValueError("command receipt differs from frozen plan")
        verify_guard(plan, guard, argv)
        if arm == "total-on": verify_memory(path, plan)
        if guard.get("exit_status") != 0 or guard.get("reason") is not None:
            raise ValueError("missing successful guard receipt")
        if json.loads((path / "process-before.json").read_text()) != []:
            raise ValueError("preexisting browser processes invalidate the observation")
        cleanup = json.loads((path / "process-after.json").read_text())
        if cleanup.get("after_grace") != [] or cleanup.get("cleanup_remaining") != []:
            raise ValueError("process cleanup failed")
        if json.loads((path / "loaded-assets.json").read_text()).get("passed") is not True:
            raise ValueError("served asset verification failed")
        if not name.endswith("total-off") and json.loads((path / "full-result.json").read_text()).get("passed") is not True:
            raise ValueError("full-result corroboration failed")
    if evidence_hashes(root) != hashes:
        raise ValueError("study evidence changed during verification")
    # Return the parsed verified journal to Node; it must not reread mutable files.
    return {"pairs": pairs, "binding": {
        **{key: plan[key] for key in ("environment", "cell", "cache_state", "pair_count", "order_seed")},
        "status": status["status"], "manifest_sha256": hashes["manifest.json"],
        "schedule_sha256": hashes["schedule.json"], "pairs_sha256": hashes["pairs.jsonl"],
        "status_sha256": digest(root / "status.json"),
        "corroboration_sha256": {k: v for k, v in hashes.items() if k.startswith("corroboration/")},
    }}


def verify_guard(plan, guard, argv):
    import datetime
    if argv[:4] != [plan["python"], "-E", "-s", "-B"]:
        raise ValueError("guard must use the isolated pinned Python")
    if guard.get("class") != "browser" or guard.get("cwd") != plan["cwd"] or guard.get("argv") != argv[8:] or guard.get("hard_deadline_epoch") != datetime.datetime.fromisoformat(plan["deadline_utc"]).timestamp():
        raise ValueError("guard receipt does not match the frozen command and deadline")


def process_inventory(markers):
    """Linux-only lane: identify relevant processes outside the timing boundary."""
    import os
    if not markers or not Path("/proc/self/stat").is_file():
        raise ValueError("Linux process markers and /proc are required")
    result = []
    for path in Path("/proc").iterdir():
        if not path.name.isdigit() or int(path.name) == os.getpid(): continue
        try:
            args = [v.decode(errors="replace") for v in (path / "cmdline").read_bytes().split(b"\0") if v]
            if not any(marker in arg for marker in markers for arg in args): continue
            stat = (path / "stat").read_text().rsplit(")", 1)[1].split()
            result.append({"pid": int(path.name), "start_time": stat[19],
                           "exe": str((path / "exe").readlink()), "argv": args})
        except (FileNotFoundError, ProcessLookupError):
            continue
    return sorted(result, key=lambda row: row["pid"])


def cleanup_processes(owned, markers):
    import os, signal, time
    identities = {(p["pid"], p["start_time"]) for p in owned}
    for sig in (signal.SIGTERM, signal.SIGKILL):
        current = [p for p in process_inventory(markers) if (p["pid"], p["start_time"]) in identities]
        for proc in current:
            fd = None
            try:
                fd = os.pidfd_open(proc["pid"])
                stat = Path(f"/proc/{proc['pid']}/stat").read_text().rsplit(")", 1)[1].split()
                if stat[19] == proc["start_time"]: signal.pidfd_send_signal(fd, sig)
            except (FileNotFoundError, ProcessLookupError): pass
            finally:
                if fd is not None: os.close(fd)
        deadline = time.monotonic() + 2
        while current and time.monotonic() < deadline:
            time.sleep(.05)
            current = [p for p in process_inventory(markers) if (p["pid"], p["start_time"]) in identities]
    return current


def run_observation(plan, path, arm):
    import datetime
    import subprocess
    import time
    from check_loaded_assets import check_assets
    verify_identities(plan)
    deadline = datetime.datetime.fromisoformat(plan["deadline_utc"]).timestamp()
    if time.time() + 300 >= deadline:
        raise ValueError("insufficient session time for a bounded observation")
    path = Path(path); path.mkdir(exist_ok=False)
    spec = plan["commands"][arm]
    replace = lambda text: text.replace("{run}", str(path)).replace("{label}", path.name)
    argv = [replace(value) for value in spec["argv"]]
    env = observation_environment(spec, path)
    python = plan["python"]
    if not Path(python).is_absolute() or argv[0] != python or env.get("AXON_QUALIFY_PYTHON") != python:
        raise ValueError("every study arm must invoke its pinned absolute Python")
    if env.get("AXON_QUALIFY_OUTPUT") != str(path / "results") or env.get("AXON_QUALIFY_HTTP_RECEIPTS") != str(path / "http.jsonl"):
        raise ValueError("each observation must own its output and HTTP receipt")
    expected = {"AXON_QUALIFY_CAPTURE_IPC": "0" if arm == "total-off" else "1", "AXON_QUALIFY_PROBE": "1" if arm == "total-on" else "0"}
    if any(env.get(k) != v for k, v in expected.items()):
        raise ValueError("incorrect instrumentation arm")
    if arm == "capture-only" and any(k in env for k in ("AXON_QUALIFICATION_MARKERS", "AXON_QUALIFICATION_ACKS")):
        raise ValueError("capture-only forbids sampler channels")
    if arm == "corroboration":
        if "AXON_QUALIFY_OVERHEAD_MODE" in env: raise ValueError("corroboration is unmeasured")
    elif env.get("AXON_QUALIFY_OVERHEAD_MODE") != arm:
        raise ValueError("overhead mode mismatch")
    (path / "command.json").write_text(json.dumps({"argv": argv, "env": env, "cwd": plan["cwd"]}, indent=2))
    before = process_inventory(plan["process_markers"])
    (path / "process-before.json").write_text(json.dumps(before, indent=2))
    if before: raise ValueError("preexisting browser or harness process")
    after = []
    try:
        with (path / "launcher.log").open("x") as log:
            proc = subprocess.Popen(argv, cwd=plan["cwd"], env=env, stdout=log, stderr=subprocess.STDOUT)
            try:
                proc.wait()
            except BaseException:
                proc.terminate()
                try: proc.wait(timeout=10)
                except subprocess.TimeoutExpired: proc.kill(); proc.wait()
                raise
    finally:
        guard_path = Path(replace(plan["guard_receipt"]))
        for source, name in ((guard_path, "guard.json"), (guard_path.parent / "output.log", "guard-output.log")):
            if source.is_file(): (path / name).write_bytes(source.read_bytes())
        deadline = time.monotonic() + 1
        after = process_inventory(plan["process_markers"])
        while after and time.monotonic() < deadline:
            time.sleep(.05)
            after = process_inventory(plan["process_markers"])
        remaining = cleanup_processes(after, plan["process_markers"]) if after else []
        (path / "process-after.json").write_text(json.dumps({"after_grace": after, "cleanup_remaining": remaining}, indent=2))
    if proc.returncode != 0:
        raise RuntimeError(f"{arm} failed with exit {proc.returncode}; no retry")
    if after: raise ValueError("owned process survived command completion")
    guard = json.loads((path / "guard.json").read_text())
    if guard.get("exit_status") != 0 or guard.get("reason") is not None:
        raise ValueError("guard did not confirm success and cleanup")
    verify_guard(plan, guard, argv)
    artifact_arm = "total-on" if arm == "total-on" else "total-off"
    manifest = json.loads(Path(plan["asset_manifests"][artifact_arm]).read_text())
    asset_result = check_assets(manifest, [json.loads(line) for line in (path / "http.jsonl").read_text().splitlines()])
    (path / "loaded-assets.json").write_text(json.dumps(asset_result, indent=2))
    if arm != "total-off":
        from check_browser_query_capture import check_capture
        captures = list(path.glob("results/*/query-capture.json"))
        if len(captures) != 1: raise ValueError("exactly one complete IPC capture required")
        capture = json.loads(captures[0].read_text())
        terminals = [frame for frame in capture["frames"] if "success" in frame["message"]]
        if len(terminals) != 1: raise ValueError("exactly one success terminal required")
        frame = terminals[0]
        checked = check_capture(capture, Path(plan["oracle_ipc"]).read_bytes(), plan["oracle_sha256"], frame["worker"], frame["message"]["success"]["request_id"])
        (path / "full-result.json").write_text(json.dumps(checked, indent=2))
    if arm == "total-on":
        verify_memory(path, plan)
    verify_identities(plan)
    result = {} if arm == "corroboration" else read_public_result(path, arm)
    (path / "measurement.json").write_text(json.dumps(result, indent=2))
    return result


def main():
    import argparse
    import sys
    if len(sys.argv) == 3 and sys.argv[1] == "--verify-study":
        print(json.dumps(verify_study(Path(sys.argv[2]))))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    plan = json.loads(args.manifest.read_text())
    validate_plan(plan)
    if args.output.exists(): raise FileExistsError(args.output)
    verify_identities(plan)
    collect(plan, args.output)


if __name__ == "__main__":
    main()
