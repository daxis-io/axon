import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from textwrap import dedent
import unittest
from unittest.mock import Mock, patch

from noble_profile import CA_SHA256, ELF, identities, native_args, native_error_codes, verify_ca, verify_self_check, write_resources


HERE = Path(__file__).resolve().parent


class TestProfile(unittest.TestCase):
    def test_no_host_elf_or_scratch_arguments(self):
        command = native_args(Path("/image"), ["executor", "1", "ax-e1", "2", "3", "4",
                                                 "/host/scratch", "/host/bindings.json"])
        self.assertEqual(command[:3], ["/usr/sbin/chroot", "/image", "/usr/bin/setpriv"])
        self.assertEqual(command[-9:], [ELF, "executor", "1", "ax-e1", "2", "3", "4",
                                       "/tmp/executor", "/mnt/bindings.json"])
        self.assertNotIn("/host/scratch", command)
        second = native_args(Path("/image"), ["executor", "1", "ax-e2", "5", "6", "7",
                                                "/host/scratch", "/host/bindings.json"])
        self.assertEqual(second[-2:], ["/tmp/executor-ax-e2", "/mnt/bindings.json"])
        self.assertIn('mkdir -m 0700 -- "${8}"', second[second.index("-euc") + 1])
        with self.assertRaises(AssertionError):
            native_args(Path("/image"), ["arbitrary"])

    def test_ca_pin_rejects_changed_bytes(self):
        pem = HERE / "ca.pem"
        self.assertEqual(verify_ca(pem), CA_SHA256)
        with TemporaryDirectory() as tmp:
            changed = Path(tmp) / "ca.pem"
            changed.write_bytes(pem.read_bytes() + b"\n")
            with self.assertRaisesRegex(ValueError, "^CA_PIN_MISMATCH$"):
                verify_ca(changed)

    def test_native_write_checks_fail_independently(self):
        command = native_args(Path("/image"), ["self-check"])
        body = command[command.index("-euc") + 1]
        checks = body[body.index("if test -w /"):body.index('test "$2" != executor')]
        mock_test = 'test() { [[ "$2" == "$WRITABLE" || ( "$2" == /tmp && "$WRITABLE" != missing_tmp ) ]]; }\n'
        for writable in ("none", "/", "/mnt/bindings.json", "/mnt/ca.pem", "missing_tmp"):
            with self.subTest(writable=writable):
                run = subprocess.run(
                    ["bash", "-euc", mock_test + checks],
                    env=dict(os.environ, WRITABLE=writable), check=False,
                )
                self.assertEqual(run.returncode, int(writable != "none"))

    def test_all_roles_must_attest_the_root_from_the_image_receipt(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            st = root.stat()
            key = f"{st.st_dev}:{st.st_ino}"
            for file, role in (("self_check", "self-check"), ("scheduler", "scheduler"),
                               ("executor", "executor"), ("query", "client")):
                (root / (file + ".log")).write_text(f"noble_native {key} {role}\n")
            self.assertEqual(len(identities(key, root)), 4)
            (root / "executor-ax-e1.log").write_text(f"noble_native {key} executor\n")
            (root / "executor-ax-e2.log").write_text(f"noble_native {key} executor\n")
            peers = ("executor-ax-e1", "executor-ax-e2")
            self.assertEqual(len(identities(key, root, peers)), 5)
            (root / "executor-ax-e2.log").write_text("noble_native 0:0 executor\n")
            with self.assertRaises(AssertionError):
                identities(key, root, peers)
            with self.assertRaises(AssertionError):
                identities("0:0", root)
            (root / "query.log").write_text("noble_native 0:0 client\n")
            with self.assertRaises(AssertionError):
                identities(key, root)

    def test_self_check_requires_the_pinned_output(self):
        pinned = HERE.parent / "ballista-noble-loader/self-check.json"
        with TemporaryDirectory() as tmp:
            log = Path(tmp) / "self_check.log"
            log.write_text("noble_native 0:1 self-check\n" + pinned.read_text())
            verify_self_check(log)
            log.write_text("noble_native 0:1 self-check\n{}\n")
            with self.assertRaisesRegex(AssertionError, "SELF_CHECK_MISMATCH"):
                verify_self_check(log)

    def test_native_diagnostics_export_only_allowlisted_codes(self):
        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            (work / "executor.log").write_text("No CA certificates were loaded from the system\nsecret\n")
            (work / "scheduler.log").write_text("unknown error\n")
            self.assertEqual(native_error_codes(work), {"executor": ["NO_SYSTEM_CA_ROOTS"]})

    def test_failed_noble_join_retains_worker_events_and_relay_refusal(self):
        with patch.object(sys, "path", [str(HERE.parent / "ballista-width-one-bridge"), *sys.path]):
            import join

        worker_event = {"event": "closed"}
        refusal = {"event": "refused", "code": "hold_timeout"}
        stopped = Mock(returncode=0, stdout=[json.dumps(worker_event)])
        stopped.poll.return_value = 0

        with TemporaryDirectory() as tmp:
            work = Path(tmp)

            def fail_wait(_):
                (work / "relay.log").write_text(json.dumps(refusal) + '\n{"event":')
                raise TimeoutError

            with (patch.object(join.os, "chown"), patch.object(join.resource, "setrlimit"),
                  patch.object(join.signal, "signal"), patch.object(join.subprocess, "Popen", return_value=stopped),
                  patch("noble_profile.verify_self_check"), patch.object(join, "wait_for", side_effect=fail_wait)):
                self.assertTrue(join.main(work, work, "head", noble_root=work, sidecar_uid=1, sidecar_gid=1))

            receipt = json.loads((work / "joined.json").read_text())
            self.assertFalse(receipt["query_gates_passed"])
            self.assertNotIn("result", receipt)
            self.assertEqual([event["event"] for event in receipt["worker_events"]], ["closed"])
            self.assertEqual(receipt["relay_events"], [refusal])

    def test_width_two_failure_receipts_keep_only_computed_evidence(self):
        for query_timeout in (True, False):
            with self.subTest(query_timeout=query_timeout):
                self._check_width_two_drain_failure(query_timeout)

    def _check_width_two_drain_failure(self, query_timeout):
        with patch.object(sys, "path", [str(HERE.parent / "ballista-width-one-bridge"), *sys.path]):
            import join

        with TemporaryDirectory() as tmp:
            work = Path(tmp)
            roles = {}
            stamp = join.clock()
            checkpoint = vars(stamp)
            ready = [{"event": "ready", "url": f"http://127.0.0.1:31{i}/scan"} for i in (1, 2)]
            relay = [{"event": "relay_ready", "port": 410 + i, "checkpoint": checkpoint,
                      "uncertainty_ms": 5} for i in (1, 2)]
            (work / "native-root.json").write_text('{"root_identity":"test"}')
            edges = [{"producer": "ax-e1", "consumer": "ax-e2", "bucket": 0}]

            def popen(args, *, stdout, **kwargs):
                if stdout == subprocess.PIPE:
                    name = args[-1].name.replace("generation", "worker")
                    idx = int(name[-1]) - 1
                    events = [ready[idx]] + ([{"event": "closed"}] if idx == 0 else [])
                    proc = Mock(returncode=None, stdout=[json.dumps(e) for e in events])
                else:
                    name = Path(stdout.name).stem
                    proc = Mock(returncode=0 if name == "self_check" else None)
                    if name == "query":
                        stdout.write(b'{"rows":[]}\n')
                proc.poll.side_effect = lambda: proc.returncode
                proc.wait.return_value = 0

                def stop(sig):
                    if name.startswith("worker"):
                        self.assertEqual(sig, signal.SIGUSR2)
                        self.assertTrue(all((work / f"generation-ax-e{i}/STOP").is_file() for i in (1, 2)))
                    proc.returncode = 0

                proc.send_signal.side_effect = stop
                roles[name] = proc
                return proc

            waits = iter([*ready, True, *relay, True])

            def wait_for(_, timeout=8):
                if timeout == 4:
                    if query_timeout:
                        raise TimeoutError
                    return {"ax-e1": "a" * 64, "ax-e2": "b" * 64}
                return next(waits)

            readlink = os.readlink
            jobs = iter([[], [{"job_id": "Demo"}]])
            with (patch.object(join.os, "chown"), patch.object(join.os, "fchown"),
                  patch.object(join.os, "readlink", side_effect=lambda path, **kw:
                               "namespace" if str(path).startswith("/proc/") else readlink(path, **kw)),
                  patch.object(join.resource, "setrlimit"), patch.object(join.signal, "signal"),
                  patch.object(join.subprocess, "Popen", side_effect=popen),
                  patch("noble_profile.verify_self_check"), patch.object(join, "wait_for", side_effect=wait_for),
                  patch("noble_profile.identities", return_value={}),
                  patch.object(join, "ports", side_effect=[[1], [2, 3, 4, 5]]),
                  patch.object(join, "clock", return_value=stamp),
                  patch.object(join, "api", side_effect=lambda _, route: next(jobs) if route == "/api/jobs" else []),
                  patch.object(join, "verify", return_value={"peer_edges": edges}) as verify):
                self.assertTrue(join.main(work, work, "head", noble_root=work, sidecar_uid=1,
                                          sidecar_gid=1, width=2))

            receipt = json.loads((work / "joined.json").read_text())
            self.assertEqual(receipt["width"], 2)
            self.assertFalse(receipt["query_gates_passed"])
            self.assertNotIn("result", receipt)
            failure = {"phase": "drain", "kind": "worker_close_missing"}
            if query_timeout:
                self.assertNotIn("peer_edges", receipt)
                self.assertEqual(receipt["failures"], [{"phase": "query", "kind": "TimeoutError"}, failure])
                verify.assert_not_called()
            else:
                self.assertEqual(receipt["peer_edges"], edges)
                self.assertEqual(receipt["failures"], [failure])
                verify.assert_called_once()
            for name in ("query", "worker-ax-e1", "worker-ax-e2", "executor-ax-e1", "executor-ax-e2"):
                roles[name].send_signal.assert_called_once()
            self.assertEqual([e["executor"] for e in receipt["worker_events"] if e["event"] == "closed"],
                             ["ax-e1"])

    def test_width_two_drain_uses_shared_deadlines_and_returns_after_failed_reap(self):
        with patch.object(sys, "path", [str(HERE.parent / "ballista-width-one-bridge"), *sys.path]):
            import join

        elapsed = 0
        signals = []

        def wait(timeout):
            nonlocal elapsed
            elapsed += timeout
            raise subprocess.TimeoutExpired("stuck", timeout)

        names = ["executor-ax-e1", "scheduler", "executor-ax-e2", *(f"lane-{i}" for i in range(5))]
        processes = {name: Mock() for name in names}
        for name, proc in processes.items():
            proc.poll.return_value = None
            proc.wait.side_effect = wait
            proc.send_signal.side_effect = lambda _, name=name: signals.append((name, elapsed))
        failures = []
        with patch.object(join.time, "monotonic", side_effect=lambda: elapsed):
            join.drain_parallel(processes, failures)
        self.assertEqual(elapsed, 6)
        self.assertEqual(len(failures), 16)
        self.assertEqual(signals[-1], ("scheduler", 3))
        self.assertEqual(len(signals), len(processes))
        for proc in processes.values():
            proc.send_signal.assert_called_once()
            proc.kill.assert_called_once()

    def test_width_two_records_pid_values_even_if_the_limit_is_wrong(self):
        with TemporaryDirectory() as tmp:
            cg = Path(tmp)
            report = cg / "resources.json"
            (cg / "pids.peak").write_text("122\n")
            for limit in ("max", "128", "256"):
                with self.subTest(limit=limit):
                    (cg / "pids.max").write_text(limit + "\n")
                    if limit == "256":
                        write_resources(report, {}, cg, 2)
                    else:
                        with self.assertRaisesRegex(AssertionError, "PIDS_RECEIPT_LIMIT"):
                            write_resources(report, {}, cg, 2)
                    self.assertEqual(json.loads(report.read_text()),
                                     {"pids_max": int(limit) if limit.isdecimal() else limit, "pids_peak": 122})
            write_resources(report, {"placeholder": 1}, cg, 1)
            self.assertEqual(json.loads(report.read_text()), {"placeholder": 1})

    def test_listener_probe_failure_is_not_an_empty_listener_list(self):
        script = (HERE / "namespace.sh").read_text()
        tail = script[script.index("if ! listeners="):].replace("/usr/bin/ss", "mock_ss")
        for ss, code, marker in (
            ("return 0", 0, "no_remaining_tcp_or_udp_listeners"),
            ("return 42", 1, "listener_probe_failed"),
            ("echo private-listener", 1, "listeners_remain"),
        ):
            with self.subTest(ss=ss):
                run = subprocess.run(["bash", "-euc", f"mock_ss() {{ {ss}; }}\nrc=0\n{tail}"],
                                     capture_output=True, text=True, check=False)
                self.assertEqual((run.returncode, run.stdout.strip()), (code, marker))

    def test_verdict_follows_the_job_even_after_query_gates_pass(self):
        workflow = (HERE.parents[1] / ".github/workflows/ballista-noble-joined.yml").read_text()
        step = workflow.split("- name: Write the authoritative verdict", 1)[1].split("      - name:", 1)[0]
        self.assertIn("GATE_STATUS: ${{ job.status }}", step)
        code = dedent(step.split("run: |\n", 1)[1])
        head, run_id = "a" * 40, "123456"
        for gates, result in (("success", "pass"), ("failure", "fail"), ("cancelled", "fail")):
            with self.subTest(gates=gates), TemporaryDirectory() as tmp:
                report = Path(tmp) / "ballista-noble-joined/report"
                report.mkdir(parents=True)
                (report / "joined.json").write_text('{"query_gates_passed": true}')
                subprocess.run(["bash", "-c", code], check=True,
                               env=dict(os.environ, RUNNER_TEMP=tmp, GATE_STATUS=gates,
                                        GITHUB_SHA=head, GITHUB_RUN_ID=run_id))
                self.assertEqual(json.loads((report / "verdict.json").read_text()),
                                 {"status": result, "head": head, "run_id": run_id})

    def test_finish_fails_if_resources_or_teardown_are_missing(self):
        script = (HERE / "run.sh").read_text()
        finish = script[script.index("finish() {"):script.index('\nsudo -n /usr/bin/install -d')]
        mock = """
            stage=$1 scratch=$2 owned=true entered=true safe=false unit=test.service
            sudo() {
                shift
                case "$1" in
                    /usr/bin/env) [[ "$TEARDOWN" == ok ]] ;;
                    /usr/bin/rm) rm -r -- "$stage" ;;
                    /usr/bin/test) shift; test "$@" ;;
                    /usr/bin/cat) shift; cat "$@" ;;
                    *) return 1 ;;
                esac
            }
        """
        for missing, teardown, code in ((True, "ok", 1), (False, "failed", 1), (False, "ok", 0)):
            with self.subTest(missing=missing, teardown=teardown), TemporaryDirectory() as tmp:
                stage, scratch = Path(tmp) / "stage", Path(tmp) / "scratch"
                (stage / "report").mkdir(parents=True)
                (scratch / "report").mkdir(parents=True)
                for name in ("native-root", "joined", *(() if missing else ("resources",))):
                    (stage / "report" / f"{name}.json").write_text("{}")
                run = subprocess.run(["bash", "-euc", mock + finish, "test", stage, scratch],
                                     env=dict(os.environ, TEARDOWN=teardown), check=False)
                self.assertEqual(run.returncode, code)


if __name__ == "__main__":
    unittest.main(verbosity=2)
