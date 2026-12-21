"""No execution of the binary, sandbox, or Linux mounts in these tests."""
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import unittest
from unittest import mock
import urllib.error

import pins
import prepare
from rootfs import inventory

HERE = Path(__file__).resolve().parent


def member(name, kind=tarfile.REGTYPE, target=""):
    m = tarfile.TarInfo(name)
    m.type = kind
    m.linkname = target
    return m


class Offline(unittest.TestCase):
    def test_activation_exact_only(self):
        a = "a" * 40
        event = {"inputs": {"reviewed_sha": a}}
        env = {"GITHUB_REPOSITORY": pins.REPO, "GITHUB_EVENT_NAME": "workflow_dispatch",
               "GITHUB_REF": "refs/heads/main", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_SHA": a}
        prepare.review(event, a, a, env)
        for bad in ("b" * 40, a.upper(), a[:7], ""):
            with self.assertRaisesRegex(ValueError, "WRONG_REVIEW_SHA"):
                prepare.review({"inputs": {"reviewed_sha": bad}}, a, a, env)
        with self.assertRaisesRegex(ValueError, "WRONG_CHECKOUT"):
            prepare.review(event, a, "b" * 40, env)
        for key, bad, code in (
            ("GITHUB_REPOSITORY", "fork/axon", "WRONG_DISPATCH"),
            ("GITHUB_EVENT_NAME", "pull_request", "WRONG_DISPATCH"),
            ("GITHUB_REF", "refs/heads/other", "WRONG_DISPATCH"),
            ("GITHUB_RUN_ATTEMPT", "2", "RUN_ATTEMPT"),
            ("GITHUB_SHA", "b" * 40, "WRONG_CHECKOUT"),
        ):
            with self.assertRaisesRegex(ValueError, code):
                prepare.review(event, a, a, dict(env, **{key: bad}))

    def test_safe_inventory_controls(self):
        mdir = member("usr", tarfile.DIRTYPE)
        reg = member("usr/file")
        hard = member("usr/alias", tarfile.LNKTYPE, "usr/file")
        sym = member("ref", tarfile.SYMTYPE, "/usr/file")
        self.assertEqual(set(inventory([mdir, reg, hard, sym], pinned=False)),
                         {"usr", "usr/file", "usr/alias", "ref"})
        cases = [
            ([member("../escape")], "MEMBER_PATH"), ([member("/escape")], "MEMBER_PATH"),
            ([member("a"), member("./a")], "MEMBER_DUP"), ([member("a/.wh.rm")], "MEMBER_DUP"),
            ([member("device", tarfile.CHRTYPE)], "MEMBER_TYPE"),
            ([member("f", tarfile.SYMTYPE, "../outside")], "SYMLINK_ESCAPE"),
            ([sym, member("ref/f")], "MEMBER_ANCESTOR"),
            ([member("a", tarfile.LNKTYPE, "../escape")], "MEMBER_PATH"),
            ([sym, member("a", tarfile.LNKTYPE, "ref")], "HARDLINK_TARGET"),
        ]
        for archive, match in cases:
            with self.assertRaisesRegex(ValueError, match):
                inventory(archive, pinned=False)
        special = member("ordinary")
        special.pax_headers = {"path": "different"}
        with self.assertRaisesRegex(ValueError, "MEMBER_TYPE"):
            inventory([special], pinned=False)

    def test_size_digest_and_existing_dest(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d)
            with self.assertRaisesRegex(ValueError, "BODY_LIMIT"):
                prepare.stream(io.BytesIO(b"AB"), p / "one", 1, 1)
            self.assertEqual((p / "one").stat().st_size, 0)
            with self.assertRaisesRegex(ValueError, "WRONG_DIGEST"):
                prepare.stream(io.BytesIO(b"A"), p / "two", 1, 1, "0" * 64)
            with self.assertRaises(FileExistsError):
                prepare.stream(io.BytesIO(b"A"), p / "two", 1, 1)

    def test_loader_stdout_controls_without_elf(self):
        guest = (HERE / "smoke-guest.sh").read_text()
        parser = re.search(r"(?ms)^loader_list_ok\(\) \{.*?^\}(?=\nprintf)", guest)[0]
        output = ("linux-vdso.so.1 (0x1)\nlibc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x2)\n"
                  "libm.so.6 => /usr/lib/x86_64-linux-gnu/libm.so.6 (0x3)\n"
                  "libgcc_s.so.1 => /lib/x86_64-linux-gnu/libgcc_s.so.1 (0x4)\n"
                  "/lib64/ld-linux-x86-64.so.2 (0x5)\n")

        def check(data):
            return subprocess.run(["/bin/bash", "-c", parser + "\nloader_list_ok"],
                                  input=data, text=True, capture_output=True).returncode

        self.assertEqual(check(output), 0)
        for bad in (output.replace("/lib/x86_64-linux-gnu/libc.so.6", "not found"),
                    output.replace("/lib/x86_64-linux-gnu/libc.so.6", "/host/libc.so.6"),
                    output.replace("/lib/x86_64-linux-gnu/libc.so.6", "/lib/x86_64-linux-gnu/extra/libc.so.6"),
                    output + "garbage\n", output.replace("libm.so.6", "libother.so.6"),
                    output + "/lib64/ld-linux-x86-64.so.2 (0x5)\n"):
            self.assertNotEqual(check(bad), 0)

    def test_pinned_recipe_no_credentials_in_runtime(self):
        workflow = (HERE.parent.parent / ".github/workflows/ballista-noble-loader.yml").read_text()
        self.assertIn("workflow_dispatch:", workflow)
        self.assertIn("github.ref == 'refs/heads/main'", workflow)
        self.assertIn("inputs.reviewed_sha == github.sha", workflow)
        self.assertIn("github.run_attempt == '1'", workflow)
        self.assertEqual(workflow.count("PREP_ACTIONS_TOKEN"), 1)
        self.assertNotRegex(workflow, r"pull_request|schedule:|id-token|contents: write|actions: write")
        self.assertEqual(json.loads((HERE / "self-check.json").read_text())["status"], "passed")

    def test_derived_workflow_uses_exact_root_not_host_elf_mount(self):
        import package_image
        workflow = (HERE.parent.parent / ".github/workflows/ballista-noble-derived-smoke.yml").read_text()
        self.assertEqual(workflow.count("${{ github.token }}"), 1)
        self.assertIn("inputs.reviewed_sha == github.sha", workflow)
        self.assertIn("package_image.py assemble", workflow)
        self.assertIn('"$scratch" "$REVIEW_HEAD" image', workflow)
        self.assertEqual(package_image.RUNTIME["User"], "65532:65532")
        self.assertEqual(package_image.RUNTIME["Entrypoint"], ["/opt/axon/bin/axon-ballista-spike"])
        self.assertEqual(package_image.RUNTIME["Cmd"], ["self-check"])
        self.assertIn(package_image.DERIVED[7:], (HERE / "run.sh").read_text())

    def test_exact_unit_from_mixed_case_stage(self):
        import supervise
        stage = "/var/tmp/axon-noble.A1b2C3d4"
        unit = "axon-noble-A1b2C3d4.service"
        lines = (HERE / "run.sh").read_text().splitlines()
        stage_guard = next(x for x in lines if x.startswith('[[ "$stage" =~ '))
        assignment = next(x for x in lines if x.startswith('unit='))
        sh = stage_guard + ' || exit 72\n' + assignment + '\nprintf %s "$unit"'
        valid = subprocess.run(["/bin/bash", "-c", 'stage=$1\n' + sh, "test", stage],
                               text=True, capture_output=True, check=True)
        self.assertEqual(valid.stdout, unit)
        supervise.require_owned_name(Path(stage), unit)
        for foreign in ("axon-noble-a1b2c3d4.service", "axon-noble-X1b2C3d4.service",
                        "axon-noble-A1b2C3d4.scope", "other-A1b2C3d4.service", "axon-noble-xyz.service", None):
            with self.assertRaisesRegex(ValueError, "SUPERVISOR_IDENTITY"):
                supervise.require_owned_name(Path(stage), foreign)
        for bad in ("/tmp/axon-noble.A1b2C3d4", "/var/tmp/axon-noble.A1b2C3d", "/var/tmp/axon-noble.A1_2C3d4"):
            with self.assertRaisesRegex(ValueError, "SUPERVISOR_IDENTITY"):
                supervise.require_owned_name(Path(bad), unit)
            rejected = subprocess.run(["/bin/bash", "-c", 'stage=$1\n' + sh, "test", bad],
                                      text=True, capture_output=True)
            self.assertEqual(rejected.returncode, 72)

    @staticmethod
    def fd_probe():
        guest = (HERE / "smoke-guest.sh").read_text()
        return re.search(r"(?ms)^readonly fd_probe='(.*?)^'", guest)[1]

    def test_fd_observer_exact_clean_extra_and_missing_entries(self):
        with tempfile.TemporaryDirectory() as d:
            fds = Path(d)

            def check():
                return subprocess.run(["/bin/bash", "-c", self.fd_probe(), "fd-observer",
                                       str(os.getpid()), d], capture_output=True).returncode

            for n in ("0", "1", "2"):
                (fds / n).symlink_to("/dev/null")
            self.assertEqual(check(), 0)
            (fds / "7").symlink_to("/dev/null")
            self.assertEqual(check(), 73)
            (fds / "7").unlink()
            (fds / "2").unlink()
            self.assertEqual(check(), 72)

    @unittest.skipUnless(sys.platform == "linux" and Path("/proc/self/fd").is_dir(), "Linux proc required")
    def test_fd_observer_against_real_distinct_target(self):
        # Bash targeted by a child command, with only stdio or a deliberately inherited fd.
        target = r"""if [[ "$2" == extra ]]; then exec 7<&0 || exit 74; [[ -L "/proc/$$/fd/7" ]] || exit 74; fi
status=0
/bin/bash -c "$1" fd-observer "$$" "/proc/$$/fd" || status=$?
exit "$status"
"""
        for argument, want in (("clean", 0), ("extra", 73)):
            result = subprocess.run(["/bin/bash", "-c", target, "fd-target", self.fd_probe(), argument],
                                    stdin=subprocess.DEVNULL, capture_output=True)
            self.assertEqual(result.returncode, want)


    def test_private_netns_and_families_fail_closed(self):
        import errno
        import socket
        import unit
        with mock.patch.object(unit.os, "readlink", return_value="net:[1]"), \
             mock.patch.object(unit.socket, "socket") as make:
            with self.assertRaisesRegex(ValueError, "NET_NAMESPACE_NOT_PRIVATE"):
                unit.namespace_probe("net:[1]")
            make.assert_not_called()
        with mock.patch.object(unit.os, "readlink", return_value="net:[2]"), \
             mock.patch.object(unit.socket, "socket", side_effect=OSError(errno.EAFNOSUPPORT, "blocked")) as make, \
             mock.patch("builtins.print"):
            unit.namespace_probe("net:[1]")
            self.assertEqual(make.call_args_list, [mock.call(socket.AF_INET, socket.SOCK_STREAM),
                                                   mock.call(socket.AF_INET6, socket.SOCK_STREAM)])
        with mock.patch.object(unit.os, "readlink", return_value="net:[2]"), \
             mock.patch.object(unit.socket, "socket"):
            with self.assertRaisesRegex(ValueError, "INET_SOCKET_ALLOWED"):
                unit.namespace_probe("net:[1]")

    def test_teardown_does_not_infer_absence_from_missing_manager(self):
        import supervise
        absent = {"LoadState": "not-found", "ActiveState": "inactive", "MainPID": "0", "ControlGroup": ""}
        running = {"LoadState": "loaded", "ActiveState": "active", "MainPID": "100", "ControlGroup": ""}
        with mock.patch.object(supervise, "status", return_value={}):
            self.assertFalse(supervise.clear("axon-noble-offline-test.service"))
        with mock.patch.object(supervise, "status", side_effect=[running, absent]), \
             mock.patch.object(supervise, "ctl") as stop:
            self.assertTrue(supervise.clear("axon-noble-offline-test.service"))
            stop.assert_called_once_with("stop", "axon-noble-offline-test.service")
        with mock.patch.object(supervise, "status", side_effect=[running, running]), \
             mock.patch.object(supervise, "ctl"):
            self.assertFalse(supervise.clear("axon-noble-offline-test.service"))

    def test_cross_origin_redirect_drops_token(self):
        first = urllib.error.HTTPError("https://api.github.com", 302, "", {"Location":
                     "https://synthetic.blob.core.windows.net/a?short-lived=not-a-credential"}, io.BytesIO())
        with mock.patch.object(prepare.OPENER, "open", side_effect=[first, object()]) as opened:
            prepare.request("https://api.github.com", {"Authorization": "Bearer test"}, prepare.git_host)
            self.assertTrue(opened.call_args_list[0].args[0].has_header("Authorization"))
            self.assertFalse(opened.call_args_list[1].args[0].has_header("Authorization"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
