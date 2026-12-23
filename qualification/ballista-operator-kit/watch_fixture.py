"""Subprocess harness. It uses the real detach, pipe, acknowledge and cutoff loop."""

import argparse
from pathlib import Path
import sys
import time
from unittest.mock import Mock, patch

import offline_test  # noqa: F401 - install the audit hook in both processes
from kit import cutoff
from model import Journal, Plan, Refused, digest, read_json, write_private
from watch import launch


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role")
    parser.add_argument("scratch", type=Path)
    parser.add_argument("--pipe-fd", type=int)
    args = parser.parse_args()
    manifest = args.scratch / "manifest.json"
    plan = Plan(manifest)
    journal = Journal(args.scratch / "state", plan)
    if args.role == "main":
        deadline = time.time() + 1
        journal.event("cutoff_armed", attempt={"cutoff": deadline})
        credentials = {"api_token": "synthetic-account-token", "registry_pull": "synthetic-registry-password"}
        pid = launch([sys.executable, "-B", __file__, "detached", str(args.scratch)],
                     {"cutoff": deadline, "credentials": credentials}, cwd=args.scratch)
        print(f"ready {pid}", flush=True)
        time.sleep(10)
        return

    class PersistentProvider:
        path = args.scratch / "resources.json"

        def check_network(self):
            if not (args.scratch / "alert.json").exists():
                raise Refused("network down at cutoff")

        def identity(self, kind, name):
            self.check_network()
            return read_json(self.path).get(kind + ":" + name)

        def owned_identity(self, kind, name, identity):
            return self.identity(kind, name)

        def create(self, kind, name, payload):
            data = read_json(self.path)
            data[kind + ":" + name] = digest(payload)
            write_private(self.path, data)

        def delete(self, kind, name, identity):
            data = read_json(self.path)
            assert data.pop(kind + ":" + name) == identity
            write_private(self.path, data)

        def instances(self, app_id):
            self.check_network()
            return []

    args.manifest = manifest
    args.approval = args.scratch / "approval.json"
    args.state = journal.dir
    def notice(message, _dialog, *, fallback, replace=False):
        path = "final-alert.json" if replace else "alert.json"
        write_private(args.scratch / path, {"text": message})

    with patch("kit.Cloud", return_value=PersistentProvider()), \
         patch("kit.prevent_sleep", return_value=Mock(poll=lambda: 0)), \
         patch("kit.mac_alert", side_effect=notice):
        raise SystemExit(cutoff(args, plan))


if __name__ == "__main__":
    main()
