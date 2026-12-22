"""Subprocess harness. It uses the real detach, pipe, acknowledge and cutoff loop."""

import argparse
from pathlib import Path
import sys
import time

import offline_test  # noqa: F401 - install the audit hook in both processes
from model import Journal, Plan, digest, read_json, write_private
from run import Attempt
from watch import launch, read_pipe, wait_until


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("role")
    parser.add_argument("scratch", type=Path)
    parser.add_argument("--pipe-fd", type=int)
    args = parser.parse_args()
    if args.role == "main":
        pid = launch([sys.executable, "-B", __file__, "detached", str(args.scratch)],
                     {"deadline": time.time() + 1.0}, cwd=args.scratch)
        print(f"ready {pid}", flush=True)
        time.sleep(10)
    else:
        packet = read_pipe(args.pipe_fd, validate=False)
        print("armed", flush=True)
        plan = Plan(args.scratch / "manifest.json")
        journal = Journal(args.scratch / "state", plan)

        class PersistentProvider:
            path = args.scratch / "resources.json"

            def identity(self, kind, name):
                return read_json(self.path).get(kind + ":" + name)

            def create(self, kind, name, payload):
                data = read_json(self.path)
                data[kind + ":" + name] = digest(payload)
                write_private(self.path, data)

            def delete(self, kind, name, identity):
                data = read_json(self.path)
                assert data.pop(kind + ":" + name) == identity
                write_private(self.path, data)

            def instances(self, app_id):
                return []

        attempt = Attempt(plan, journal, PersistentProvider())
        wait_until(packet["deadline"], lambda: attempt.cleanup(cutoff=True))


if __name__ == "__main__":
    main()
