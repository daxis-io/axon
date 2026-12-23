"""Reap the local Wrangler bridge when its operator-owned pipe closes."""

import os
import select
import signal
import subprocess
import sys


def guard(fd, argv):
    child = subprocess.Popen(argv, start_new_session=True, stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        while child.poll() is None:
            if select.select([fd], [], [], 0.25)[0] and not os.read(fd, 1):
                break
    finally:
        os.close(fd)
        if child.poll() is None:
            try:
                os.killpg(child.pid, signal.SIGTERM)
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait(timeout=4)
            except ProcessLookupError:
                child.wait(timeout=4)


if __name__ == "__main__":
    guard(int(sys.argv[1]), sys.argv[2:])
