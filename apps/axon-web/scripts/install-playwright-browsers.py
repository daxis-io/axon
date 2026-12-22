#!/usr/bin/env python3
"""Install Playwright system dependencies once, then retry only the browser downloads.

`playwright install-deps` runs apt through sudo. An unprivileged timeout cannot stop that apt,
and a retry then fails on the dpkg lock it still holds. So it runs exactly once, and a failure or
missed deadline ends setup without signalling it.

Downloads are unprivileged. Each attempt gets its own process group, the only thing this script
signals. Its ID is the leader's PID, which the kernel cannot reuse while the leader is unreaped, so
every signal is sent before the leader is reaped. If the group is not then seen to be gone, setup
fails instead of overlapping a retry.
"""

import argparse
import contextlib
import os
import signal
import subprocess
import sys
import time

BROWSERS = ["chromium", "firefox", "webkit"]
DOWNLOAD_ATTEMPTS = 3


def wait_for_exit(pid, timeout):
    """Return how a child exited, leaving it unreaped so its PID stays reserved; None if it has not."""
    deadline = time.monotonic() + timeout
    while True:
        result = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
        if result is not None or time.monotonic() >= deadline:
            return result
        time.sleep(0.05)


def signal_group(group, signum):
    # release() verifies the outcome, so an undeliverable signal is not an error here.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(group, signum)


def group_is_gone(group):
    """Check for the group with signal 0, which delivers nothing.

    After the leader is reaped the ID may be reused, so only its absence is conclusive. A match may
    be a live member, an exited member its parent has not reaped, or an unrelated new group.
    """
    try:
        os.killpg(group, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        pass
    return False


def release(process, stop_timeout):
    """Stop an attempt whose leader is unreaped; report whether its group is known to be gone."""
    group = process.pid
    signal_group(group, signal.SIGTERM)
    wait_for_exit(group, stop_timeout)
    signal_group(group, signal.SIGKILL)
    deadline = time.monotonic() + stop_timeout
    if wait_for_exit(group, stop_timeout) is None:
        return False
    process.wait()  # Reaps the leader. Nothing may be delivered to this group ID from here on.
    while not group_is_gone(group):
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.05)
    return True


def main():
    # Defaults total 1080 + 3 * (120 + 2 * 10) = 1500 seconds, inside the 26-minute CI step.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--playwright", default="node_modules/.bin/playwright")
    parser.add_argument("--deps-timeout", type=float, default=1080)
    parser.add_argument("--download-timeout", type=float, default=120)
    parser.add_argument("--stop-timeout", type=float, default=10)
    options = parser.parse_args()

    dependencies = subprocess.Popen([options.playwright, "install-deps", *BROWSERS])
    try:
        code = dependencies.wait(options.deps_timeout)
    except subprocess.TimeoutExpired:
        return f"playwright install-deps missed its {options.deps_timeout:g}s deadline; not retrying"
    if code != 0:
        return f"playwright install-deps failed with exit code {code}; not retrying"

    for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
        download = subprocess.Popen(
            [options.playwright, "install", *BROWSERS], start_new_session=True
        )
        result = wait_for_exit(download.pid, options.download_timeout)
        if result is None:
            outcome = f"missed its {options.download_timeout:g}s deadline"
        elif result.si_code == os.CLD_EXITED:
            if result.si_status == 0:
                download.wait()
                return 0
            outcome = f"failed with exit code {result.si_status}"
        else:
            outcome = f"was killed by signal {result.si_status}"
        print(f"playwright download attempt {attempt} {outcome}", file=sys.stderr, flush=True)
        if not release(download, options.stop_timeout):
            return f"playwright download attempt {attempt} was not released; not retrying"
    return f"playwright downloads failed after {DOWNLOAD_ATTEMPTS} attempts"


if __name__ == "__main__":
    sys.exit(main())
