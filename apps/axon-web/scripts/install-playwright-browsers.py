#!/usr/bin/env python3
"""Install Playwright system dependencies once, then retry only the browser downloads.

`playwright install-deps` runs apt through sudo. An unprivileged timeout cannot stop that apt,
and a retry then fails on the dpkg lock it still holds. So it runs exactly once, and a failure or
missed deadline ends setup without signalling it.

Downloads are unprivileged. Each attempt gets its own process group, the only thing this script
signals. If that group does not empty in time, setup fails instead of overlapping a retry.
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


def group_exists(group):
    try:
        os.killpg(group, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        pass  # A member we may not signal is still a member.
    return True


def signal_group(group, signum):
    # release() decides from group_exists(), so an undeliverable signal is not an error here.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(group, signum)


def release(process, stop_timeout):
    """Stop what is left of an attempt's process group; report whether the group is gone."""
    group = process.pid
    if group_exists(group):
        signal_group(group, signal.SIGTERM)
        with contextlib.suppress(subprocess.TimeoutExpired):
            process.wait(stop_timeout)
    if group_exists(group):
        signal_group(group, signal.SIGKILL)
    deadline = time.monotonic() + stop_timeout
    while process.poll() is None or group_exists(group):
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
        try:
            code = download.wait(options.download_timeout)
            if code == 0:
                return 0
            outcome = f"failed with exit code {code}"
        except subprocess.TimeoutExpired:
            outcome = f"missed its {options.download_timeout:g}s deadline"
        print(f"playwright download attempt {attempt} {outcome}", file=sys.stderr, flush=True)
        if not release(download, options.stop_timeout):
            return f"playwright download attempt {attempt} was not released; not retrying"
    return f"playwright downloads failed after {DOWNLOAD_ATTEMPTS} attempts"


if __name__ == "__main__":
    sys.exit(main())
