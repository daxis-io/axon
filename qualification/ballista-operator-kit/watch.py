"""Transport credentials to a detached watchdog by an anonymous pipe."""

import json
import os
import select
import subprocess
import time

from model import LOCKDOWN_ENV, Refused, canonical, require


def launch(command, payload, *, cwd, env=LOCKDOWN_ENV):
    incoming, outgoing = os.pipe()
    try:
        process = subprocess.Popen(
            [*command, "--pipe-fd", str(incoming)], cwd=cwd, env=env,
            start_new_session=True, pass_fds=(incoming,), stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
    except Exception:
        os.close(outgoing)
        raise
    finally:
        os.close(incoming)
    with os.fdopen(outgoing, "wb") as pipe:
        body = canonical(payload)
        require(len(body) <= 8192, "watchdog input exceeded pipe bound")
        pipe.write(body)
    try:
        ready, _, _ = select.select([process.stdout], [], [], 12)
        require(ready and process.stdout.readline(64) == b"armed\n", "detached cutoff failed to acknowledge")
    finally:
        process.stdout.close()
    return process.pid


def wait_until(deadline, action, *, wall=time.time, monotonic=time.monotonic, sleep=time.sleep, cancelled=lambda: False):
    elapsed_cutoff = monotonic() + max(0, deadline - wall())
    while True:
        if cancelled():
            return {"verified": True}
        remaining = min(deadline - wall(), elapsed_cutoff - monotonic())
        if remaining <= 0:
            return action()
        sleep(min(remaining, 1))


def prevent_sleep():
    require(os.path.isfile("/usr/bin/caffeinate"), "caffeinate is required for the operator Mac")
    power = subprocess.Popen(
        ["/usr/bin/caffeinate", "-i", "-s", "-w", str(os.getpid())], env=LOCKDOWN_ENV,
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    require(power.poll() is None, "caffeinate failed to start")
    return power


def read_pipe(fd, validate=True):
    import stat

    require(stat.S_ISFIFO(os.fstat(fd).st_mode) or stat.S_ISSOCK(os.fstat(fd).st_mode),
            "runtime credential FD must be an anonymous pipe or socket")
    with os.fdopen(os.dup(fd), "rb") as pipe:
        raw = pipe.read(8193)
    require(len(raw) <= 8192, "runtime credential input too large")
    try:
        value = json.loads(raw)
    except (UnicodeError, ValueError):
        raise Refused("invalid runtime credential input") from None
    return credentials(value) if validate else value


def credentials(value):
    require(isinstance(value, dict) and set(value) == {"api_token", "registry_pull"},
            "runtime credentials require api_token and registry_pull")
    require(all(isinstance(secret, str) and 12 <= len(secret) <= 4096
                and all(32 < ord(char) < 127 for char in secret)
                for secret in value.values()), "invalid credential format")
    return value
