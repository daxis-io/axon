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
        require(len(body) <= 16384, "watchdog input exceeded pipe bound")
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


def retry_cutoff(action, alert, *, expires, cancelled, wall=time.time, sleep=time.sleep):
    delay = 2
    next_alert = 0
    blocked = None
    while not cancelled():
        now = wall()
        if now >= expires and blocked is None:
            blocked = "The account token expired. Use a replacement token for teardown."
            next_alert = 0
        if blocked is None:
            try:
                result = action()
            except Exception:
                result = {}
            if result.get("token_rejected"):
                blocked = "Cloudflare rejected the account token. Use a replacement token for teardown."
                next_alert = 0
            if result.get("cost_verified"):
                if not result.get("cutoff_verified"):
                    alert("The app and door are gone, but STOP restoration could not be verified.")
                return
        now = wall()
        if now >= next_alert:
            alert(blocked or "The cutoff could not confirm shutdown. The watchdog will retry.")
            next_alert = wall() + 60
        sleep(min(delay, 60) if blocked is None else 60)
        delay = min(delay * 2, 60)


def mac_alert(message):
    script = ('on run argv\n'
              'display dialog (item 1 of argv) with title "Ballista cutoff" '
              'buttons {"OK"} default button "OK" with icon caution giving up after 10\n'
              'end run')
    subprocess.run(["/usr/bin/osascript", "-e", script, message], env=LOCKDOWN_ENV,
                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                   timeout=15, check=True)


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
        raw = pipe.read(16385)
    require(len(raw) <= 16384, "runtime credential input too large")
    try:
        value = json.loads(raw)
    except (UnicodeError, ValueError):
        raise Refused("invalid runtime credential input") from None
    return credentials(value) if validate else value


def credentials(value, *, source=False):
    required = {"api_token", "registry_pull"}
    ghcr = {"ghcr_user", "ghcr_pull"}
    require(isinstance(value, dict) and set(value) in (required, required | ghcr)
            and (not source or ghcr <= set(value)), "runtime credentials missing required fields")
    require(all(isinstance(secret, str) and (1 if key == "ghcr_user" else 12) <= len(secret) <= 4096
                and all(32 < ord(char) < 127 for char in secret)
                for key, secret in value.items()), "invalid credential format")
    if "ghcr_user" in value:
        require(value["ghcr_user"].isascii() and value["ghcr_user"].replace("-", "").isalnum(),
                "invalid GHCR username")
    return value
