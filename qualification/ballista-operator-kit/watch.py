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
    rejected = False
    expired = False
    while not cancelled():
        if expired or wall() >= expires:
            if not expired:
                next_alert = 0
            expired = True
        else:
            try:
                result = action()
            except Exception:
                result = {}
            if result.get("token_rejected") and not rejected:
                rejected = True
                next_alert = 0
            if result.get("cost_verified"):
                if not result.get("cutoff_verified"):
                    alert("The app and door are gone, but STOP restoration could not be verified.")
                return
        if wall() >= next_alert:
            if expired:
                message = "The account token expired. Use a replacement token for teardown."
            elif rejected:
                message = ("Cloudflare refused a cutoff request. The watchdog will retry about once a minute "
                           "while the token is valid. You can use a replacement token for teardown.")
            else:
                message = "The cutoff could not confirm shutdown. The watchdog will retry while the token is valid."
            alert(message)
            next_alert = wall() + 60
        if expired:
            sleep(60)
        else:
            sleep(max(0, min(60 if rejected else delay, expires - wall())))
            delay = min(delay * 2, 60)


def mac_alert(message, previous=None):
    if previous is not None and previous.poll() is None:
        return previous
    script = ('on run argv\n'
              'display dialog (item 1 of argv) with title "Ballista cutoff" '
              'buttons {"OK"} default button "OK" with icon caution\n'
              'end run')
    return subprocess.Popen(["/usr/bin/osascript", "-e", script, message], env=LOCKDOWN_ENV,
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                            start_new_session=True)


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


def credentials(value):
    required = {"api_token", "registry_pull"}
    ghcr = {"ghcr_user", "ghcr_pull"}
    require(isinstance(value, dict) and set(value) in (required, required | ghcr), "runtime credentials missing required fields")
    require(all(isinstance(secret, str) and (1 if key == "ghcr_user" else 12) <= len(secret) <= 4096
                and all(32 < ord(char) < 127 for char in secret)
                for key, secret in value.items()), "invalid credential format")
    if "ghcr_user" in value:
        require(value["ghcr_user"].isascii() and value["ghcr_user"].replace("-", "").isalnum(),
                "invalid GHCR username")
    return value
