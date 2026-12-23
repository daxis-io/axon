#!/usr/bin/env python3
"""Operator entry point for the one-attempt Ballista qualification."""

import argparse
from contextlib import contextmanager
import json
import os
import secrets
import signal
import shlex
import subprocess
import sys
import termios
import time
from pathlib import Path

from live import Cloud
from model import HERE, Journal, Plan, Refused, approval, canonical, checkout_matches, consume_run, contains_secret, require, timestamp, write_private
from run import Attempt, execute
from stage import verify_workers
from watch import credentials, launch, mac_alert, prevent_sleep, read_pipe, retry_cutoff, wait_until


def terminal(prompt, hidden=False):
    try:
        with open("/dev/tty", "r", encoding="utf-8") as incoming, \
             open("/dev/tty", "w", encoding="utf-8") as outgoing:
            outgoing.write(prompt)
            outgoing.flush()
            if not hidden:
                return incoming.readline(1024).rstrip("\n")
            fd = incoming.fileno()
            original = termios.tcgetattr(fd)
            muted = termios.tcgetattr(fd)
            muted[3] &= ~termios.ECHO
            termios.tcsetattr(fd, termios.TCSAFLUSH, muted)
            try:
                return incoming.readline(4098).rstrip("\n")
            finally:
                termios.tcsetattr(fd, termios.TCSAFLUSH, original)
                outgoing.write("\n")
                outgoing.flush()
    except OSError:
        raise Refused("operator terminal unavailable") from None


def runtime_credentials(fd):
    if fd is not None:
        return read_pipe(fd)
    return credentials({
        "api_token": terminal("Short-lived Cloudflare account API token: ", hidden=True),
        "registry_pull": terminal("Short-lived Cloudflare registry pull password: ", hidden=True),
    })


INTERRUPTS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)


@contextmanager
def protect_cleanup():
    previous = [signal.signal(sig, signal.SIG_IGN) for sig in INTERRUPTS]
    try:
        yield
    finally:
        for sig, handler in zip(INTERRUPTS, previous):
            signal.signal(sig, handler)


def parse(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["dry-run", "preflight", "run", "teardown", "verify", "_cutoff"])
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--approval", type=Path)
    parser.add_argument("--state", type=Path)
    parser.add_argument("--inputs", type=Path)
    parser.add_argument("--node", type=Path)
    parser.add_argument("--wrangler", type=Path, help="path to the pinned wrangler-dist/cli.js")
    parser.add_argument("--skopeo", type=Path)
    parser.add_argument("--esbuild", type=Path)
    parser.add_argument("--credential-fd", type=int)
    parser.add_argument("--pipe-fd", type=int, help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def refuse_ci():
    require(not any(os.environ.get(key) for key in ("CI", "GITHUB_ACTIONS", "TF_BUILD", "BUILDKITE", "GITLAB_CI")),
            "operator commands are unavailable in CI")


def cutoff(args, plan):
    require(args.pipe_fd is not None and args.state is not None and args.approval is not None,
            "cutoff requires its inherited control pipe")
    owner = approval(args.approval, plan, time.time(), cleanup=True)
    packet = read_pipe(args.pipe_fd, validate=False)
    journal = Journal(args.state, plan)
    require(packet["cutoff"] == journal.read()["attempt"]["cutoff"], "cutoff does not match durable attempt")
    creds = credentials(packet["credentials"])
    adapter = Cloud(plan, creds, journal.dir)
    attempt = Attempt(plan, journal, adapter, secrets=creds.values())
    power = prevent_sleep()
    try:
        print("armed", flush=True)
        dialog = None

        def cancelled():
            try:
                return attempt.cutoff_complete()
            except (OSError, ValueError, KeyError, TypeError, Refused):
                return False

        def show(message, *, replace=False):
            nonlocal dialog
            try:
                dialog = mac_alert(message, dialog, fallback=journal.dir / "cutoff-alert.json", replace=replace)
            except (OSError, subprocess.SubprocessError):
                try:
                    attempt.evidence("cutoff-alert", {"message": message, "shown": False})
                except (OSError, Refused):
                    pass

        def alert(reason):
            try:
                app = journal.entry("app", plan.names["app"]) or {}
                door = journal.entry("worker", plan.names["door"]) or {}
            except (OSError, ValueError, KeyError, TypeError, Refused):
                app, door = {}, {}
            message = (f"{reason} Open the Cloudflare dashboard for account {plan.account}. "
                       f"Under Workers & Pages > Containers, inspect {plan.names['app']} "
                       f"(ID {app.get('identity', 'see run.json')}). Delete only that exact app and check instances. "
                       f"Then inspect and delete {plan.names['door']} "
                       f"(ID {door.get('identity', 'see run.json')}) under Workers & Pages. "
                       "If the token was refused or expired, use a replacement token for teardown.")
            show(message)

        def finished(result):
            remaining = "\n".join(f"- {item['kind']} {item['name']}" for item in result["pending"])
            command = shlex.join([sys.executable, "-B", str(HERE / "kit.py"), "teardown",
                                  "--manifest", str(args.manifest), "--approval", str(args.approval),
                                  "--state", str(journal.dir)])
            stop = "" if result["cutoff_verified"] else "The STOP restore could not be verified. "
            show(f"App and door are gone. {stop}Remaining resources:\n{remaining}\n\nRun teardown, then verify:\n{command}",
                 replace=True)

        wait_until(packet["cutoff"], lambda: retry_cutoff(
            lambda: attempt.cleanup(cutoff=True), alert, expires=timestamp(owner["token_expires_at"]),
            cancelled=cancelled, finished=finished), cancelled=cancelled)
        return 0
    finally:
        if power.poll() is None:
            power.terminate()
            power.wait(timeout=5)


def main(argv=None):
    refuse_ci()
    args = parse(argv)
    plan = Plan(args.manifest)
    if args.command == "dry-run":
        print(json.dumps(plan.dry_run(), indent=2))
        return 0
    if args.command == "_cutoff":
        return cutoff(args, plan)
    require(args.approval is not None and args.state is not None, "owner approval and private run directory required")
    cleanup = args.command in {"teardown", "verify"}
    owner = approval(args.approval, plan, time.time(), cleanup=cleanup)
    if not cleanup:
        require(args.inputs and args.node and args.wrangler and args.skopeo and args.esbuild, "sealed inputs and dedicated tools required")
        checkout_matches(plan.data["commit"])
        inputs = plan.files(args.inputs)
    creds = runtime_credentials(args.credential_fd)
    private_values = tuple(value for key, value in creds.items() if key != "ghcr_user")
    require(not (contains_secret(canonical(owner), private_values) or contains_secret(plan.raw, private_values)), "approval or manifest contains a credential")
    journal = Journal(args.state, plan, create=not cleanup and not args.state.exists())
    if args.command in {"run", "preflight"}:
        require("baseline" not in journal.read(), "a run has already started; use teardown or verify")
    adapter = Cloud(plan, creds, journal.dir)
    if cleanup:
        attempt = Attempt(plan, journal, adapter, secrets=private_values)
        with protect_cleanup():
            try:
                adapter.verify_token(owner, time.time(), cleanup=True)
            except Refused as error:
                result = attempt.leftovers([str(error)])
                print(json.dumps(result, indent=2))
                return 1
            teardown = None
            if args.command == "teardown":
                adapter.pull_refresh_at = 0
                teardown = attempt.cleanup()
            result = attempt.verify()
            if teardown:
                result["manual"].extend(teardown["manual"])
            if result["verified"]:
                journal.event("cutoff_cancelled", cutoff_cancelled=True)
        print(json.dumps(result, indent=2))
        return 0 if result["verified"] else 1

    verify_workers(plan, args.inputs, args.esbuild.resolve())
    adapter.configure(inputs, args.node, args.wrangler, args.skopeo)
    door_secret, leaf_secret = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    attempt = Attempt(plan, journal, adapter, secrets=(*private_values, door_secret, leaf_secret))
    if args.command == "preflight":
        result = attempt.preflight(owner)
        print(json.dumps(result, indent=2))
        return 0
    require(os.path.isfile("/usr/bin/caffeinate"), "caffeinate is required for an operator run on this Mac")
    consume_run(plan)
    # Preserve the exact authorized bytes independently of the caller's input paths.
    manifest_copy = journal.dir / "approved-manifest.json"
    with os.fdopen(os.open(manifest_copy, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
        file.write(plan.raw)
        file.flush()
        os.fsync(file.fileno())
    approval_copy = journal.dir / "owner-approval.json"
    write_private(approval_copy, owner)

    def arm(deadline):
        pid = launch(
            [sys.executable, "-B", str(HERE / "kit.py"), "_cutoff", "--manifest", str(manifest_copy),
             "--approval", str(approval_copy), "--state", str(journal.dir)],
            {"cutoff": deadline, "credentials": {key: creds[key] for key in ("api_token", "registry_pull")}}, cwd=journal.dir,
        )
        journal.event("cutoff_armed", cutoff_pid=pid)

    def confirm(phrase):
        reply = terminal("STOP proof passed. Type exactly:\n" + phrase + "\n> ")
        approval(approval_copy, plan, time.time())
        return reply

    def interrupt(*_):
        for sig in INTERRUPTS:
            signal.signal(sig, signal.SIG_IGN)
        raise KeyboardInterrupt

    previous = [signal.signal(sig, interrupt) for sig in INTERRUPTS]
    try:
        result = execute(attempt, inputs, owner, door_secret, leaf_secret, confirm, arm, protect_cleanup)
    finally:
        for sig, handler in zip(INTERRUPTS, previous):
            signal.signal(sig, handler)
    if result["teardown"] == "verified":
        journal.event("cutoff_cancelled", cutoff_cancelled=True)
    print(json.dumps(result, indent=2))
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Refused as error:
        print(error, file=sys.stderr)
        sys.exit(2)
    except (ValueError, KeyError, OSError, termios.error, KeyboardInterrupt):
        print("Operator command stopped. Check local input and any existing run record.", file=sys.stderr)
        sys.exit(2)
