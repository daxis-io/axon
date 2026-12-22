#!/usr/bin/env python3
"""Operator entry point for the one-attempt Ballista qualification."""

import argparse
import json
import os
import secrets
import signal
import sys
import termios
import time
from pathlib import Path

from live import Cloud
from model import HERE, CUTOFF, Journal, Plan, Refused, approval, canonical, checkout_matches, consume_run, require, timestamp, write_private
from run import Attempt, execute
from watch import credentials, launch, prevent_sleep, read_pipe, wait_until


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
    parser.add_argument("--credential-fd", type=int)
    parser.add_argument("--pipe-fd", type=int, help=argparse.SUPPRESS)
    return parser.parse_args(argv)


def refuse_ci():
    require(not any(os.environ.get(key) for key in ("CI", "GITHUB_ACTIONS", "TF_BUILD", "BUILDKITE", "GITLAB_CI")),
            "operator commands are unavailable in CI")


def cutoff(args, plan):
    require(args.pipe_fd is not None and args.state is not None and args.approval is not None,
            "cutoff requires its inherited control pipe")
    approval(args.approval, plan, time.time(), cleanup=True)
    packet = read_pipe(args.pipe_fd, validate=False)
    journal = Journal(args.state, plan)
    require(packet["cutoff"] == journal.read()["attempt"]["cutoff"], "cutoff does not match durable attempt")
    creds = credentials(packet["credentials"])
    adapter = Cloud(plan, creds, journal.dir)
    attempt = Attempt(plan, journal, adapter, secrets=creds.values())
    power = prevent_sleep()
    try:
        print("armed", flush=True)
        def expire():
            record = journal.read()
            if record.get("cutoff_cancelled"):
                return {"verified": True}
            result = attempt.cleanup(cutoff=True)
            return {"verified": result["cutoff_verified"]}
        return 0 if wait_until(packet["cutoff"], expire, cancelled=lambda: journal.read().get("cutoff_cancelled"))["verified"] else 1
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
        require(args.inputs and args.node and args.wrangler and args.skopeo, "sealed inputs and dedicated tools required")
        checkout_matches(plan.data["commit"])
        inputs = plan.files(args.inputs)
    creds = runtime_credentials(args.credential_fd)
    require(not any(secret.encode() in canonical(owner) or secret.encode() in plan.raw
                    for secret in creds.values()), "approval or manifest contains a credential")
    journal = Journal(args.state, plan, create=not cleanup and not args.state.exists())
    if args.command in {"run", "preflight"}:
        require("baseline" not in journal.read(), "a run has already started; use teardown or verify")
    adapter = Cloud(plan, creds, journal.dir)
    if cleanup:
        attempt = Attempt(plan, journal, adapter, secrets=creds.values())
        try:
            adapter.verify_token(owner, time.time(), cleanup=True)
        except Refused as error:
            result = attempt.leftovers([str(error)])
            print(json.dumps(result, indent=2))
            return 1
        teardown = attempt.cleanup() if args.command == "teardown" else None
        result = attempt.verify()
        if teardown:
            result["manual"].extend(teardown["manual"])
        if result["verified"]:
            journal.event("cutoff_cancelled", cutoff_cancelled=True)
        print(json.dumps(result, indent=2))
        return 0 if result["verified"] else 1

    adapter.configure(inputs, args.node, args.wrangler, args.skopeo)
    door_secret, leaf_secret = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    attempt = Attempt(plan, journal, adapter, secrets=(*creds.values(), door_secret, leaf_secret))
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
            [sys.executable, str(HERE / "kit.py"), "_cutoff", "--manifest", str(manifest_copy),
             "--approval", str(approval_copy), "--state", str(journal.dir)],
            {"cutoff": deadline, "credentials": creds}, cwd=journal.dir,
        )
        journal.event("cutoff_armed", cutoff_pid=pid)

    def confirm(phrase):
        reply = terminal("STOP proof passed. Type exactly:\n" + phrase + "\n> ")
        require(time.time() < timestamp(owner["expires_at"]) and
                time.time() + CUTOFF + 60 < timestamp(owner["token_expires_at"]),
                "approval or token expires before this attempt can be safeguarded")
        return reply

    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGHUP, interrupt)
    result = execute(attempt, inputs, owner, door_secret, leaf_secret, confirm, arm)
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
