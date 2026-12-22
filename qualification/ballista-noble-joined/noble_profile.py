"""Exact-root native launch. The reviewed fixture observer and Workerd stay outside the root."""
from pathlib import Path
import hashlib
import json
import re


ELF = "/opt/axon/bin/axon-ballista-spike"
CA_SHA256 = "7f29fe9f39084d6fccaac7c2cf26d336d1414fa66e714c0c59a4ace1d5c3af96"
IDENTITY = re.compile(r"noble_native ([0-9]+:[0-9]+) (self-check|scheduler|executor|client)")
NATIVE_ERRORS = {
    b"No CA certificates were loaded from the system": "NO_SYSTEM_CA_ROOTS",
    b"task pin mismatch": "TASK_PIN_MISMATCH",
    b"error while loading shared libraries": "SHARED_LIBRARY_LOAD",
    b"Address already in use": "ADDRESS_IN_USE",
    b"Permission denied": "PERMISSION_DENIED",
}


def verify_ca(path):
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if digest != CA_SHA256:
        raise ValueError("CA_PIN_MISMATCH")
    return digest


def write_resources(path, resources, cg, width):
    if width == 2:
        for name in ("pids.max", "pids.peak"):
            value = (cg / name).read_text().strip()
            resources[name.replace(".", "_")] = int(value) if value.isdecimal() else value
    path.write_text(json.dumps(resources, sort_keys=True) + "\n")
    if width == 2:
        peak = resources["pids_peak"]
        assert resources["pids_max"] == 256 and type(peak) is int and 0 < peak <= 256, "PIDS_RECEIPT_LIMIT"


def native_args(root, args):
    args = list(args)
    role = args[0]
    assert (role, len(args)) in {("self-check", 1), ("scheduler", 2), ("executor", 8), ("client", 2)}
    if role == "executor":
        assert args[2] in {"ax-e1", "ax-e2"}
        args[-2:] = ["/tmp/executor" if args[2] == "ax-e1" else "/tmp/executor-ax-e2",
                    "/mnt/bindings.json"]
    return [
        "/usr/sbin/chroot", str(root),
        "/usr/bin/setpriv", "--reuid=65532", "--regid=65532", "--clear-groups",
        "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all", "--no-new-privs",
        "/bin/bash", "-euc", """
            test "$(id -u):$(id -g)" = 65532:65532
            grep -Eq '^CapEff:[[:space:]]+0+$' "/proc/$$/status"
            grep -Eq '^CapBnd:[[:space:]]+0+$' "/proc/$$/status"
            grep -Eq '^NoNewPrivs:[[:space:]]+1$' "/proc/$$/status"
            if test -w / || test -w /mnt/bindings.json || test -w /mnt/ca.pem; then exit 1; fi
            test -w /tmp
            test "$2" != executor || mkdir -m 0700 -- "${8}"
            printf 'noble_native %s %s\n' "$(stat -Lc '%d:%i' /)" "$2" >&2
            export SSL_CERT_FILE=/mnt/ca.pem
            exec "$@"
        """, "noble", ELF, *args,
    ]


def verify_self_check(log):
    pinned = Path(__file__).resolve().parents[1] / "ballista-noble-loader/self-check.json"
    lines = [line for line in log.read_text().splitlines() if not IDENTITY.fullmatch(line)]
    assert lines == pinned.read_text().splitlines(), "SELF_CHECK_MISMATCH"


def native_error_codes(work, executors=("executor",)):
    errors = {}
    for name in ("self_check", "scheduler", *executors, "query"):
        log = work / f"{name}.log"
        if log.is_file():
            raw = log.read_bytes()  # The join caps each process log at 16 MiB.
            codes = [code for message, code in NATIVE_ERRORS.items() if message in raw]
            if codes:
                errors[name] = codes
    return errors


def identities(expected, work, executors=("executor",)):
    found = {}
    for name, role in (("self_check", "self-check"), ("scheduler", "scheduler"),
                       *((name, "executor") for name in executors), ("query", "client")):
        lines = (work / f"{name}.log").read_text().splitlines()
        matches = [m.groups() for line in lines if (m := IDENTITY.fullmatch(line))]
        assert matches == [(expected, role)], name
        found[name if name.startswith("executor-") else role] = expected
    return found
