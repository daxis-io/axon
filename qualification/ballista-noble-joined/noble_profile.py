"""Exact-root native launch. The reviewed fixture observer and Workerd stay outside the root."""
from pathlib import Path
import re


ELF = "/opt/axon/bin/axon-ballista-spike"
IDENTITY = re.compile(r"noble_native ([0-9]+:[0-9]+) (self-check|scheduler|executor|client)")


def native_args(root, args):
    args = list(args)
    role = args[0]
    assert (role, len(args)) in {("self-check", 1), ("scheduler", 2), ("executor", 8), ("client", 2)}
    if role == "executor":
        args[-2:] = ["/tmp/executor", "/mnt/bindings.json"]
    return [
        "/usr/sbin/chroot", str(root),
        "/usr/bin/setpriv", "--reuid=65532", "--regid=65532", "--clear-groups",
        "--bounding-set=-all", "--inh-caps=-all", "--ambient-caps=-all", "--no-new-privs",
        "/bin/bash", "-euc", """
            test "$(id -u):$(id -g)" = 65532:65532
            grep -Eq '^CapEff:[[:space:]]+0+$' "/proc/$$/status"
            grep -Eq '^CapBnd:[[:space:]]+0+$' "/proc/$$/status"
            grep -Eq '^NoNewPrivs:[[:space:]]+1$' "/proc/$$/status"
            test ! -w / && test ! -w /mnt/bindings.json && test -w /tmp
            test "$2" != executor || mkdir /tmp/executor
            printf 'noble_native %s %s\n' "$(stat -Lc '%d:%i' /)" "$2" >&2
            exec "$@"
        """, "noble", ELF, *args,
    ]


def identities(root, work):
    s = root.stat()
    expected = f"{s.st_dev}:{s.st_ino}"
    found = {}
    for name, role in (("self_check", "self-check"), ("scheduler", "scheduler"),
                       ("executor", "executor"), ("query", "client")):
        lines = (work / f"{name}.log").read_text().splitlines()
        matches = [m.groups() for line in lines if (m := IDENTITY.fullmatch(line))]
        assert matches == [(expected, role)], name
        found[role] = expected
    return found
