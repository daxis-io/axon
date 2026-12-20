"""Root-owned unit entry. Audit runtime controls before pivoting or touching the ELF."""
import errno
import os
from pathlib import Path
import socket
import sys

import pins
from prepare import require


def socket_denied():
    for family in (socket.AF_INET, socket.AF_INET6):
        try:
            with socket.socket(family, socket.SOCK_STREAM):
                raise ValueError("INET_SOCKET_ALLOWED")
        except OSError as exc:
            require(exc.errno in (errno.EAFNOSUPPORT, errno.EPERM), "INET_CONTROL_ERROR")


def namespace_probe(host_net):
    require(os.readlink("/proc/self/ns/net") != host_net, "NET_NAMESPACE_NOT_PRIVATE")
    socket_denied()
    print("namespace_socket_pass", flush=True)


def main(root, stage, profile):
    cgroup = Path("/proc/self/cgroup").read_text().strip()
    unit = pins.unit_for(stage)
    require(unit and cgroup == "0::/system.slice/" + unit, "WRONG_CGROUP")
    cg = Path("/sys/fs/cgroup") / cgroup[4:]
    require((cg / "memory.max").read_text().strip() == str(1024 * pins.MIB), "MEMORY_CEILING")
    require((cg / "pids.max").read_text().strip() == "64", "TASK_CEILING")
    quota, period = (cg / "cpu.max").read_text().split()
    require(quota == period and quota.isdigit(), "CPU_CEILING")
    socket_denied()
    print("cgroup_socket_pass", flush=True)
    mounted = [os.readlink("/proc/self/ns/" + kind) for kind in ("net", "mnt", "pid")]
    entry = "/usr/bin/unshare"
    os.execve(entry, [entry, "--mount", "--net", "--pid", "--fork", "--kill-child", "--ipc", "--uts",
                      "/bin/bash", str(stage / "namespace.sh"), str(root), "-" if profile == "image" else str(stage / "elf"),
                      str(stage / "smoke-guest.sh"), str(stage / "self-check.json"), str(stage / "unit.py"), *mounted, pins.ELF[1]],
              {"PATH": "/usr/sbin:/usr/bin:/bin", "LC_ALL": "C", "HOME": "/nonexistent"})


if __name__ == "__main__":
    probing = sys.argv[1] == "--namespace-probe"
    try:
        if probing:
            namespace_probe(sys.argv[2])
        else:
            require(sys.argv[3] in ("bare", "image"), "PROFILE")
            main(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
    except Exception:
        print("failed_namespace_socket" if probing else "failed_cgroup_socket", flush=True)
        sys.exit(1)
