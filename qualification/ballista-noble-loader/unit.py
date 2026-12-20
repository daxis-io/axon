"""Root-owned unit entry. Audit runtime controls before pivoting or touching the ELF."""
import errno
import os
from pathlib import Path
import socket
import sys

import pins
from prepare import require


def main(root, stage):
    cgroup = Path("/proc/self/cgroup").read_text().strip()
    require(cgroup.startswith("0::/system.slice/axon-noble-") and cgroup.endswith(".service") and
            "\n" not in cgroup, "WRONG_CGROUP")
    cg = Path("/sys/fs/cgroup") / cgroup[4:]
    require((cg / "memory.max").read_text().strip() == str(1024 * pins.MIB), "MEMORY_CEILING")
    require((cg / "pids.max").read_text().strip() == "64", "TASK_CEILING")
    quota, period = (cg / "cpu.max").read_text().split()
    require(quota == period and quota.isdigit(), "CPU_CEILING")
    for family in (socket.AF_INET, socket.AF_INET6):
        try:
            with socket.socket(family, socket.SOCK_STREAM):
                raise ValueError("INET_SOCKET_ALLOWED")
        except OSError as exc:
            require(exc.errno in (errno.EAFNOSUPPORT, errno.EPERM), "INET_CONTROL_ERROR")
    print("cgroup_socket_pass", flush=True)
    mounted = [os.readlink("/proc/self/ns/" + kind) for kind in ("net", "mnt", "pid")]
    entry = "/usr/bin/unshare"
    os.execve(entry, [entry, "--mount", "--net", "--pid", "--fork", "--kill-child", "--ipc", "--uts",
                      "/bin/bash", str(stage / "namespace.sh"), str(root), str(stage / "elf"),
                      str(stage / "smoke-guest.sh"), str(stage / "self-check.json"), *mounted, pins.ELF[1]],
              {"PATH": "/usr/sbin:/usr/bin:/bin", "LC_ALL": "C", "HOME": "/nonexistent"})


if __name__ == "__main__":
    try:
        main(Path(sys.argv[1]), Path(sys.argv[2]))
    except Exception:
        print("failed_cgroup_socket", flush=True)
        sys.exit(1)
