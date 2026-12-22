"""Run the shared join and collect bounded systemd cgroup counters."""
import json
import os
from pathlib import Path
import sys
import time
from threading import Event, Thread

stage, assets, report = map(Path, sys.argv[1:4])
head, uid, gid, unit, width = sys.argv[4:]
width = int(width)
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ballista-width-one-bridge"))
from join import main

begin = time.monotonic()
cg = Path("/sys/fs/cgroup/system.slice") / unit
stop = Event()
mounts = {"native": stage / "root/tmp", "sidecars": stage / "work"}
peaks = dict.fromkeys(mounts, 0)
samples = 0
sample_errors = []


def sample():
    global samples
    for key, mount in mounts.items():
        v = os.statvfs(mount)
        peaks[key] = max(peaks[key], (v.f_blocks - v.f_bfree) * v.f_frsize)
    samples += 1


def monitor():
    try:
        while not stop.wait(0.01):
            sample()
    except OSError as error:
        sample_errors.append(error)


sample()
watch = Thread(target=monitor, daemon=True)
watch.start()
try:
    rc = main(stage / "work", report, head, noble_root=stage / "root",
              sidecar_uid=int(uid), sidecar_gid=int(gid), assets=assets, width=width)
finally:
    stop.set()
    watch.join()
    sample()
if sample_errors:
    raise sample_errors[0]
cpu = dict(line.split() for line in (cg / "cpu.stat").read_text().splitlines())
resources = {
    "scope": "joined unit including native and Worker",
    "elapsed_ms": round((time.monotonic() - begin) * 1000),
    "memory_peak_bytes": int((cg / "memory.peak").read_text()),
    "cpu_usage_usec": int(cpu["usage_usec"]),
    "sampled_peak_scratch_bytes": peaks,
    "scratch_samples": samples,
    "native_tmpfs_limit_bytes": 64 * 1024 * 1024,
    "sidecar_tmpfs_limit_bytes": 64 * 1024 * 1024,
}
if width == 2:
    limit = int((cg / "pids.max").read_text())
    peak = int((cg / "pids.peak").read_text())
    assert limit == 256 and 0 < peak <= limit
    resources.update(pids_max=limit, pids_peak=peak)
(report / "resources.json").write_text(json.dumps(resources, sort_keys=True) + "\n")
print("resources_collected", flush=True)
sys.exit(rc)
