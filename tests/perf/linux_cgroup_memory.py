"""Proposal-only Linux cgroup charge evidence; never RSS/PSS or campaign admission."""
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import signal
import time
import uuid
import math

METHOD = "linux-cgroup-v2-charge-v1"
METRIC = "linux_cgroup_v2_charge_bytes"
FILES = ("memory.current", "memory.peak", "memory.stat", "memory.events",
         "memory.swap.current", "memory.swap.peak", "memory.swap.events",
         "memory.swap.max",
         "memory.zswap.current", "memory.zswap.max", "cgroup.type", "cgroup.events",
         "cgroup.stat", "cgroup.procs", "cgroup.max.depth", "cgroup.max.descendants",
         "memory.max", "memory.high", "memory.low", "memory.min")
PARENT_FILES = ("cgroup.type", "cgroup.procs", "cgroup.events", "cgroup.stat", "memory.current", "memory.peak",
                "memory.stat", "memory.events", "memory.max", "memory.high", "memory.low", "memory.min",
                "memory.swap.max", "memory.swap.current", "memory.swap.peak", "memory.swap.events",
                "memory.zswap.current", "memory.zswap.max", "cgroup.subtree_control")


def integer(text):
    text = text.strip()
    if not text.isascii() or not text.isdigit():
        raise ValueError("invalid cgroup counter")
    return int(text)


def counters(text, required):
    result = {}
    for line in text.splitlines():
        fields = line.split()
        if len(fields) != 2 or fields[0] in result:
            raise ValueError("invalid cgroup counter table")
        result[fields[0]] = integer(fields[1])
    if not set(required) <= result.keys():
        raise ValueError("missing cgroup counter")
    return result


def parent_values(raw, descendants):
    identity, f = raw["identity"], raw["files"]
    if (identity["uid"] != 0 or Path(identity["path"]).parent != Path("/sys/fs/cgroup")
        or set(f) != set(PARENT_FILES) or f["cgroup.type"].strip() != "domain"
        or "memory" not in f["cgroup.subtree_control"].split() or f["cgroup.procs"].strip()):
        raise ValueError("parent identity/domain/controller mismatch")
    for name in ("memory.max", "memory.high", "memory.swap.max", "memory.zswap.max"):
        if f[name].strip() != "max": raise ValueError("ancestor limit changed")
    for name in ("memory.low", "memory.min", "memory.swap.current", "memory.swap.peak", "memory.zswap.current"):
        if integer(f[name]): raise ValueError("ancestor swap/protection changed")
    for name, required in (("memory.events", ("low", "high", "max", "oom", "oom_kill", "oom_group_kill")),
                           ("memory.swap.events", ("high", "max", "fail"))):
        if any(counters(f[name], required).values()): raise ValueError("ancestor pressure/swap event")
    counters(f["memory.stat"], ("anon", "file", "kernel"))
    stat = counters(f["cgroup.stat"], ("nr_descendants", "nr_dying_descendants"))
    if stat["nr_descendants"] != descendants or (descendants and stat["nr_dying_descendants"]):
        raise ValueError("parent has overlapping or dying descendants")
    event = counters(f["cgroup.events"], ("populated", "frozen"))
    if event["frozen"] or event["populated"] not in (0, 1) or (not descendants and event["populated"]):
        raise ValueError("parent population mismatch")
    current, peak = integer(f["memory.current"]), integer(f["memory.peak"])
    if current > peak: raise ValueError("parent current exceeds peak")
    return current, peak


def values(raw):
    try:
        parent_values(raw["parent"], 1)
        if Path(raw["identity"]["path"]).parent != Path(raw["parent"]["identity"]["path"]):
            raise ValueError("leaf parent identity mismatch")
        f = raw["files"]
        if set(f) != set(FILES):
            raise ValueError("missing or extra cgroup files")
        if f["cgroup.type"].strip() != "domain":
            raise ValueError("cgroup must be a domain")
        for name in ("memory.max", "memory.high"):
            if f[name].strip() != "max": raise ValueError("cgroup memory limit")
        for name in ("memory.low", "memory.min", "memory.swap.current", "memory.swap.peak",
                     "memory.swap.max", "memory.zswap.current", "memory.zswap.max", "cgroup.max.depth", "cgroup.max.descendants"):
            if integer(f[name]) != 0: raise ValueError("cgroup swap, protection or descendant limit mismatch")
        for name, required in (("memory.events", ("low", "high", "max", "oom", "oom_kill", "oom_group_kill")),
                               ("memory.swap.events", ("high", "max", "fail"))):
            if any(counters(f[name], required).values()): raise ValueError("cgroup pressure/swap event")
        counters(f["memory.stat"], ("anon", "file", "kernel"))
        stat = counters(f["cgroup.stat"], ("nr_descendants", "nr_dying_descendants"))
        if stat["nr_descendants"] or stat["nr_dying_descendants"]: raise ValueError("unexpected cgroup descendants")
        event = counters(f["cgroup.events"], ("populated", "frozen"))
        if event["frozen"] or event["populated"] not in (0, 1): raise ValueError("invalid cgroup population")
        procs = [integer(p) for p in f["cgroup.procs"].splitlines()]
        if any(p <= 0 for p in procs) or (not event["populated"] and procs): raise ValueError("invalid cgroup process census")
        current, peak = integer(f["memory.current"]), integer(f["memory.peak"])
        if current > peak: raise ValueError("current charge exceeds kernel peak")
        if not (type(raw["started_ns"]) is int and type(raw["finished_ns"]) is int
                and 0 <= raw["started_ns"] <= raw["finished_ns"]): raise ValueError("invalid cgroup read clock")
        if not (type(raw["peak_read_started_ns"]) is int and type(raw["peak_read_finished_ns"]) is int
                and raw["started_ns"] <= raw["peak_read_started_ns"] <= raw["peak_read_finished_ns"] <= raw["finished_ns"]):
            raise ValueError("invalid kernel peak observation clock")
        return current, peak, event["populated"]
    except (KeyError, TypeError, AttributeError) as error:
        raise ValueError("incomplete cgroup read") from error


def estimate(cycles, interval, end_marker, period_ns, launch_ns):
    terminal = end_marker["cgroup_terminal"]
    if not (end_marker["received_ns"] <= terminal["started_ns"] <= terminal["finished_ns"]
            <= end_marker["acknowledged_ns"] and interval["end_ns"] == terminal["peak_read_finished_ns"]):
        raise ValueError("terminal charge read must follow marker and precede ACK")
    if interval["execution_id"] != end_marker["execution_id"] or period_ns <= 0:
        raise ValueError("cgroup interval identity/timing mismatch")
    relevant = [c for c in cycles if c["cgroup"]["peak_read_finished_ns"] <= terminal["peak_read_finished_ns"]]
    retained = [c for c in relevant if c["cgroup"]["started_ns"] >= interval["start_ns"]]
    if len(retained) < 10 or not relevant: raise ValueError("insufficient retained cgroup samples")
    previous, previous_peak = None, 0
    for c in relevant:
        raw = c["cgroup"]
        if raw["identity"] != terminal["identity"]: raise ValueError("cgroup identity changed")
        if not (launch_ns <= c["scheduled_ns"] <= c["start_ns"] <= raw["started_ns"]
                <= raw["finished_ns"] <= c["end_ns"]): raise ValueError("cgroup read outside cycle")
        if c["missed_deadline"] or c["end_ns"] > c["scheduled_ns"] + period_ns:
            raise ValueError("cgroup cadence overrun")
        if previous and (c["start_ns"] - previous["start_ns"] > 2*period_ns
                         or c["scheduled_ns"] != max(previous["scheduled_ns"] + period_ns, previous["end_ns"])):
            raise ValueError("cgroup cadence gap or schedule mismatch")
        _, peak, populated = values(raw)
        if populated != 1 or not raw["files"]["cgroup.procs"].strip(): raise ValueError("admitted cgroup context is not live")
        if peak < previous_peak: raise ValueError("cgroup peak reset/regressed")
        previous, previous_peak = c, peak
    current, peak, populated = values(terminal)
    if populated != 1 or not terminal["files"]["cgroup.procs"].strip(): raise ValueError("terminal cgroup context is not live")
    if peak < previous_peak: raise ValueError("terminal cgroup peak regressed")
    if (relevant[0]["start_ns"] - launch_ns > 2*period_ns
        or retained[0]["cgroup"]["started_ns"] - interval["start_ns"] > 2*period_ns
        or interval["end_ns"] - retained[-1]["cgroup"]["finished_ns"] > 2*period_ns):
        raise ValueError("cgroup interval coverage gap")
    return dict(metric=METRIC, peak_scope="command launch through pre-ack terminal peak read after retained-end receipt",
                kernel_peak=peak, retained_median=statistics.median(values(c["cgroup"])[0] for c in retained),
                retained_sample_count=len(retained), terminal_current=current)


def validate_birth(birth, identity):
    if (type(birth.get("child_pid")) is not int or birth["child_pid"] <= 0
        or birth.get("uid") != 65534 or birth.get("gid") != 65534 or birth.get("no_new_privs") != 1
        or any(type(birth.get(k)) is not int or birth[k] != 0 for k in ("cap_eff", "cap_prm", "cap_inh", "cap_amb"))
        or birth.get("cgroup_read_only") is not True or birth.get("clone_into_cgroup") is not True
        or birth.get("born_cgroup") != "0::" + identity["path"].removeprefix("/sys/fs/cgroup") + "\n"):
        raise ValueError("invalid cgroup birth/containment proof")


def uid_census():
    paths = sorted((p for p in Path("/proc").iterdir() if p.name.isdigit()), key=lambda p:int(p.name))
    if len(paths) > 4096: raise ValueError("UID census process budget exceeded")
    matches = []
    for path in paths:
        try:
            status = (path/"status").read_text()
            uid = next(line.split()[1:] for line in status.splitlines() if line.startswith("Uid:"))
            if "65534" in uid:
                matches.append(dict(pid=int(path.name), status=status))
        except FileNotFoundError: continue
    return dict(uid=65534, processes=matches)


def acknowledge(marker, cgroup, ack_path):
    if marker["event"] == "retained_interval_complete":
        marker["cgroup_terminal"] = cgroup.read()
    marker["acknowledged_ns"] = time.monotonic_ns()
    with Path(ack_path).open("a") as stream:
        stream.write(json.dumps(marker) + "\n")


def validate_output(path, workload):
    path, workload = Path(path), Path(workload)
    if (not path.is_absolute() or ".." in path.parts or path.parent.resolve(strict=True) != workload
        or path.parent != workload or path.exists() or path.is_symlink()):
        raise ValueError("new normalized output must be a direct child of the pinned workload directory")


def write_result(path, result):
    path = Path(path)
    pending = path.with_suffix(".pending")
    with pending.open("x") as stream:
        stream.write(json.dumps(result, indent=2) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(pending, path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try: os.fsync(fd)
    finally: os.close(fd)


class CgroupMemory:
    def __init__(self, parent, output):
        if platform.system() != "Linux" or platform.machine() != "x86_64" or os.geteuid() != 0:
            raise ValueError("cgroup proposal requires Linux x86_64 root controller")
        parent = Path(parent)
        if not parent.is_absolute() or parent.resolve(strict=True) != parent or parent.parent != Path("/sys/fs/cgroup"):
            raise ValueError("fresh canonical root-child delegated parent required")
        mounts = Path("/proc/self/mountinfo").read_text()
        cgroups = [line for line in mounts.splitlines() if " - cgroup2 " in line]
        if len(cgroups) != 1 or cgroups[0].split()[4] != "/sys/fs/cgroup" or cgroups[0].split()[3] != "/":
            raise ValueError("single unaliased cgroup2 mount required")
        self.parent = parent
        self.parent_fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW)
        st = os.fstat(self.parent_fd)
        self.parent_identity = dict(path=str(parent), device=st.st_dev, inode=st.st_ino, uid=st.st_uid)
        self.fd, self.peak_fd = None, None
        self.path = None
        self.removal = None
        try:
            self.controller = dict(boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                                   kernel_release=platform.release(), kernel_version=platform.version(), machine=platform.machine(),
                                   mountinfo=mounts, parent_identity=self.parent_identity)
            self.controller_sha256 = hashlib.sha256(json.dumps(self.controller, sort_keys=True).encode()).hexdigest()
            self.uid_before = uid_census()
            if self.uid_before["processes"]: raise ValueError("workload UID already has processes")
            self.parent_initial = self.read_parent()
            parent_values(self.parent_initial, 0)
            pf = self.parent_initial["files"]
            pe = counters(pf["cgroup.events"], ("populated", "frozen"))
            ps = counters(pf["cgroup.stat"], ("nr_descendants", "nr_dying_descendants"))
            if (pe["populated"] or pe["frozen"] or ps["nr_descendants"] or ps["nr_dying_descendants"]
                or integer(pf["memory.current"]) or integer(pf["memory.peak"]) or pf["cgroup.procs"].strip()):
                raise ValueError("delegated parent has prior charge or population")
        except BaseException:
            self.close()
            raise
        self.path = parent/f"axon-{uuid.uuid4().hex}"
        created = False
        try:
            old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, (signal.SIGINT, signal.SIGTERM))
            try:
                os.mkdir(self.path.name, mode=0o755, dir_fd=self.parent_fd)
                created = True
                st = self.path.stat(follow_symlinks=False)
                self.identity = dict(path=str(self.path), device=st.st_dev, inode=st.st_ino)
                self.fd = os.open(self.path.name, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=self.parent_fd)
                st = os.fstat(self.fd)
                self.identity = dict(path=str(self.path), device=st.st_dev, inode=st.st_ino)
            finally: signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
            for name in ("cgroup.max.depth", "cgroup.max.descendants", "memory.swap.max", "memory.zswap.max"):
                fd = os.open(name, os.O_WRONLY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=self.fd)
                try: os.write(fd, b"0")
                finally: os.close(fd)
            self.peak_fd = os.open("memory.peak", os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=self.fd)
            self.mountinfo = mounts
            self.initial = self.read()
            if values(self.initial) != (0, 0, 0) or self.initial["files"]["cgroup.procs"].strip():
                raise ValueError("new cgroup is not empty and uncharged")
        except BaseException as error:
            cleanup = []
            if self.fd is not None: cleanup.extend(self.abort())
            else:
                try:
                    if created:
                        st = self.path.stat(follow_symlinks=False)
                        if (st.st_dev, st.st_ino) != (self.identity["device"], self.identity["inode"]):
                            raise ValueError("refuse removal of replaced prelaunch cgroup")
                        os.rmdir(self.path.name, dir_fd=self.parent_fd)
                except BaseException as failure: cleanup.append("prelaunch removal: " + str(failure))
                finally: self.close()
            try:
                write_result(Path(output)/"cgroup-preflight-failed.json", dict(error=str(error), cleanup_errors=cleanup,
                             last_read=getattr(self, "last_read", None), removal=self.removal))
            except BaseException as failure: cleanup.append("preflight evidence write: " + str(failure))
            for failure in cleanup: error.add_note(failure)
            raise

    def read_file(self, name, directory_fd):
        fd = os.open(name, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=directory_fd)
        try:
            b = os.read(fd, 32769)
            if len(b) > 32768: raise ValueError("cgroup read budget exceeded")
            return b.decode("ascii")
        finally: os.close(fd)

    def read_parent(self):
        st = self.parent.stat(follow_symlinks=False)
        if (st.st_dev, st.st_ino, st.st_uid) != (self.parent_identity["device"], self.parent_identity["inode"], 0):
            raise ValueError("delegated parent identity changed")
        files = {name: self.read_file(name, self.parent_fd) for name in PARENT_FILES}
        return dict(identity=self.parent_identity, files=files)

    def read(self):
        started = time.monotonic_ns()
        st = self.path.stat(follow_symlinks=False)
        if (st.st_dev, st.st_ino) != (self.identity["device"], self.identity["inode"]):
            raise ValueError("cgroup directory replaced")
        raw = dict(started_ns=started, identity=self.identity, files={}, controller_sha256=self.controller_sha256,
                   parent=self.read_parent())
        self.last_read = raw
        try:
            for name in FILES:
                fd = self.peak_fd if name == "memory.peak" else os.open(name, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=self.fd)
                try:
                    os.lseek(fd, 0, os.SEEK_SET)
                    if name == "memory.peak": raw["peak_read_started_ns"] = time.monotonic_ns()
                    b = os.read(fd, 32769)
                    if name == "memory.peak": raw["peak_read_finished_ns"] = time.monotonic_ns()
                    if len(b) > 32768: raise ValueError("cgroup read budget exceeded")
                    raw["files"][name] = b.decode("ascii")
                finally:
                    if name != "memory.peak": os.close(fd)
        finally:
            raw["finished_ns"] = time.monotonic_ns()
        values(raw)
        return raw

    def kill(self):
        fd = os.open("cgroup.kill", os.O_WRONLY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=self.fd)
        try: os.write(fd, b"1")
        finally: os.close(fd)

    def launch(self, launcher, command, env, stdout, stderr, output):
        launcher = Path(launcher)
        if not launcher.is_absolute() or not command or not Path(command[0]).is_absolute():
            raise ValueError("absolute pinned native launcher and command required")
        output = Path(output)
        workload = output.parent/"workload"
        workload.mkdir(mode=0o700)
        self.output, self.workload = output, workload
        os.chown(workload, 65534, 65534)
        for name in ("home", "tmp"):
            path = workload/name; path.mkdir(mode=0o700); os.chown(path, 65534, 65534)
        safe = {"PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "TZ", "NO_PROXY", "PYTHONDONTWRITEBYTECODE", "PYTHONNOUSERSITE"}
        env = {k: v for k, v in env.items() if k in safe or k.startswith(("AXON_", "PLAYWRIGHT_"))}
        env.update(HOME=str(workload/"home"), TMPDIR=str(workload/"tmp"))
        for key in ("AXON_QUALIFY_OUTPUT", "AXON_QUALIFY_HTTP_RECEIPTS"):
            if key in env: validate_output(env[key], workload)
        for name in ("markers.jsonl", "acks.jsonl"):
            os.chown(output/name, 0, 65534)
            (output/name).chmod(0o620 if name == "markers.jsonl" else 0o644)
        elf = os.open(launcher, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
        receipt_fd = None
        child = None
        try:
            st = os.fstat(elf)
            if st.st_uid != 0 or st.st_mode & 0o022: raise ValueError("launcher must be root owned and immutable to workload")
            with os.fdopen(os.dup(elf), "rb") as source:
                binary_hash = hashlib.file_digest(source, "sha256").hexdigest()
            os.lseek(elf, 0, os.SEEK_SET)
            receipt = output/"native-launch.json"
            receipt_fd = os.open(receipt, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC, 0o600)
            binding = dict(launcher=str(launcher), launcher_sha256=binary_hash, command=command,
                           environment=env, controller_uid=os.geteuid(), identity=self.identity)
            (output/"launch-binding.json").write_text(json.dumps(binding, indent=2)+"\n")
            old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, (signal.SIGINT, signal.SIGTERM))
            try:
                child = subprocess.Popen([f"/proc/self/fd/{elf}", str(self.fd), str(receipt_fd), "--", *command],
                                         env=env, stdout=stdout, stderr=stderr, stdin=subprocess.DEVNULL,
                                         start_new_session=True, pass_fds=(elf, self.fd, receipt_fd))
                self.controller_child = child
            finally: signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
            deadline = time.monotonic() + 6
            while not receipt.stat().st_size and child.poll() is None and time.monotonic() < deadline:
                time.sleep(.01)
            birth = json.loads(receipt.read_text())
            validate_birth(birth, self.identity)
            return child, birth, binding
        except BaseException:
            self.abort()
            raise
        finally:
            os.close(elf)
            if receipt_fd is not None: os.close(receipt_fd)

    def close(self):
        if self.peak_fd is not None: os.close(self.peak_fd); self.peak_fd = None
        if self.fd is not None: os.close(self.fd); self.fd = None
        if self.parent_fd is not None: os.close(self.parent_fd); self.parent_fd = None

    def abort(self):
        saved = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM)}
        for s in saved: signal.signal(s, signal.SIG_IGN)
        errors = []
        try:
            if self.removal is not None: return errors
            try: self.kill()
            except BaseException as error: errors.append("cgroup kill: " + str(error))
            child = getattr(self, "controller_child", None)
            if child is not None:
                try:
                    if child.poll() is None: child.kill()
                except BaseException as error: errors.append("controller kill: " + str(error))
                try: child.wait(timeout=3)
                except BaseException as error: errors.append("controller reap: " + str(error))
            try:
                deadline = time.monotonic() + 2
                while counters(self.read_file("cgroup.events", self.fd), ("populated", "frozen"))["populated"]:
                    if time.monotonic() >= deadline: break
                    time.sleep(.05)
                self.remove()
            except BaseException as error: errors.append("cgroup removal: " + str(error))
            return errors
        finally:
            self.recovery_errors = errors
            try: self.close()
            except BaseException as error: errors.append("descriptor close: " + str(error))
            finally:
                for s, handler in saved.items(): signal.signal(s, handler)

    def remove(self):
        if self.removal is not None: return self.removal
        stat = self.path.stat(follow_symlinks=False)
        if (stat.st_dev, stat.st_ino) != (self.identity["device"], self.identity["inode"]):
            raise ValueError("refuse removal of replaced cgroup")
        census = {name: self.read_file(name, self.fd) for name in ("cgroup.events", "cgroup.procs", "cgroup.stat")}
        events = counters(census["cgroup.events"], ("populated", "frozen"))
        descendants = counters(census["cgroup.stat"], ("nr_descendants", "nr_dying_descendants"))
        if events["populated"] or census["cgroup.procs"].strip() or descendants["nr_descendants"] or descendants["nr_dying_descendants"]:
            raise ValueError("owned cgroup not empty for removal")
        if hasattr(self, "workload"):
            os.chown(self.workload, 0, 0); self.workload.chmod(0o700)
            self.output.chmod(0o700)
        # Only the exclusive kernel directory is removed; every source/output byte is retained.
        os.rmdir(self.path.name, dir_fd=self.parent_fd)
        if self.path.exists(): raise ValueError("owned cgroup removal not verified")
        self.removal = dict(status="removed", identity=self.identity, census=census, at_ns=time.monotonic_ns(),
                            path_absent=True, protected_workload=hasattr(self, "workload"))
        if self.peak_fd is not None: os.close(self.peak_fd); self.peak_fd = None
        if self.fd is not None: os.close(self.fd); self.fd = None
        try:
            self.removal["parent_after"] = self.read_parent()
            self.removal["visible_children"] = [p.name for p in self.parent.iterdir() if p.is_dir()]
            self.removal["uid_after"] = uid_census()
        finally: self.close()
        return self.removal


def verify_raw_memory(directory, result, analysis=None):
    """Recompute proposal receipts; campaign admission is a separate authority."""
    if analysis is None:
        import process_memory_sampler
        analysis = vars(process_memory_sampler)
    directory = Path(directory)
    try:
        if result.get("memory_method") != METHOD or result.get("methodology_accepted") is not False or result["platform"] != "linux":
            raise ValueError("cgroup proposal contract mismatch")
        if result.get("diagnostic_only") or (directory/"diagnostics.jsonl").exists():
            raise ValueError("diagnostic evidence cannot qualify cgroup proposal")
        read_rows = lambda name: [json.loads(line) for line in (directory/name).read_text().splitlines()]
        cycles, markers, acks = read_rows("samples.jsonl"), read_rows("markers.jsonl"), read_rows("acks.jsonl")
        if len(acks) != 2 or acks != result["markers"] or not cycles:
            raise ValueError("cgroup proposal marker count/duplicates differ")
        stripped = [{k:v for k,v in ack.items() if k not in ("received_ns", "acknowledged_ns", "cgroup_terminal")} for ack in acks]
        if markers != stripped: raise ValueError("raw markers differ from acknowledgements")
        intervals = analysis["retained_intervals"](acks)
        if intervals != result["retained_intervals"] or len(intervals) != 1:
            raise ValueError("retained protocol differs")
        if "cgroup_terminal" in acks[0] or acks[-1]["event"] != "retained_interval_complete":
            raise ValueError("unexpected terminal charge read")
        for ack in acks:
            if (type(ack["acknowledged_ns"]) is not int or not ack["emitted_ns"] <= ack["received_ns"] <= ack["acknowledged_ns"]
                or not any(c["start_ns"] <= ack["received_ns"] <= ack["acknowledged_ns"] <= c["end_ns"] for c in cycles)):
                raise ValueError("marker/ACK clock outside cycle")
        terminal = acks[-1]["cgroup_terminal"]
        cg_interval = dict(intervals[0], end_ns=terminal["peak_read_finished_ns"])
        if result["cgroup_intervals"] != [cg_interval]: raise ValueError("terminal peak boundary differs")
        controller = result["cgroup_controller"]
        if (controller["machine"] != "x86_64" or not controller["kernel_release"] or not controller["kernel_version"]
            or str(uuid.UUID(controller["boot_id"])) != controller["boot_id"]):
            raise ValueError("invalid kernel/controller identity")
        mounts = [l for l in controller["mountinfo"].splitlines() if " - cgroup2 " in l]
        if len(mounts) != 1 or mounts[0].split()[3:5] != ["/", "/sys/fs/cgroup"]:
            raise ValueError("invalid controller mount identity")
        controller_hash = hashlib.sha256(json.dumps(controller, sort_keys=True).encode()).hexdigest()
        identity = result["cgroup_initial"]["identity"]
        parent_identity = controller["parent_identity"]
        for i in (identity, parent_identity):
            if any(type(i[k]) is not int or i[k] <= 0 for k in ("device", "inode")):
                raise ValueError("invalid cgroup device/inode")
        reads = [result["cgroup_initial"], *(c["cgroup"] for c in cycles), terminal, result["cgroup_final"]]
        for raw in reads:
            if raw["identity"] != identity or raw["controller_sha256"] != controller_hash or raw["parent"]["identity"] != parent_identity:
                raise ValueError("cgroup/controller/parent identity changed")
            values(raw)
        parent_initial = result["cgroup_parent_initial"]
        parent_values(parent_initial, 0)
        if (parent_initial["identity"] != parent_identity or integer(parent_initial["files"]["memory.current"])
            or integer(parent_initial["files"]["memory.peak"])
            or counters(parent_initial["files"]["cgroup.stat"], ("nr_dying_descendants",))["nr_dying_descendants"]):
            raise ValueError("parent is not fresh")
        birth = json.loads((directory/"native-launch.json").read_text())
        validate_birth(birth, identity)
        if birth != result["cgroup_birth"]: raise ValueError("cgroup birth receipt changed")
        times = [result["command_launch_ns"], result["cgroup_initial"]["finished_ns"], birth["clone_requested_ns"],
                 birth["ready_ns"], birth["exec_handshake_ns"], cycles[0]["start_ns"]]
        if any(type(t) is not int or t < 0 for t in times) or times != sorted(times):
            raise ValueError("birth/launch clocks reversed")
        if (result["root_identity"]["pid"] != birth["child_pid"]
            or not result["root_identity"]["identity"].startswith(controller["boot_id"] + ":" + str(birth["child_pid"]) + ":")
            or type(result["native_controller_pid"]) is not int or result["native_controller_pid"] <= 0
            or result["native_controller_pid"] == birth["child_pid"]):
            raise ValueError("root identity differs from measured child")
        binding = json.loads((directory/"launch-binding.json").read_text())
        if (binding != result["launch_binding"] or binding["command"] != result["argv"] or not binding["command"]
            or not Path(binding["command"][0]).is_absolute() or binding["identity"] != identity or binding["controller_uid"] != 0
            or not Path(binding["launcher"]).is_absolute() or len(binding["launcher_sha256"]) != 64):
            raise ValueError("launch binding changed")
        for phase in (result["cgroup_uid_before"], result["cgroup_removed"]["uid_after"]):
            if phase != {"uid":65534, "processes":[]}: raise ValueError("workload UID not exclusive")
        period = int(result["interval_ms"] * 1_000_000)
        if not math.isfinite(result["interval_ms"]) or period <= 0: raise ValueError("invalid sampling interval")
        previous = None
        for cycle in cycles:
            start, end, scheduled = (cycle[k] for k in ("start_ns", "end_ns", "scheduled_ns"))
            if (any(type(cycle[k]) is not int or cycle[k] < 0 for k in ("start_ns", "end_ns", "scheduled_ns", "duration_ns"))
                or not birth["clone_requested_ns"] <= scheduled <= start <= end or cycle["duration_ns"] != end-start
                or cycle["interval_ms"] != result["interval_ms"] or type(cycle["missed_deadline"]) is not bool
                or cycle["missed_deadline"] != (end > scheduled+period)):
                raise ValueError("cycle timing mismatch")
            if previous and scheduled != max(previous["scheduled_ns"] + period, previous["end_ns"]):
                raise ValueError("cycle schedule mismatch")
            if cycle["cgroup"]["peak_read_finished_ns"] <= terminal["peak_read_finished_ns"]:
                f = cycle["cgroup"]["files"]
                if (str(birth["child_pid"]) not in f["cgroup.procs"].split()
                    or counters(cycle["cgroup"]["parent"]["files"]["cgroup.events"], ("populated",))["populated"] != 1):
                    raise ValueError("measured root/parent not live before terminal boundary")
            for record in cycle["processes"]:
                raw = record["linux_memory"]
                if not start <= raw["read_started_ns"] <= raw["read_finished_ns"] <= end: raise ValueError("diagnostic process read outside cycle")
                try: rss, pss, source = analysis["linux_memory_values"](record)
                except (ValueError, KeyError, IndexError):
                    rss, pss, source = None, None, None
                    if not record.get("memory_error"): raise ValueError("unavailable diagnostic read lacks error")
                if (record.get("rss_bytes"), record.get("pss_bytes"), record.get("memory_source")) != (rss, pss, source):
                    raise ValueError("diagnostic memory differs from raw reads")
            if cycle["aggregates"] != analysis["totals"](cycle["processes"], not cycle["all_enumeration_errors"]):
                raise ValueError("diagnostic aggregate differs")
            previous = cycle
        if (str(birth["child_pid"]) not in terminal["files"]["cgroup.procs"].split()
            or counters(terminal["parent"]["files"]["cgroup.events"], ("populated",))["populated"] != 1):
            raise ValueError("root left terminal retained context")
        metric = estimate(cycles, cg_interval, acks[-1], period, birth["clone_requested_ns"])
        if metric != result["cgroup_estimate"]: raise ValueError("cgroup estimate differs from raw reads")
        final = result["cgroup_final"]
        if (values(result["cgroup_initial"]) != (0,0,0) or values(final)[2] != 0
            or result["cgroup_last_read"] != final or final["started_ns"] < acks[-1]["acknowledged_ns"]):
            raise ValueError("cgroup launch/cleanup mismatch")
        removed = result["cgroup_removed"]
        if (removed["status"] != "removed" or removed["identity"] != identity or removed["path_absent"] is not True
            or removed["protected_workload"] is not True or removed["visible_children"] or removed["at_ns"] < final["finished_ns"]):
            raise ValueError("cgroup removal proof incomplete")
        census = removed["census"]
        descendants = counters(census["cgroup.stat"], ("nr_descendants", "nr_dying_descendants"))
        if (set(census) != {"cgroup.events", "cgroup.procs", "cgroup.stat"} or census["cgroup.procs"].strip()
            or any(counters(census["cgroup.events"], ("populated", "frozen")).values())
            or descendants["nr_descendants"] or descendants["nr_dying_descendants"]):
            raise ValueError("owned cgroup was not empty for removal")
        after = removed["parent_after"]
        parent_values(after, 0)
        if (after["identity"] != parent_identity
            or counters(after["files"]["cgroup.stat"], ("nr_dying_descendants",))["nr_dying_descendants"] > 1):
            raise ValueError("parent removal census mismatch")
        if result["child_exit_status"] != 0 or result["timed_out"] or any(result[k] for k in ("errors", "survivors_at_drain_deadline", "cleanup_remaining")):
            raise ValueError("cgroup proposal execution/cleanup failed")
        return dict(status="verified-proposal", memory_method=METHOD, metric=metric, methodology_accepted=False)
    except (KeyError, TypeError, IndexError, AttributeError, OverflowError) as error:
        raise ValueError("incomplete cgroup proposal evidence") from error
