"""Qualification-only owned-process sampler; peaks are sampled, never allocation ownership.

The child writes flushed JSON lines to AXON_QUALIFICATION_MARKERS after verified
terminal cleanup and after retaining the same live session/context for 5 seconds.
The child keeps its context alive until the final marker is acknowledged in
AXON_QUALIFICATION_ACKS. Cadence is provisional until overhead is measured.
"""
import argparse
from contextlib import nullcontext
import ctypes
import errno
import functools
import json
import math
import os
from pathlib import Path
import resource
import select
import signal
import statistics
import subprocess
import sys
import time


def linux_stat(line, boot_id):
    end = line.rindex(")")
    pid = int(line[:line.index("(")].strip())
    fields = line[end + 1:].split()
    return dict(pid=pid, ppid=int(fields[1]), comm=line[line.index("(") + 1:end],
                identity=f"{boot_id}:{pid}:{fields[19]}", state=fields[0], num_threads=int(fields[17]))


class LinuxDisappearanceTrace:
    """Bounded lifetime evidence only; never supplies memory or ownership."""
    def __init__(self, boot_id, known):
        self.boot_id = boot_id
        self.candidates = {int(identity.split(":")[1]) for identity in known}
        self.known = set(known)
        self.rows, self.fds = {}, {}
        self.attempts = 0

    def __enter__(self):
        return self

    def __exit__(self, *_):
        error = None
        for fd in self.fds.values():
            try:
                os.close(fd)
            except OSError as failure:
                error = failure
        self.fds.clear()
        if error is not None:
            raise error

    @staticmethod
    def read(path, tasks=False):
        result = dict(path=str(path), read_started_ns=time.monotonic_ns())
        try:
            result["tasks" if tasks else "stat"] = sorted(p.name for p in path.iterdir()) if tasks else path.read_text()
        except OSError as error:
            result.update(type=type(error).__name__, errno=error.errno, error=str(error))
        result["read_finished_ns"] = time.monotonic_ns()
        return result

    def observe(self, record, line, at_ns):
        pid, identity = record["pid"], record["identity"]
        if pid in self.rows:
            return
        if len(self.rows) >= 4096:
            raise ValueError("diagnostic enumeration budget exceeded")
        row = dict(identity=identity, pid=pid, ppid=record["ppid"], enumeration_stat=line,
                   enumerated_at_ns=at_ns, identity_bound=False)
        self.rows[pid] = row
        if identity not in self.known and record["ppid"] not in self.candidates:
            row["binding_error"] = "not an enumerated owned-tree candidate"
            return
        self.candidates.add(pid)
        if self.attempts >= 128:
            row["descriptor_budget_exceeded"] = True
            return
        self.attempts += 1
        row["pidfd_open_started_ns"] = time.monotonic_ns()
        try:
            fd = os.pidfd_open(pid)
        except OSError as error:
            row["binding_error"] = dict(type=type(error).__name__, errno=error.errno, error=str(error),
                                        at_ns=time.monotonic_ns())
            return
        row["pidfd_opened_at_ns"] = time.monotonic_ns()
        try:
            binding = self.read(Path(f"/proc/{pid}/stat"))
            row["binding_read"] = binding
            if "stat" not in binding:
                row["binding_error"] = binding
                return
            row["binding_stat"] = binding["stat"]
            try:
                current = linux_stat(binding["stat"], self.boot_id)
            except (ValueError, IndexError) as error:
                row["binding_error"] = str(error)
                return
            if current["identity"] != identity or current["pid"] != pid:
                row["binding_error"] = "identity changed after pidfd acquisition"
                return
            row["identity_bound"] = True
            self.fds[identity] = fd
        finally:
            if not row["identity_bound"]:
                os.close(fd)

    def evidence(self, record):
        row = self.rows[record["pid"]]
        if row["identity"] != record["identity"]:
            raise ValueError("diagnostic enumeration identity changed")
        parent = self.rows.get(record["ppid"])
        row["parent_enumeration"] = (dict(stat=parent["enumeration_stat"], identity=parent["identity"],
                                           at_ns=parent["enumerated_at_ns"]) if parent else None)
        return row

    def failed_read(self, record, error):
        row = self.evidence(record)
        row["first_state_error"] = dict(type=type(error).__name__, errno=getattr(error, "errno", None),
                                       path=f'/proc/{record["pid"]}/stat', error=str(error),
                                       at_ns=time.monotonic_ns())
        if not isinstance(error, OSError) or error.errno != errno.ENOENT:
            return
        parent = self.read(Path(f'/proc/{record["ppid"]}/stat'))
        parent["identity_matches_enumeration"] = False
        if "stat" in parent:
            try:
                current = linux_stat(parent["stat"], self.boot_id)
                parent["identity"] = current["identity"]
                parent["identity_matches_enumeration"] = bool(row["parent_enumeration"] and
                    current["identity"] == row["parent_enumeration"]["identity"])
            except (ValueError, IndexError) as failure:
                parent["parse_error"] = str(failure)
        row["parent_reread"] = parent
        row["absence_checks"] = []
        for _ in range(2):
            check = dict(started_ns=time.monotonic_ns(), pidfd_events=None)
            fd = self.fds.get(record["identity"])
            if fd is not None:
                poll = select.poll()
                try:
                    poll.register(fd, select.POLLIN)
                    check["pidfd_events"] = poll.poll(0)
                except OSError as failure:
                    check["pidfd_error"] = dict(errno=failure.errno, error=str(failure))
            check["poll_finished_ns"] = time.monotonic_ns()
            check["reads"] = [self.read(Path(f'/proc/{record["pid"]}/stat')),
                              self.read(Path(f'/proc/{record["pid"]}/task'), tasks=True)]
            check["finished_ns"] = time.monotonic_ns()
            row["absence_checks"].append(check)


def mac_ps(line):
    fields = line.strip().split(None, 8)
    if len(fields) != 9:
        raise ValueError("malformed ps process row")
    pid, ppid, rss = map(int, fields[:3])
    start = " ".join(fields[3:8])
    return dict(pid=pid, ppid=ppid, rss_bytes=rss * 1024, pss_bytes=None,
                executable=fields[8], comm=Path(fields[8]).name,
                identity=f"{pid}:{start}:{fields[8]}", pss_unavailable="macOS ps does not expose PSS")


# Public macOS SDK sys/proc_info.h layouts. Check exact return sizes at the ABI.
class MacBsdInfo(ctypes.Structure):
    _fields_ = [(name, ctypes.c_uint32) for name in (
        'pbi_flags', 'pbi_status', 'pbi_xstatus', 'pbi_pid', 'pbi_ppid', 'pbi_uid',
        'pbi_gid', 'pbi_ruid', 'pbi_rgid', 'pbi_svuid', 'pbi_svgid', 'rfu_1')]
    _fields_ += [('pbi_comm', ctypes.c_char * 16), ('pbi_name', ctypes.c_char * 32)]
    _fields_ += [(name, ctypes.c_uint32) for name in (
        'pbi_nfiles', 'pbi_pgid', 'pbi_pjobc', 'e_tdev', 'e_tpgid')]
    _fields_ += [('pbi_nice', ctypes.c_int32), ('pbi_start_tvsec', ctypes.c_uint64),
                 ('pbi_start_tvusec', ctypes.c_uint64)]


class MacTaskInfo(ctypes.Structure):
    _fields_ = [('virtual_size', ctypes.c_uint64), ('resident_size', ctypes.c_uint64),
                ('times', ctypes.c_uint64 * 4), ('counters', ctypes.c_int32 * 12)]


class MacTaskAllInfo(ctypes.Structure):
    _fields_ = [('bsd', MacBsdInfo), ('task', MacTaskInfo)]


@functools.cache
def mac_libproc():
    lib = ctypes.CDLL('/usr/lib/libproc.dylib', use_errno=True)
    lib.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    lib.proc_pidinfo.restype = ctypes.c_int
    lib.proc_pidpath.argtypes = [ctypes.c_int, ctypes.c_void_p, ctypes.c_uint32]
    lib.proc_pidpath.restype = ctypes.c_int
    return lib


def mac_start_identity(pid, info):
    if info.pbi_pid != pid or info.pbi_start_tvsec == 0 or info.pbi_start_tvusec >= 1_000_000:
        raise ValueError('invalid macOS precise process identity')
    return f'{pid}:{info.pbi_start_tvsec}:{info.pbi_start_tvusec}'


def mac_process_info(pid, include_memory=False):
    lib = mac_libproc()
    info = MacTaskAllInfo() if include_memory else MacBsdInfo()
    ctypes.set_errno(0)
    count = lib.proc_pidinfo(pid, 2 if include_memory else 3, 0, ctypes.byref(info), ctypes.sizeof(info))
    if count != ctypes.sizeof(info):
        raise OSError(ctypes.get_errno(), 'incomplete macOS process info')
    bsd = info.bsd if include_memory else info
    path = ctypes.create_string_buffer(4096)
    if lib.proc_pidpath(pid, path, len(path)) <= 0:
        raise OSError(ctypes.get_errno(), 'macOS executable identity unavailable')
    result = dict(identity=mac_start_identity(pid, bsd), ppid=bsd.pbi_ppid,
                  executable=os.fsdecode(path.value), identity_source='libproc microsecond start time')
    if include_memory:
        result.update(rss_bytes=info.task.resident_size, pss_bytes=None,
                      pss_unavailable='macOS libproc does not expose PSS')
    return result


def owned_processes(snapshot, known, owned_executable_root=None):
    if owned_executable_root:
        for process in snapshot:
            executable = process.get('executable') or ''
            if executable.startswith(str(owned_executable_root) + os.sep):
                process['ownership'] = 'exclusive_executable_root'
                known.add(process['identity'])
    selected = {p["pid"]: p for p in snapshot if p["identity"] in known}
    while True:
        added = [p for p in snapshot if p["pid"] not in selected and p["ppid"] in selected]
        if not added:
            break
        selected.update((p["pid"], p) for p in added)
        known.update(p["identity"] for p in added)
    return list(selected.values())


def totals(records, snapshot_complete):
    result = dict(process_count=len(records), unknown_role_count=sum(p["role"] == "unknown" for p in records))
    for scope, processes in [("tree", records), ("known_browser", [p for p in records if p["role"] == "browser"])]:
        for metric in ("rss_bytes", "pss_bytes"):
            values = [p.get(metric) for p in processes]
            partial = sum(v for v in values if v is not None)
            complete = snapshot_complete and bool(processes) and all(v is not None for v in values)
            result[f"partial_{scope}_{metric}"] = partial
            result[f"{scope}_{metric}"] = partial if complete else None
    return result


def retained_intervals(markers):
    starts, intervals = {}, []
    for marker in markers:
        if not isinstance(marker, dict) or any(not isinstance(marker.get(k), str) or not marker[k] for k in ("event", "execution_id", "writer_id")):
            raise ValueError("marker requires nonempty event/execution/writer strings")
        if any(type(marker.get(k)) is not int or marker[k] < 0 for k in ("emitted_ns", "received_ns")):
            raise ValueError("marker requires nonnegative integer monotonic timestamps")
        event, execution = marker["event"], marker["execution_id"]
        if event == "terminal_cleanup_complete":
            if execution in starts:
                raise ValueError("duplicate cleanup marker")
            if len(starts) != len(intervals):
                raise ValueError("overlapping retained intervals; use one marker for the complete concurrent workload")
            if not isinstance(marker.get("writer_id"), str) or not marker["writer_id"]:
                raise ValueError("marker requires a writer identity")
            if type(marker.get("emitted_ns")) is not int:
                raise ValueError("marker requires monotonic emitted_ns")
            starts[execution] = marker
        elif event == "retained_interval_complete":
            if execution not in starts or any(i["execution_id"] == execution for i in intervals):
                raise ValueError("retained marker lacks unique cleanup marker")
            start = starts[execution]
            if marker.get("holds_context_until_ack") is not True:
                raise ValueError("retained marker requires context hold through acknowledgement")
            if marker.get("writer_id") != start["writer_id"] or type(marker.get("emitted_ns")) is not int:
                raise ValueError("retained marker must use the same monotonic writer")
            if marker["emitted_ns"] - start["emitted_ns"] < 5_000_000_000:
                raise ValueError("retained interval shorter than five seconds")
            if marker["received_ns"] <= start["received_ns"]:
                raise ValueError("non-increasing marker receipts")
            intervals.append(dict(execution_id=execution, start_ns=start["received_ns"], end_ns=marker["received_ns"]))
        else:
            raise ValueError("unknown qualification marker")
    if not intervals or len(intervals) != len(starts):
        raise ValueError("incomplete retained interval markers")
    return intervals



def estimates(cycles, intervals, period_ns, command_launch_ns, required_browser_executables=()):
    results = []
    for interval in intervals:
        relevant = [c for c in cycles if c["end_ns"] <= interval["end_ns"]]
        retained = [c for c in relevant if c["start_ns"] >= interval["start_ns"]]
        gaps = [b["start_ns"]-a["start_ns"] for a,b in zip(relevant, relevant[1:])]
        boundary_ok = (bool(retained) and retained[0]["start_ns"] - interval["start_ns"] <= 2*period_ns
                       and interval["end_ns"] - retained[-1]["end_ns"] <= 2*period_ns
                       and relevant[0]["start_ns"] - command_launch_ns <= 2*period_ns) if relevant else False
        schedule_ok = (boundary_ok and not any(c["missed_deadline"] or c["duration_ns"] > period_ns for c in relevant)
                       and not any(g > 2*period_ns for g in gaps))
        roles_ok = all(set(required_browser_executables) <= {
            Path(p.get('executable') or '').name for p in c.get('processes', []) if p.get('role') == 'browser'
        } for c in retained)
        metrics = {}
        for name in ("tree_rss_bytes", "tree_pss_bytes", "known_browser_rss_bytes", "known_browser_pss_bytes"):
            metric_cycles = relevant
            peak_scope = "command launch through retained end"
            if name.startswith("known_browser"):
                first = next((i for i,c in enumerate(relevant) if c["aggregates"][name] is not None), len(relevant))
                metric_cycles = relevant[first:]
                peak_scope = "first observed known-browser cycle through retained end"
            complete = bool(metric_cycles) and all(c["aggregates"][name] is not None for c in metric_cycles)
            complete = complete and all(c["aggregates"][name] is not None for c in retained)
            valid = schedule_ok and complete and roles_ok and len(retained) >= 10
            if valid:
                peak = max(metric_cycles, key=lambda c: c["aggregates"][name])
                metrics[name] = dict(peak_scope=peak_scope, sampled_peak=peak["aggregates"][name], peak_cycle_start_ns=peak["start_ns"],
                    retained_median=statistics.median(c["aggregates"][name] for c in retained),
                    final_retained_sample=retained[-1]["aggregates"][name], retained_sample_count=len(retained))
            else:
                metrics[name] = dict(peak_scope=peak_scope, sampled_peak=None, retained_median=None, retained_sample_count=len(retained),
                                     reason="cadence overrun/gap, incomplete metric, missing required browser roles, or fewer than ten retained cycles")
        results.append(dict(execution_id=interval["execution_id"], peak_scope="command launch through retained end", metrics=metrics))
    return results

def snapshot(boot_id, ps_cost=None, identity_pids=(), identity_root=None, trace=None):
    if sys.platform == "darwin":
        env = dict(os.environ, LC_ALL="C")
        started = time.monotonic_ns()
        output = subprocess.check_output(["ps", "-axo", "pid=,ppid=,rss=,lstart=,comm="], env=env, text=True, timeout=5)
        if ps_cost is not None:
            ps_cost.append(time.monotonic_ns() - started)
        records = [mac_ps(line) for line in output.splitlines() if line.strip()]
        # Inspect only the owned tree/private runtime: libproc denies access to
        # unrelated system processes. Never fall back to coarse IDs for owned work.
        candidates = owned_processes(records, {p['identity'] for p in records if p['pid'] in identity_pids}, identity_root)
        errors, exited = [], set()
        for record in candidates:
            try:
                record.update(mac_process_info(record['pid']))
            except OSError as error:
                if error.errno == errno.ESRCH:
                    exited.add(record['pid'])
                else:
                    errors.append(dict(pid=record['pid'], error=str(error)))
            except ValueError as error:
                errors.append(dict(pid=record['pid'], error=str(error)))
        return [p for p in records if p['pid'] not in exited], errors
    records, errors = [], []
    for path in Path("/proc").iterdir():
        if not path.name.isdigit():
            continue
        try:
            line = (path / "stat").read_text()
            at_ns = time.monotonic_ns() if trace is not None else None
            record = linux_stat(line, boot_id)
            records.append(record)
            if trace is not None:
                trace.observe(record, line, at_ns)
        except FileNotFoundError:
            continue
        except (OSError, ValueError) as error:
            errors.append(dict(pid=int(path.name), error=type(error).__name__))
    return records, errors


def linux_memory_values(record):
    """Derive address-space RSS/PSS only from retained Linux read evidence."""
    raw = record["linux_memory"]
    boot = record["identity"].split(":")[0]
    states = [linux_stat(raw[key], boot) for key in ("stat_before", "stat_after")]
    if any(p["identity"] != record["identity"] or p["pid"] != record["pid"] for p in states):
        raise ValueError("PID identity changed during sample")
    if "smaps_rollup" in raw:
        if "smaps_error" in raw:
            raise ValueError("conflicting smaps evidence")
        values = {}
        for line in raw["smaps_rollup"].splitlines():
            fields = line.split()
            if fields and fields[0] in ("Rss:", "Pss:"):
                if len(fields) != 3 or fields[2] != "kB" or fields[0] in values or not fields[1].isdigit():
                    raise ValueError("invalid smaps memory field")
                values[fields[0]] = int(fields[1]) * 1024
        return values["Rss:"], values["Pss:"], "smaps_rollup"
    error = raw.get("smaps_error", {})
    if error.get("errno") != errno.ESRCH or error.get("type") != "ProcessLookupError" or error.get("path") != f'/proc/{record["pid"]}/smaps_rollup':
        raise ValueError("smaps unavailable without terminal proof")
    # An exited leader can still have live siblings. Require both full task
    # censuses to contain only this same, already-owned zombie leader.
    for key in ("tasks_before", "tasks_after"):
        tasks = raw[key]
        if set(tasks) != {str(record["pid"])}:
            raise ValueError("terminal task census is not a singleton")
        states.append(linux_stat(tasks[str(record["pid"])], boot))
    if any(p["identity"] != record["identity"] or p["state"] != "Z" or p["num_threads"] != 1 for p in states):
        raise ValueError("terminal identity or thread state changed")
    if raw["statm"].split() != ["0"] * 7:
        raise ValueError("terminal statm is not seven zero fields")
    return 0, 0, "terminal_zombie"


def verify_raw_memory(directory, result):
    """Recompute receipts; older samples lacking raw evidence cannot qualify."""
    try:
        directory = Path(directory)
        if "memory_method" in result or (directory/"native-launch.json").exists():
            raise ValueError("cgroup proposal cannot qualify legacy memory")
        if result.get("diagnostic_only") or result.get("measurement_mode") == "linux-disappearance-diagnostic" or (directory / "diagnostics.jsonl").exists():
            raise ValueError("diagnostic evidence cannot qualify memory")
        read_rows = lambda name: [json.loads(line) for line in (directory / name).read_text().splitlines()]
        cycles = read_rows("samples.jsonl")
        if any("cgroup" in c for c in cycles): raise ValueError("cgroup proposal cannot qualify legacy memory")
        markers, acks = read_rows("markers.jsonl"), read_rows("acks.jsonl")
        if result["platform"] != "linux" or not cycles or acks != result["markers"]:
            raise ValueError("missing Linux raw evidence or marker mismatch")
        if markers != [{k: v for k, v in ack.items() if k != "received_ns"} for ack in acks]:
            raise ValueError("marker acknowledgement mismatch")
        intervals = retained_intervals(acks)
        if intervals != result["retained_intervals"]:
            raise ValueError("retained intervals differ from markers")
        period = int(result["interval_ms"] * 1_000_000)
        if period <= 0:
            raise ValueError("invalid sampling period")
        previous = None
        for cycle in cycles:
            for key in ("start_ns", "end_ns", "scheduled_ns", "duration_ns"):
                if type(cycle[key]) is not int or cycle[key] < 0:
                    raise ValueError("invalid cycle clock")
            start, end, scheduled = (cycle[k] for k in ("start_ns", "end_ns", "scheduled_ns"))
            if not result["command_launch_ns"] <= scheduled <= start <= end or cycle["duration_ns"] != end-start:
                raise ValueError("cycle duration or ordering mismatch")
            if previous and scheduled != max(previous["scheduled_ns"] + period, previous["end_ns"]):
                raise ValueError("cycle schedule mismatch")
            if cycle["interval_ms"] != result["interval_ms"] or type(cycle["missed_deadline"]) is not bool or cycle["missed_deadline"] != (end > scheduled + period):
                raise ValueError("cycle cadence mismatch")
            for record in cycle["processes"]:
                raw = record["linux_memory"]
                if any(type(raw[k]) is not int for k in ("read_started_ns", "read_finished_ns")) or not start <= raw["read_started_ns"] <= raw["read_finished_ns"] <= end:
                    raise ValueError("process read outside cycle")
                try:
                    rss, pss, source = linux_memory_values(record)
                except (ValueError, KeyError, IndexError):
                    rss, pss, source = None, None, None
                    if not record.get("memory_error"):
                        raise ValueError("unavailable read lacks error")
                if (record.get("rss_bytes"), record.get("pss_bytes"), record.get("memory_source")) != (rss, pss, source):
                    raise ValueError("process memory differs from raw reads")
                executable = record.get("executable")
                role = "browser" if executable and Path(executable).name in result["browser_executable_allowlist"] else "unknown"
                if record["role"] != role:
                    raise ValueError("browser classification mismatch")
            aggregate = totals(cycle["processes"], not cycle["all_enumeration_errors"])
            if cycle["aggregates"] != aggregate:
                raise ValueError("cycle aggregate mismatch")
            previous = cycle
        for ack in acks:
            if ack["emitted_ns"] > ack["received_ns"] or not any(c["start_ns"] <= ack["received_ns"] <= c["end_ns"] for c in cycles):
                raise ValueError("marker receipt outside cycle")
        computed = estimates(cycles, intervals, period, result["command_launch_ns"], result["required_browser_executables"])
        if computed != result["estimates"]:
            raise ValueError("estimates differ from raw cycles")
    except (OSError, KeyError, TypeError, IndexError, ValueError) as error:
        raise ValueError("memory raw verification: " + str(error)) from error


def memory(record, browsers, trace=None):
    if sys.platform == 'darwin':
        try:
            current = mac_process_info(record['pid'], include_memory=True)
            if current['identity'] != record['identity'] or current['executable'] != record['executable']:
                raise ValueError('PID identity changed during sample')
            record.update(current)
        except (OSError, ValueError) as error:
            record.update(rss_bytes=None, pss_bytes=None, memory_error=type(error).__name__ + ': ' + str(error))
    elif sys.platform == "linux":
        base = Path("/proc") / str(record["pid"])
        try:
            record["executable"] = os.readlink(base / "exe")
        except OSError as error:
            record["executable"] = None
            record["classification_error"] = type(error).__name__
        raw = dict(read_started_ns=time.monotonic_ns())
        record["linux_memory"] = raw
        try:
            boot = record["identity"].split(":")[0]
            raw["stat_before"] = (base / "stat").read_text()
            before = linux_stat(raw["stat_before"], boot)
            terminal = before["state"] == "Z"
            if terminal:
                raw["tasks_before"] = {p.name: (p / "stat").read_text() for p in (base / "task").iterdir()}
            try:
                raw["smaps_rollup"] = (base / "smaps_rollup").read_text()
            except OSError as error:
                raw["smaps_error"] = dict(type=type(error).__name__, errno=error.errno, path=str(base / "smaps_rollup"))
            if terminal:
                raw["statm"] = (base / "statm").read_text()
                raw["tasks_after"] = {p.name: (p / "stat").read_text() for p in (base / "task").iterdir()}
            raw["stat_after"] = (base / "stat").read_text()
            rss, pss, source = linux_memory_values(record)
            record.update(rss_bytes=rss, pss_bytes=pss, memory_source=source)
        except (OSError, ValueError, KeyError, IndexError) as error:
            if trace is not None and "stat_before" not in raw:
                trace.failed_read(record, error)
            record.update(rss_bytes=None, pss_bytes=None, memory_error=type(error).__name__ + ": " + str(error))
        finally:
            raw["read_finished_ns"] = time.monotonic_ns()
    executable = record.get("executable")
    record["role"] = "browser" if executable and Path(executable).name in browsers else "unknown"
    record["classification_source"] = "executable_basename" if executable else "unavailable"
    return record


def validate_timing(interval_ms, timeout_seconds, drain_seconds):
    if (not all(math.isfinite(v) for v in (interval_ms, timeout_seconds, drain_seconds))
        or interval_ms <= 0 or timeout_seconds <= 0 or drain_seconds < 0
        or not math.isfinite(interval_ms * 1_000_000) or interval_ms * 1_000_000 < 1):
        raise ValueError("finite positive interval/timeout and finite nonnegative drain required")


def run(args):
    if not (getattr(args, "linux_cgroup_parent", None) or getattr(args, "linux_cgroup_launcher", None)):
        return _run(args)
    signals = (signal.SIGINT, signal.SIGTERM)
    saved = {s: signal.getsignal(s) for s in signals}
    def interrupted(signum, _frame):
        for s in signals: signal.signal(s, signal.SIG_IGN)
        raise InterruptedError(f"cgroup proposal signal {signum}")
    try:
        old_mask = signal.pthread_sigmask(signal.SIG_BLOCK, signals)
        try:
            for s in signals: signal.signal(s, interrupted)
        finally: signal.pthread_sigmask(signal.SIG_SETMASK, old_mask)
        return _run(args)
    finally:
        for s, handler in saved.items(): signal.signal(s, handler)


def _run(args):
    cgroup_parent = getattr(args, "linux_cgroup_parent", None)
    cgroup_launcher = getattr(args, "linux_cgroup_launcher", None)
    if cgroup_parent or cgroup_launcher:
        if sys.platform != "linux" or not cgroup_parent or not cgroup_launcher:
            raise ValueError("cgroup proposal requires Linux and both parent/launcher")
        if getattr(args, "linux_disappearance_diagnostic", False):
            raise ValueError("cgroup proposal cannot use diagnostic-only lifetime tracing")
        import linux_cgroup_memory as cgroup_module
    cgroup = None
    diagnostic = getattr(args, "linux_disappearance_diagnostic", False)
    if diagnostic and (sys.platform != "linux" or not hasattr(os, "pidfd_open")):
        raise ValueError("disappearance diagnostic requires Linux pidfd_open")
    if sys.platform not in ("linux", "darwin"):
        raise ValueError("only Linux and macOS are qualified sampler targets")
    validate_timing(args.interval_ms, args.timeout_seconds, args.drain_seconds)
    if not args.command:
        raise ValueError("command required")
    args.output.mkdir(exist_ok=False)
    marker_path = args.output.resolve() / "markers.jsonl"
    marker_path.touch(exist_ok=False)
    ack_path = args.output.resolve() / "acks.jsonl"
    ack_path.touch(exist_ok=False)
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip() if sys.platform == "linux" else None
    env = dict(os.environ, AXON_QUALIFICATION_MARKERS=str(marker_path), AXON_QUALIFICATION_ACKS=str(ack_path))
    markers, errors, survivors, ps_cost = [], [], [], []
    browser_names = set(args.browser_executable)
    owned_root = None
    required_roles = set(args.required_browser_executable)
    if not required_roles <= browser_names:
        raise ValueError('required browser roles must be in the executable allowlist')
    if args.owned_executable_root:
        owned_root = str(args.owned_executable_root.resolve(strict=True))
        if sys.platform != 'darwin' or not Path(owned_root).is_dir() or not required_roles:
            raise ValueError('exclusive runtime ownership requires macOS, a private directory and required roles')
        preflight, preflight_errors = snapshot(boot, ps_cost, identity_root=owned_root)
        existing = owned_processes(preflight, set(), owned_root)
        (args.output / 'exclusive-runtime-preflight.json').write_text(json.dumps(dict(root=owned_root, matching=existing, errors=preflight_errors), indent=2) + '\n')
        if existing or preflight_errors:
            raise ValueError('exclusive runtime already running or inventory incomplete')
    start = time.monotonic()
    usage_start = resource.getrusage(resource.RUSAGE_SELF)
    with (args.output / "stdout.log").open("xb") as stdout, (args.output / "stderr.log").open("xb") as stderr, (args.output / "samples.jsonl").open("x") as samples, marker_path.open() as marker_stream, ((args.output / "diagnostics.jsonl").open("x") if diagnostic else nullcontext()) as diagnostics:
        command_launch_ns = time.monotonic_ns()
        try:
            if cgroup_parent:
                args.output.chmod(0o755)
                cgroup = cgroup_module.CgroupMemory(cgroup_parent, args.output)
                child, cgroup_birth, launch_binding = cgroup.launch(cgroup_launcher, args.command, env, stdout, stderr, args.output)
            else:
                child = subprocess.Popen(args.command, env=env, stdout=stdout, stderr=stderr, start_new_session=True)
        except BaseException as error:
            if not cgroup_parent and not isinstance(error, OSError): raise
            failure = dict(argv=args.command, child_exit_status=None, errors=[type(error).__name__ + ": " + str(error)],
                           command_launch_ns=command_launch_ns, methodology_accepted=False)
            if diagnostic:
                failure.update(diagnostic_only=True, measurement_mode="linux-disappearance-diagnostic")
            if cgroup_parent:
                failure.update(memory_method=cgroup_module.METHOD, cgroup_estimate=None)
                if cgroup is not None:
                    failure["cgroup_last_read"] = getattr(cgroup, "last_read", None)
                    failure["errors"].extend(getattr(cgroup, "recovery_errors", []))
                    failure["errors"].extend(cgroup.abort())
                    failure["cgroup_removed"] = cgroup.removal
                failure["errors"].extend(getattr(error, "__notes__", []))
                cgroup_module.write_result(args.output/"result.json", failure)
            else: (args.output / "result.json").write_text(json.dumps(failure, indent=2) + "\n")
            return 1
        root = None
        known = set()
        target_pid = cgroup_birth["child_pid"] if cgroup is not None else child.pid
        known_pids = {target_pid}
        marker_pending = ""
        exited_at = None
        next_sample = time.monotonic_ns()
        timed_out = False
        try:
            initial, initial_errors = snapshot(boot, ps_cost, known_pids, owned_root)
            root = next((p for p in initial if p["pid"] == target_pid), None)
            if root is None:
                raise ValueError("target exited before identity capture")
            if any(e['pid'] == target_pid for e in initial_errors):
                raise ValueError('initial process identity unavailable')
            known.add(root["identity"])
            while True:
                cycle_start = time.monotonic_ns()
                with LinuxDisappearanceTrace(boot, known) if diagnostic else nullcontext() as trace:
                    table, table_errors = snapshot(boot, ps_cost, known_pids, owned_root, trace)
                    selected = owned_processes(table, known, owned_root)
                    known_pids.update(p["pid"] for p in selected)
                    relevant_errors = [e for e in table_errors if e["pid"] in known_pids]
                    records = [memory(p, browser_names, trace) for p in selected]
                    diagnostic_rows = [trace.evidence(p) for p in selected] if trace is not None else []
                cgroup_read = cgroup.read() if cgroup is not None else None
                if diagnostics is not None:
                    diagnostics.write(json.dumps(dict(cycle_start_ns=cycle_start, processes=diagnostic_rows,
                                                       pidfd_attempts=trace.attempts)) + "\n")
                    diagnostics.flush()
                marker_pending += marker_stream.read()
                while "\n" in marker_pending:
                    line, marker_pending = marker_pending.split("\n", 1)
                    marker = json.loads(line)
                    marker["received_ns"] = time.monotonic_ns()
                    markers.append(marker)
                    if cgroup is not None:
                        cgroup_module.acknowledge(marker, cgroup, ack_path)
                    else:
                        with ack_path.open("a") as acknowledgements:
                            acknowledgements.write(json.dumps(marker) + "\n")
                ended = time.monotonic_ns()
                report = dict(start_ns=cycle_start, end_ns=ended, duration_ns=ended-cycle_start,
                              interval_ms=args.interval_ms, scheduled_ns=next_sample,
                              missed_deadline=ended > next_sample + int(args.interval_ms * 1_000_000),
                              processes=records, enumeration_errors=relevant_errors, all_enumeration_errors=table_errors,
                              aggregates=totals(records, not table_errors))
                if cgroup is not None:
                    report["cgroup"] = cgroup_read
                samples.write(json.dumps(report) + "\n")
                samples.flush()
                now = time.monotonic()
                if child.poll() is not None and exited_at is None:
                    exited_at = now
                if exited_at is not None and not selected and (cgroup is None or cgroup_module.values(cgroup_read)[2] == 0):
                    break
                if exited_at is not None and now - exited_at >= args.drain_seconds:
                    survivors = [dict(pid=p["pid"], identity=p["identity"]) for p in selected]
                    errors.append("owned descendants survived drain deadline")
                    break
                if now - start >= args.timeout_seconds:
                    timed_out = True
                    errors.append("command timeout")
                    break
                next_sample = max(next_sample + int(args.interval_ms * 1_000_000), ended)
                time.sleep(max(0, (next_sample - time.monotonic_ns()) / 1e9))
        except Exception as error:
            errors.append(type(error).__name__ + ": " + str(error))
        finally:
            if cgroup is not None:
                for s in (signal.SIGINT, signal.SIGTERM): signal.signal(s, signal.SIG_IGN)
            if cgroup is not None and (errors or child.poll() is None):
                try: cgroup.kill()
                except (OSError, ValueError) as error: errors.append("owned cgroup cleanup: " + str(error))
            # The wrapper created this session/process group. Stop only that group.
            if child.poll() is None or survivors:
                for action in (signal.SIGTERM, signal.SIGKILL):
                    try:
                        os.killpg(child.pid, action)
                    except ProcessLookupError:
                        pass
                    except OSError as error:
                        errors.append("owned group cleanup: " + str(error))
                    if action == signal.SIGTERM:
                        try:
                            child.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            pass
            try:
                exit_status = child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                exit_status = None
                errors.append("target survived owned group cleanup")
            cleanup_remaining = []
            cleanup_deadline = time.monotonic() + 2
            try:
                while True:
                    final_table, final_errors = snapshot(boot, ps_cost, known_pids, owned_root)
                    cleanup_remaining = [dict(pid=p["pid"], identity=p["identity"]) for p in owned_processes(final_table, known, owned_root)]
                    known_pids.update(p["pid"] for p in cleanup_remaining)
                    if any(e["pid"] in known_pids for e in final_errors):
                        errors.append("post-cleanup process identity enumeration incomplete")
                    if not cleanup_remaining or time.monotonic() >= cleanup_deadline:
                        break
                    time.sleep(.05)
                if cleanup_remaining:
                    errors.append("tracked identities remain after process-group cleanup; separate groups are not assumed terminated")
            except Exception as error:
                errors.append("post-cleanup verification failed: " + str(error))
            if marker_pending:
                errors.append("incomplete marker line")
            if cgroup is not None:
                try:
                    deadline = time.monotonic() + 2
                    while True:
                        cgroup_final = cgroup.read()
                        if not cgroup_module.values(cgroup_final)[2] or time.monotonic() >= deadline: break
                        time.sleep(.05)
                    if cgroup_module.values(cgroup_final)[2]: errors.append("owned cgroup remains populated")
                except (OSError, ValueError) as error:
                    cgroup_final = cgroup.last_read
                    errors.append("cgroup cleanup verification: " + str(error))
                finally:
                    try: cgroup_removal = cgroup.remove()
                    except (OSError, ValueError) as error:
                        cgroup_removal = None
                        errors.append("cgroup removal failed: " + str(error))
                        errors.extend(cgroup.abort())
    try:
        intervals = retained_intervals(markers)
    except (ValueError, KeyError, TypeError) as error:
        errors.append(str(error))
        intervals = []
    usage_end = resource.getrusage(resource.RUSAGE_SELF)
    result = dict(argv=args.command, platform=sys.platform, interval_ms=args.interval_ms,
                  drain_seconds=args.drain_seconds, timeout_seconds=args.timeout_seconds, root_identity=root,
                  browser_executable_allowlist=args.browser_executable, markers=markers, retained_intervals=intervals,
                  exclusive_executable_root=owned_root, required_browser_executables=sorted(required_roles),
                  child_exit_status=exit_status, timed_out=timed_out, errors=errors, survivors_at_drain_deadline=survivors,
                  cleanup_remaining=cleanup_remaining, command_launch_ns=command_launch_ns,
                  elapsed_seconds=time.monotonic()-start,
                  ps_invocations=len(ps_cost), ps_wall_seconds=sum(ps_cost)/1e9,
                  sampler_self_cpu_excludes_ps=True,
                  sampler_self_cpu_seconds=(usage_end.ru_utime+usage_end.ru_stime)-(usage_start.ru_utime+usage_start.ru_stime),
                  scope="sampled owned-process cycle aggregates; optional private macOS runtime root includes launchd helpers; RSS sums double-count shared pages; Linux PSS preferred; known-browser subtotal is incomplete attribution; per-worker RSS unavailable",
                  limitations="descendants born and orphaned between samples may be unobservable unless included by the exclusive runtime root; peaks remain sampled",
                  methodology_accepted=False)
    if diagnostic:
        result.update(diagnostic_only=True, measurement_mode="linux-disappearance-diagnostic")
    if cgroup is not None:
        result.update(memory_method=cgroup_module.METHOD, cgroup_initial=cgroup.initial,
                      cgroup_final=cgroup_final, cgroup_birth=cgroup_birth, cgroup_last_read=cgroup.last_read,
                      launch_binding=launch_binding, cgroup_intervals=[], cgroup_estimate=None)
        result.update(cgroup_removed=cgroup_removal, cgroup_controller=cgroup.controller,
                      cgroup_parent_initial=cgroup.parent_initial, native_controller_pid=child.pid,
                      cgroup_uid_before=cgroup.uid_before)
        try:
            end_markers = [m for m in markers if m["event"] == "retained_interval_complete"]
            if len(intervals) != 1 or len(end_markers) != 1: raise ValueError("one cgroup retained interval required")
            interval = dict(intervals[0], end_ns=end_markers[0]["cgroup_terminal"]["peak_read_finished_ns"])
            result["cgroup_intervals"] = [interval]
            result["cgroup_estimate"] = cgroup_module.estimate(
                [json.loads(line) for line in (args.output/"samples.jsonl").read_text().splitlines()],
                interval, end_markers[0], int(args.interval_ms*1_000_000), cgroup_birth["clone_requested_ns"])
        except (ValueError, KeyError) as error:
            errors.append("cgroup estimate unavailable: " + str(error))
    cycles = [json.loads(line) for line in (args.output / "samples.jsonl").read_text().splitlines()]
    result["estimates"] = estimates(cycles, intervals, int(args.interval_ms * 1_000_000), command_launch_ns, required_roles)
    durations = sorted(c["duration_ns"] for c in cycles)
    gaps = [b["start_ns"]-a["start_ns"] for a,b in zip(cycles,cycles[1:])]
    p95_position = (len(durations)-1)*.95 if durations else 0
    p95_low = int(p95_position)
    p95 = (durations[p95_low] + (p95_position-p95_low)*(durations[min(p95_low+1,len(durations)-1)]-durations[p95_low])) if durations else None
    result["sampling_summary"] = dict(cycles=len(cycles), missed_deadlines=sum(c["missed_deadline"] for c in cycles),
        duration_p50_ns=statistics.median(durations) if durations else None,
        duration_p95_ns=p95,
        duration_max_ns=max(durations,default=None), max_gap_ns=max(gaps,default=None))
    if cgroup is not None: cgroup_module.write_result(args.output/"result.json", result)
    else: (args.output / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    return exit_status if exit_status is not None and exit_status != 0 else (1 if errors else 0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--interval-ms", type=float, required=True)
    parser.add_argument("--timeout-seconds", type=float, required=True)
    parser.add_argument("--drain-seconds", type=float, default=5)
    parser.add_argument("--browser-executable", action="append", default=[])
    parser.add_argument("--owned-executable-root", type=Path)
    parser.add_argument("--required-browser-executable", action="append", default=[])
    parser.add_argument("--linux-disappearance-diagnostic", action="store_true",
                        help="retain Linux lifetime evidence separately; output cannot qualify measurements")
    parser.add_argument("--linux-cgroup-parent", type=Path, help="predelegated Linux cgroup2 proposal parent")
    parser.add_argument("--linux-cgroup-launcher", type=Path, help="pinned native clone3 launcher for proposal")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    options = parser.parse_args()
    if options.command[:1] == ["--"]:
        options.command = options.command[1:]
    sys.exit(run(options))
