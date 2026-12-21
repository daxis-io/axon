"""Read-only join for the pinned stock width-one fixture."""
import re

from relay_gate import Assignment, require

JOB = re.compile(r"\bJob submitted: \[([A-Za-z0-9]{1,32})\]$")
TRACE = re.compile(
    r" TRACE ballista_scheduler::state::task_manager\] With task details "
    r"\[TaskDescription\[session_id: [^,]+,job: ([A-Za-z0-9]{1,32}), "
    r"stage: (\d+)\.(\d+), task_id: (\d+), task attempt (\d+)\]$"
)
LAUNCH = re.compile(
    r' DEBUG ballista_scheduler::state::task_manager\] Launching multi task on executor '
    r'"([^"]+)" for \["([A-Za-z0-9]{1,32})/(\d+)/\[(\d+)\]"\]$'
)


def submitted(lines):
    jobs = [m[1] for line in lines if (m := JOB.search(line))]
    require(len(jobs) <= 1, "multiple_submitted_jobs")
    return next(iter(jobs), None)


def observe(lines, job, stage_view, seen):
    """Return None for unfinished observation, or one scheduler-derived assignment."""
    scan = [s for s in stage_view["stages"] if s["stage_status"] == "Running"
            and re.search(r"(?m)^\s*AxonWasmScan \[0, 1\](?:,.*)?$", s.get("stage_plan") or "")]
    require(len(scan) <= 1, "ambiguous_scan_stage")
    if not scan:
        return None
    stage = int(scan[0]["stage_id"])
    tasks = scan[0]["tasks"]
    running = [t for t in tasks if t["status"] == "Running"]
    done = [t for t in tasks if t["status"] == "Successful"]
    require(len(running) <= 1 and len(tasks) == len(running) + len(done),
            "not_serial_or_failed_scan")
    require(all(len(t["partition_id"]) == 1 and type(t["id"]) is int for t in tasks),
            "not_singleton_scan")
    require(len({t["id"] for t in tasks}) == len(tasks), "duplicate_task_slot")
    if not running:
        return None
    task = running[0]
    part, = task["partition_id"]
    require(type(part) is int and part in {0, 1} and part not in seen,
            "unexpected_scan_partition")
    require([t["partition_id"][0] for t in done] == sorted(seen), "unattributed_prior_scan")
    prepare = [(i, int(m[3]), int(m[5])) for i, line in enumerate(lines)
               if (m := TRACE.search(line)) and m[1] == job
               and int(m[2]) == stage and int(m[4]) == task["id"]]
    launch = [(i, m[1]) for i, line in enumerate(lines) if (m := LAUNCH.search(line))
              and m[2] == job and int(m[3]) == stage and int(m[4]) == task["id"]]
    require(len(prepare) <= 1 and len(launch) <= 1, "duplicate_scheduler_evidence")
    if not prepare or not launch:
        return None
    (trace_line, epoch, attempt), = prepare
    (push_line, executor), = launch
    require(trace_line < push_line and executor == "ax-e1", "wrong_executor_or_log_order")
    return Assignment(job, stage, epoch, task["id"], attempt, part, task["scheduled_time"])
