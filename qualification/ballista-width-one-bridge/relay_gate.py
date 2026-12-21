"""Local pre-forward policy only. No HTTP, scheduler observer, or runtime launch."""
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
from tempfile import NamedTemporaryFile

NS = 1_000_000
TABLE = "r2://axon-dist-bench-fixtures/engine-smoke-20261210/paid-revenue/"
OUTPUT = "r2://rows-exchange/rows/"


class Denied(ValueError):
    pass


def require(condition, code):
    if not condition:
        raise Denied(code)


def canonical(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


@dataclass(frozen=True)
class Sample:
    wall_ns: int
    before_ns: int
    after_ns: int

    def offset(self):
        require(0 <= self.before_ns <= self.after_ns, "bad_clock_bracket")
        return (self.wall_ns - self.after_ns, self.wall_ns - self.before_ns)


@dataclass(frozen=True)
class Assignment:
    # Provided only by the separate trusted live scheduler observer.
    query: str
    stage: int
    stage_attempt: int
    task: int
    attempt: int
    partition: int
    scheduled_ms: int

    def task_id(self):
        return f"p{self.partition}-s{self.stage}-{self.stage_attempt}-t{self.task}"


class Gate:
    def __init__(self, run_dir, templates, run_expiry_ms, checkpoint, uncertainty_ms):
        # The isolated operator owns this per-run directory, including the clock attestation.
        self.path = Path(run_dir)
        flags = self.path.lstat()
        require(stat.S_ISDIR(flags.st_mode) and flags.st_uid == os.getuid()
                and flags.st_mode & 0o077 == 0, "not_private_run_dir")
        require(type(run_expiry_ms) is int and run_expiry_ms > checkpoint.wall_ns // NS,
                "invalid_run_expiry")
        require(type(uncertainty_ms) is int and uncertainty_ms >= 0, "unbounded_clock")
        lo, hi = checkpoint.offset()
        require(hi - lo <= uncertainty_ms * NS, "unbounded_clock")
        self.pointer = self.path / "assignment.sha256"
        require(not self.pointer.exists() and not self.pointer.is_symlink(), "old_assignment_pointer")
        self.templates = templates
        self.run_expiry_ms = run_expiry_ms
        self.checkpoint = checkpoint
        self.uncertainty_ms = uncertainty_ms
        self.query = None
        self.seen = set()
        self.failed = False

    def check_time(self, held_since_ns, expiry_ms, current):
        lo, hi = current.offset()
        ref_lo, ref_hi = self.checkpoint.offset()
        u = self.uncertainty_ms * NS
        require(max(hi - ref_lo, ref_hi - lo) <= u, "clock_drift")
        require(self.checkpoint.after_ns <= held_since_ns <= current.before_ns,
                "bad_hold_clock")
        require(current.after_ns - held_since_ns <= 250 * NS, "hold_timeout")
        require(current.wall_ns + u <= (expiry_ms - 10_250) * NS, "missed_forward_cutoff")

    def permit(self, selected, body, held_since_ns, clock):
        """Seal the one assignment. Caller still owns the final check at socket forwarding."""
        require(not self.failed, "run_already_refused")
        try:
            require(isinstance(selected, Assignment), "missing_scheduler_assignment")
            require(re.fullmatch(r"[A-Za-z0-9]{1,32}", selected.query)
                    and (self.query is None or self.query == selected.query), "wrong_query")
            require(type(selected.partition) is int and selected.partition in (0, 1)
                    and selected.partition not in self.seen, "wrong_or_repeated_partition")
            require(all(type(n) is int and 0 <= n <= 0xffffffff for n in
                        (selected.stage, selected.stage_attempt, selected.task, selected.attempt))
                    and selected.stage_attempt == selected.attempt == 0, "unexpected_attempt")
            require(type(selected.scheduled_ms) is int
                    and self.checkpoint.wall_ns // NS <= selected.scheduled_ms, "stale_scheduler_time")
            u = self.uncertainty_ms
            floor = selected.scheduled_ms - u
            expiry = min(self.run_expiry_ms, floor + 10_750)
            current = clock()
            require(selected.scheduled_ms * NS <= current.wall_ns + u * NS, "future_scheduler_time")
            self.check_time(held_since_ns, expiry, current)
            task_id = selected.task_id()
            expected = dict(self.templates[selected.partition], query_id=selected.query,
                            task_id=task_id, attempt=selected.attempt)
            require(isinstance(body, bytes) and 0 < len(body) <= 1_048_576
                    and body == canonical(expected), "request_mismatch")
            record = canonical({
                "table_root": TABLE, "output_root": OUTPUT, "query_id": selected.query,
                "expires_at_ms": expiry, "tasks": [{"partition": selected.partition,
                "task_id": task_id, "attempt": selected.attempt}],
            })
            digest = sha256(record).hexdigest()
            source = self.path / f"{digest}.json"
            with source.open("xb") as handle:
                handle.write(record)
            with NamedTemporaryFile(dir=self.path, prefix=".next-assignment-", delete=False) as handle:
                name = Path(handle.name)
                handle.write((digest + "\n").encode())
            try:
                os.replace(name, self.pointer)
            finally:
                name.unlink(missing_ok=True)
            require(self.pointer.read_text() == digest + "\n"
                    and sha256(source.read_bytes()).hexdigest() == digest, "pin_readback_failed")
            self.check_time(held_since_ns, expiry, clock())
            self.query = selected.query
            self.seen.add(selected.partition)
            return {"assignment_sha256": digest, "send_floor_ms": floor, "expires_at_ms": expiry,
                    "request_sha256": sha256(body).hexdigest()}
        except (ValueError, OSError):
            self.failed = True
            self.pointer.unlink(missing_ok=True)
            raise
