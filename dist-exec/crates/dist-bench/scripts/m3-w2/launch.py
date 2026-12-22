#!/usr/bin/env python3
"""One guarded #301 run against a pre-uploaded, privately approved #289 version."""

import base64
import contextlib
import datetime as dt
import errno
import fcntl
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import posixpath
import re
import shlex
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
from typing import Any
from urllib.parse import urlencode

REVISION = "fe06f1238bb0d64f521ab9e4f37ce3e4328ae35c"
WORK = 600
TAIL = 60
LIFETIME = 900
DRAIN = 180
CLOSEOUT = 540
ROLLBACK_WINDOW = 210
ROLLBACK_BACKOFF = 1
ROLLBACK_OBSERVATION = 10
EMERGENCY_ROLLBACK_RESERVE = 135
REVOCATION_RESERVE = 75
TOKEN_DELETE_TIMEOUT = 6
TOKEN_READBACK_WINDOW = 24
ADMISSION_FLAGS = ("ALLOW_HOSTED", "PRIVATE_M3", "PRIVATE_EXPORT_BOUND")
MAX_JSON = 4 << 20
MODE = "pinned-w2-export"
PROFILE = "/v1/private-export/"
HEX32 = r"[a-f0-9]{32}"
SHA = r"[a-f0-9]{64}"
UUID = r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"
NAME = r"[a-z0-9][a-z0-9-]{0,62}"
TOKEN = r"[!-~]{1,512}"
SCOPES = ("fixture_reader", "result_reader", "control_operator", "w1_reader",
          "door_fixture", "door_exchange", "door_control")
INSTANCE_RESOURCES = {"standard-1": (0.5, 4096, 8000, "8GB"), "standard-2": (1, 6144, 12000, "12GB")}
RETIRE_REASON = "private export launch retired"
# Guest-local mode: inputs are staged on the guest and every run output lands in one fresh directory.
GUEST_INPUT_ROLES = ("benchmark", "front_door", "dataset", "pricing")
GUEST_EXECUTABLE_ROLES = ("benchmark", "front_door")
GUEST_PREPARE_TIMEOUT = 60
# DataFusion spill cap of the retained benchmark (DEFAULT_SPILL_BYTES in dist-bench/src/oracle.rs at fe06f12).
ENGINE_SPILL_BYTES = 4 << 30
# Non-engine writes: receipts, JSON/Markdown outputs, and slack for a partially removed spill tree.
GUEST_OTHER_WRITE_RESERVE = 1 << 30
GUEST_MIN_FREE = ENGINE_SPILL_BYTES + GUEST_OTHER_WRITE_RESERVE
GUEST_PRODUCER = "guest-producer.json"
GUEST_FINALITY = "guest-finality.json"   # helper-owned record, reported only inside the meta frame
GUEST_SUBMISSION = "score.json.submission.json"
GUEST_SCORE_JSON = "score.json"
GUEST_SCORE_MD = "score.md"
GUEST_META = "guest-meta"                 # protocol metadata frame, never a stored receipt
# Caller-visible receipts, in transmission and publication order. The submission precedes everything else.
GUEST_RECEIPTS = {GUEST_SUBMISSION: 64 << 10, GUEST_SCORE_JSON: MAX_JSON, GUEST_SCORE_MD: 1 << 20}
# Expected first usage line of each retained binary's help, checked at preflight through the same descriptor.
GUEST_HELP = {"benchmark": ("run", "Usage: axon-dist-bench run"), "front_door": ("stop", "Usage: axon-front-door stop")}
HELP_ENV = {"PATH": "/usr/bin:/bin", "LC_ALL": "C", "HOME": "/nonexistent", "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_CONFIG_FILE": "/dev/null", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null"}
# Mount table and block-device sysfs locations; overridable so the backing checks are tested off-host.
MOUNTINFO = "/proc/self/mountinfo"
SYS_BLOCK = "/sys/dev/block"
# Stable and independent of the operator budget so a slow or dead transfer cannot consume closeout time.
# Stable and independent of the operator budget so a slow or dead transfer cannot consume closeout time.
RECEIPT_PULL_TIMEOUT = 30
# Own post-closeout phase, armed only after STOP, rollback, drain, and revocation have completed.
RECEIPT_PHASE_TIMEOUT = 60
RECEIPT_STREAM_LIMIT = sum(GUEST_RECEIPTS.values()) + (64 << 10) + 4 * 4096
DIR_READ = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
GUEST_BOOTSTRAP = """import hashlib, sys
path, digest, mode = sys.argv[1:]
with open(path, "rb") as stream:
    source = stream.read(1 << 20)
if hashlib.sha256(source).hexdigest() != digest:
    sys.exit(2)
sys.argv = [path, mode]
exec(compile(source, path, "exec"), {"__name__": "__main__", "__file__": path})
"""


class Refused(Exception):
    pass


def require(ok, step):
    if not ok:
        raise Refused(step)


def matches(value, pattern):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def unique(pairs):
    doc = dict(pairs)
    require(len(doc) == len(pairs), "duplicate JSON key")
    return doc


def decode(data) -> Any:
    require(len(data) <= MAX_JSON, "oversized JSON")
    return json.loads(data, object_pairs_hook=unique)


def encode(doc):
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def now_ms():
    return time.time_ns() // 1_000_000


def iso(ms):
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def expiry(value):
    require(isinstance(value, str) and value.endswith("Z"), "invalid lease expiry")
    return dt.datetime.fromisoformat(value).timestamp() * 1000


def private_file(path):
    require(path.is_absolute() and path.resolve() == path and path.is_file()
            and path.stat().st_uid == os.getuid() and path.stat().st_mode & 0o077 == 0,
            "expected an owned private regular file")
    return path


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_receipt(path, data):
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    sync_directory(path.parent)


def publish_no_clobber(path, data):
    # Link a fsynced temporary file into place: an existing receipt is never replaced.
    temp = path.with_name("." + path.name + ".partial")
    try:
        write_receipt(temp, data)
        os.link(temp, path)
    finally:
        if os.path.lexists(temp):
            os.unlink(temp)
    sync_directory(path.parent)


def canonical_absolute(value):
    return isinstance(value, str) and value.startswith("/") and posixpath.normpath(value) == value


def guest_local(cfg):
    return "inputs" in (cfg.get("guest") or {})


def validate_guest_local(guest):
    # All-or-nothing: an absent contract keeps the shared host-path launch unchanged.
    keys = {"inputs", "run_dir", "min_free_bytes"}
    if not keys.intersection(guest):
        return
    require(keys.issubset(guest), "incomplete guest-local input contract")
    require(isinstance(guest["inputs"], dict) and set(guest["inputs"]) == set(GUEST_INPUT_ROLES),
            "guest-local inputs must name the exact roles")
    for path in (*guest["inputs"].values(), guest["run_dir"]):
        require(canonical_absolute(path), "guest-local paths must be absolute and canonical")
    require(type(guest["min_free_bytes"]) is int and GUEST_MIN_FREE <= guest["min_free_bytes"] <= 1 << 40,
            "guest scratch floor must cover the engine spill cap plus the non-engine reserve")


def unescape_mount(value):
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), value)


def parse_mountinfo(text):
    # Strict on the documented mandatory shape: mount ID, parent ID, device, root, mount point, and per-mount options,
    # then " - " and exactly three superblock tokens (fstype, source, superopts). Optional tag:value fields between
    # the options and the separator are allowed and ignored. Rows are kept in kernel order: later means topmost.
    rows = []
    for order, line in enumerate(text.splitlines()):
        left, separator, right = line.partition(" - ")
        require(separator == " - ", "mount table row lacks its superblock separator")
        fields, tail = left.split(), right.split()
        require(len(fields) >= 6 and fields[0].isdigit() and fields[1].isdigit()
                and re.fullmatch(r"\d+:\d+", fields[2]) is not None and fields[3].startswith("/"),
                "mount table row malformed")
        # The per-mount options begin with the mandatory ro or rw token, exactly one of them. Without this check, a
        # missing options field lets an optional tag:value field such as shared:353 shift into the options slot.
        options = fields[5].split(",")
        require(options[0] in ("ro", "rw") and sum(opt in ("ro", "rw") for opt in options) == 1
                and all(":" not in opt for opt in options), "mount options must begin with ro or rw")
        mount = unescape_mount(fields[4])
        require(mount.startswith("/"), "mount table row has a relative mount point")
        require(len(tail) == 3 and tail[0] != "", "mount table row lacks mandatory superblock options")
        rows.append({
            "id": int(fields[0]), "parent": int(fields[1]), "devid": fields[2], "root": fields[3],
            "mount": mount, "order": order, "fstype": tail[0], "source": tail[1],
            "options": set(fields[5].split(",")) | set(tail[2].split(",")),
        })
    return rows


def mount_snapshot(mountinfo=None):
    # One read of the mount table. Every admission decision in one pass uses this data, never a second read.
    with open(mountinfo or MOUNTINFO, encoding="utf-8") as stream:
        return parse_mountinfo(stream.read())


def parse_mnt_id(text):
    # Exact-key count first, then the value: a duplicate or empty mnt_id line fails regardless of what follows it.
    lines = [line.partition(":") for line in text.splitlines()]
    values = [value.strip() for key, _, value in lines if key == "mnt_id"]
    require(len(values) == 1, "fd mount identity missing or duplicate")
    require(re.fullmatch(r"\d+", values[0]) is not None, "fd mount identity malformed")
    return int(values[0])


def fd_mount_identity(fd):
    # The mount this descriptor lives on (kernel mnt_id) and the device fstat reports for it.
    with open(f"/proc/self/fdinfo/{fd}", encoding="utf-8") as stream:
        mnt_id = parse_mnt_id(stream.read())
    st = os.fstat(fd)
    return mnt_id, (os.major(st.st_dev), os.minor(st.st_dev))


def devid_pair(devid):
    return tuple(int(part) for part in devid.split(":"))


def row_for_fd(fd, rows):
    # Path lookup cannot see stacked mounts, so admission identifies the mount from the open descriptor.
    mnt_id, device = fd_mount_identity(fd)
    matches = [row for row in rows if row["id"] == mnt_id]
    require(len(matches) == 1, "fd mount identity missing or duplicate in mount table")
    require(devid_pair(matches[0]["devid"]) == device, "fd device does not match its mount row")
    return matches[0]


def visible_row(path, rows):
    # Path resolution as the kernel does it: the topmost mount on the longest mount point that contains the path.
    candidates = [row for row in rows if path == row["mount"] or path.startswith(row["mount"].rstrip("/") + "/")]
    require(candidates, "path has no mount in the table")
    longest = max(len(row["mount"]) for row in candidates)
    return max((row for row in candidates if len(row["mount"]) == longest), key=lambda row: row["order"])


def topology(path, rows):
    # Every mount that path resolution crosses, in order. Admission relies on exactly this chain.
    return [(row["id"], row["mount"], row["devid"], row["root"], row["order"], row["source"])
            for row in rows if path == row["mount"] or path.startswith(row["mount"].rstrip("/") + "/")]


def revalidate_admission(path, pfd, admitted, rows):
    # Immediately before anything is returned: the descriptor is still on the admitted mount, and a second
    # snapshot shows the same path chain with the admitted mount still present.
    mnt_id, device = fd_mount_identity(pfd)
    require(mnt_id == admitted["id"] and device == devid_pair(admitted["devid"]),
            "parent descriptor mount drift")
    later = mount_snapshot()
    require(topology(path, rows) == topology(path, later), "mount topology changed during admission")
    # The same uniqueness rule as admission, applied to the final snapshot: the scratch device must still be mounted
    # exactly once, on the admitted mount, whether or not the new view lies on the path's ancestor chain.
    require([row["id"] for row in later if row["devid"] == admitted["devid"]] == [admitted["id"]],
            "scratch device is mounted elsewhere or the admitted mount disappeared")


def direct_disk(devid):
    # Proves an independently exposed device: a virtio block disk or its partition, with no device-mapper name,
    # no slaves, and no holders. Anything else (device-mapper or thin volumes, virtual devices, layered or
    # unreadable backing) fails closed.
    try:
        real = os.path.realpath(os.path.join(SYS_BLOCK, devid), strict=True)
    except OSError as error:
        raise Refused("backing device unreadable") from error
    require("/virtual/" not in real and "/virtio" in real, "backing is not a directly exposed virtio device")
    disk = os.path.dirname(real) if os.path.exists(os.path.join(real, "partition")) else real
    name = os.path.basename(disk)
    require(not name.startswith("dm-") and not os.path.exists(os.path.join(disk, "dm")),
            "backing is a device-mapper layer")
    for entry in (os.path.join(disk, "slaves"), os.path.join(disk, "holders"), os.path.join(real, "holders")):
        if os.path.isdir(entry):
            try:
                layered = os.listdir(entry)
            except OSError as error:
                raise Refused("backing layering unreadable") from error
            require(not layered, "backing is layered over or held by another device")
    return name


def verify_dedicated_backing(fd, path, rows):
    # The descriptor's own mount must be a whole ext4 volume on a directly exposed disk, separate from root's disk.
    row = row_for_fd(fd, rows)
    require(visible_row(path, rows)["id"] == row["id"], "path alias resolves to another mount")
    root_fd = open_directory("/")
    try:
        root = row_for_fd(root_fd, rows)
    finally:
        os.close(root_fd)
    require(visible_row("/", rows)["id"] == root["id"], "root alias resolves to another mount")
    require(row["root"] == "/", "run parent is a bind of a subtree, not a whole volume")
    require(row["fstype"] == "ext4", "run parent backing is not ext4")
    require(not [other for other in rows if other["devid"] == row["devid"] and other["id"] != row["id"]],
            "backing device is also mounted elsewhere")
    spill_disk, root_disk = direct_disk(row["devid"]), direct_disk(root["devid"])
    require(row["devid"] != root["devid"] and spill_disk != root_disk, "backing shares the root disk")
    return {"mount": row["mount"], "mount_id": row["id"], "devid": row["devid"], "disk": spill_disk,
            "root_disk": root_disk, "fstype": row["fstype"]}


def verify_exec_mount(fd, rows):
    row = row_for_fd(fd, rows)
    require("noexec" not in row["options"], "mount forbids execution")
    return row["mount"]


def identity(st):
    return [st.st_dev, st.st_ino]


def open_directory(path):
    # Walks from / one component at a time with O_NOFOLLOW, so no symlink anywhere on the chain is traversed.
    require(canonical_absolute(path), "directory path must be absolute and canonical")
    fd = os.open("/", os.O_RDONLY | os.O_DIRECTORY)
    try:
        for part in Path(path).parts[1:]:
            child = os.open(part, DIR_READ, dir_fd=fd)
            os.close(fd)
            fd = child
    except OSError as error:
        os.close(fd)
        raise Refused("directory chain refused") from error
    return fd


def trusted_parent(path, rows):
    # Returns the open directory and the mount row its descriptor lives on, checked against the snapshot.
    fd = open_directory(path)
    try:
        st = os.fstat(fd)
        require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and st.st_mode & 0o022 == 0,
                "run parent must be an owned private directory")
        row = row_for_fd(fd, rows)
        require(visible_row(path, rows)["id"] == row["id"], "run parent path resolves to another mount")
        require(row["fstype"] == "ext4", "run parent must be on ext4")
    except BaseException:
        os.close(fd)
        raise
    return fd, row


def digest_fd(fd):
    os.lseek(fd, 0, os.SEEK_SET)
    digest = hashlib.sha256()
    while chunk := os.read(fd, 1 << 20):
        digest.update(chunk)
    return digest.hexdigest()


def open_verified_file(path, digest, *, executable):
    # The returned descriptor names the verified inode; callers use it, not the path, for every later read.
    require(canonical_absolute(path), "guest input path must be absolute and canonical")
    parent, name = posixpath.split(path)
    pfd = open_directory(parent)
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=pfd)
    except OSError as error:
        raise Refused("guest input missing, symlinked, or unreadable") from error
    finally:
        os.close(pfd)
    try:
        st = os.fstat(fd)
        require(stat.S_ISREG(st.st_mode) and st.st_uid == os.getuid() and st.st_nlink == 1
                and st.st_mode & 0o022 == 0 and (not executable or st.st_mode & 0o100),
                "guest input is not a private regular file")
        require(digest_fd(fd) == digest, "guest input hash drift")
    except BaseException:
        os.close(fd)
        raise
    return fd


def probe_help(fd, role, argv0):
    # Runs the retained binary's own help through the same descriptor the benchmark will use. Offline and harmless.
    # argv[0] keeps the retained file name (clap derives the program name from it); only the executable is the fd.
    subcommand, prefix = GUEST_HELP[role]
    proc = subprocess.Popen([argv0, subcommand, "--help"], executable=f"/proc/self/fd/{fd}", env=HELP_ENV, cwd="/",
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                            start_new_session=True, pass_fds=(fd,))
    try:
        out, _ = proc.communicate(timeout=10)
    except subprocess.TimeoutExpired as error:
        quiesce_group(proc)
        raise Refused("executable help probe timed out") from error
    lines = out.decode("utf-8", "replace").splitlines()
    require(proc.returncode == 0 and any(line.startswith(prefix) for line in lines),
            "executable help probe drift")
    return hashlib.sha256(out).hexdigest()


def open_new_directory(name, pfd, admitted):
    # Checks the directory's identity and mount before the caller may mutate it: a replacement that appears between
    # the lstat and the open, or a directory on another mount, is refused with nothing changed.
    before = os.stat(name, dir_fd=pfd, follow_symlinks=False)
    require(stat.S_ISDIR(before.st_mode), "run directory is not a directory")
    try:
        rfd = os.open(name, DIR_READ, dir_fd=pfd)
    except OSError as error:
        raise Refused("run directory missing or replaced") from error
    try:
        require(identity(os.fstat(rfd)) == identity(before), "run directory replaced before inspection")
        mnt_id, device = fd_mount_identity(rfd)
        require(mnt_id == admitted["id"] and device == devid_pair(admitted["devid"]),
                "run directory is on another mount")
    except BaseException:
        os.close(rfd)
        raise
    return rfd


def open_run(anchor):
    # Re-establishes the run directory from its trusted parent: one snapshot, the recorded identities, and a
    # topology revalidation immediately before the descriptor is returned.
    require(isinstance(anchor, dict) and canonical_absolute(anchor.get("run_dir")), "run anchor missing")
    parent, name = posixpath.split(anchor["run_dir"])
    rows = mount_snapshot()
    pfd, prow = trusted_parent(parent, rows)
    try:
        require(identity(os.fstat(pfd)) == anchor["parent_identity"], "run parent identity drift")
        require(prow["id"] == anchor["mount_id"], "run parent mount drift")
        rfd = open_new_directory(name, pfd, prow)
        try:
            st = os.fstat(rfd)
            require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid() and stat.S_IMODE(st.st_mode) == 0o700
                    and identity(st) == anchor["run_identity"], "run directory identity drift")
            revalidate_admission(parent, pfd, prow, rows)
        except BaseException:
            os.close(rfd)
            raise
    finally:
        os.close(pfd)
    return rfd


def anchor_of(run_dir):
    parent, name = posixpath.split(run_dir)
    rows = mount_snapshot()
    pfd, prow = trusted_parent(parent, rows)
    try:
        rfd = open_new_directory(name, pfd, prow)
        try:
            st = os.fstat(rfd)
            require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid()
                    and stat.S_IMODE(st.st_mode) == 0o700, "run directory must be a private directory")
            revalidate_admission(parent, pfd, prow, rows)
            return {"run_dir": run_dir, "parent_identity": identity(os.fstat(pfd)),
                    "run_identity": identity(st), "mount_id": prow["id"]}
        finally:
            os.close(rfd)
    finally:
        os.close(pfd)


def file_key(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def read_at(dirfd, name, limit):
    # Every acceptance check runs on the descriptor being read, and a post-read name check catches replacement.
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=dirfd)
    except FileNotFoundError:
        return "absent", None
    except OSError:
        return "refused", "symlink-or-unreadable"
    try:
        before = os.fstat(fd)
        if not (stat.S_ISREG(before.st_mode) and before.st_uid == os.getuid() and before.st_nlink == 1
                and before.st_mode & 0o022 == 0):
            return "refused", "nonregular-foreign-owner-writable-or-hardlinked"
        if before.st_size > limit:
            return "refused", "oversize"
        chunks = bytearray()
        while len(chunks) <= limit:
            chunk = os.read(fd, min(65536, limit + 1 - len(chunks)))
            if not chunk:
                break
            chunks.extend(chunk)
        if len(chunks) > limit or file_key(os.fstat(fd)) != file_key(before):
            return "refused", "mutated-during-read"
        if identity(os.stat(name, dir_fd=dirfd, follow_symlinks=False)) != identity(before):
            return "refused", "replaced-during-read"
        return "present", bytes(chunks)
    finally:
        os.close(fd)


def write_at(dirfd, name, data):
    # Exclusive create: the helper's records are never overwritten, and a pre-existing name is refused.
    fd = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=dirfd)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    os.fsync(dirfd)


def group_alive(pgid):
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def producer_state(dirfd):
    state, data = read_at(dirfd, GUEST_PRODUCER, 4096)
    if state != "present":
        return {"producer": state, "group_alive": None}
    record = decode(data)
    require(isinstance(record, dict) and type(record.get("pgid")) is int and record["pgid"] > 0,
            "producer record malformed")
    return {"producer": "recorded", "group_alive": group_alive(record["pgid"])}


def prepare_guest(request):
    run_dir = request["run_dir"]
    require(canonical_absolute(run_dir), "guest run directory must be absolute and canonical")
    parent, name = posixpath.split(run_dir)
    require(name not in ("", ".", ".."), "guest run directory name invalid")
    require(set(request["inputs"]) == set(GUEST_INPUT_ROLES), "guest input roles drift")
    require(type(request["min_free_bytes"]) is int and request["min_free_bytes"] >= GUEST_MIN_FREE,
            "guest scratch floor below contract")
    rows = mount_snapshot()
    pfd, prow = trusted_parent(parent, rows)
    try:
        backing = verify_dedicated_backing(pfd, parent, rows)
        # Every check below uses this descriptor, so they all describe the mount its statvfs and mkdir use.
        space = os.statvfs(pfd)
        require(space.f_bavail * space.f_frsize >= request["min_free_bytes"], "scratch below floor")
        digests, probes = {}, {}
        for role in GUEST_INPUT_ROLES:
            row = request["inputs"][role]
            executable = role in GUEST_EXECUTABLE_ROLES
            fd = open_verified_file(row["path"], row["sha256"], executable=executable)
            try:
                if executable:
                    verify_exec_mount(fd, rows)
                    probes[role] = probe_help(fd, role, posixpath.basename(row["path"]))
            finally:
                os.close(fd)
            digests[role] = row["sha256"]
        # Inputs and probes are verified before the fresh directory exists, so a refused preflight consumes nothing.
        try:
            os.mkdir(name, 0o700, dir_fd=pfd)
        except FileExistsError as error:
            raise Refused("guest run directory must be fresh") from error
        rfd = open_new_directory(name, pfd, prow)
        try:
            # Identity and mount were checked above, before any mutation of the new directory.
            os.fchmod(rfd, 0o700)
            st = os.fstat(rfd)
            require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.getuid(), "created run directory drift")
            revalidate_admission(parent, pfd, prow, rows)
            anchor = {"run_dir": run_dir, "parent_identity": identity(os.fstat(pfd)),
                      "run_identity": identity(st), "mount_id": prow["id"]}
        finally:
            os.close(rfd)
    finally:
        os.close(pfd)
    return {"anchor": anchor, "filesystem": "ext4", "inputs": digests, "backing": backing, "probes": probes}


def write_frame(out, name, state, value, meta=None):
    # One JSON header line per frame, then the bytes for present frames. Refused frames carry only a reason.
    header = {"name": name, "state": state}
    if state == "present":
        header.update(size=len(value), sha256=hashlib.sha256(value).hexdigest())
    elif state == "refused":
        header["reason"] = value
    if meta is not None:
        header["meta"] = meta
    out.write(encode(header) + b"\n")
    if state == "present" and value:
        out.write(value)
    out.flush()


def read_guest_stream(request, out):
    # Submission first. Producer finality is verified before any score file is read or transmitted.
    require(request["files"] == GUEST_RECEIPTS, "receipt allowlist drift")
    rfd = open_run(request["anchor"])
    try:
        state, value = read_at(rfd, GUEST_SUBMISSION, GUEST_RECEIPTS[GUEST_SUBMISSION])
        write_frame(out, GUEST_SUBMISSION, state, value)
        finality_state, finality_bytes = read_at(rfd, GUEST_FINALITY, 64 << 10)
        finality = decode(finality_bytes) if finality_state == "present" else None
        quiesce = producer_state(rfd)
        final = finality_state == "present" and guest_finality_final(finality, quiesce, request["execution_id"])
        write_frame(out, GUEST_META, "present", b"", meta={
            "final": final, "finality_state": finality_state, "finality": finality, "quiesce": quiesce})
        if final:
            for name in (GUEST_SCORE_JSON, GUEST_SCORE_MD):
                state, value = read_at(rfd, name, GUEST_RECEIPTS[name])
                write_frame(out, name, state, value)
    finally:
        os.close(rfd)


def quiesce_group(proc):
    # The benchmark leads its own session, so its process group is the whole producer tree.
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=5)
    deadline = time.monotonic() + 5
    while group_alive(proc.pid) and time.monotonic() < deadline:
        time.sleep(0.1)
    return not group_alive(proc.pid)


def run_guest_command(argv, env, timeout, capture, pass_fds, run_fd, role, execution_id, cwd=None, executable=None):
    require(timeout > 0, "command deadline exhausted")
    proc = subprocess.Popen(argv, executable=executable, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL, start_new_session=True, pass_fds=pass_fds, cwd=cwd)
    if run_fd is None:
        # Unanchored invocations keep the original process semantics.
        try:
            out, _ = proc.communicate(timeout=timeout)
        except BaseException:
            stop_process(proc)
            raise
        require(proc.returncode == 0, "command failed")
        return decode(out) if capture else None
    record: dict[str, Any] = {"role": role, "execution_id": execution_id, "timed_out": False}
    captured: bytes | None = None
    try:
        write_at(run_fd, GUEST_PRODUCER, encode({"pgid": proc.pid, "execution_id": execution_id}))
        try:
            captured, _ = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            record["timed_out"] = True
    finally:
        record["quiesced"] = quiesce_group(proc)
        record["returncode"] = proc.returncode
        write_at(run_fd, GUEST_FINALITY, encode(record))
    require(not record["timed_out"] and proc.returncode == 0, "command failed")
    return decode(captured) if capture else None


def exec_guest(request):
    argv = list(request["argv"])
    env = dict(request["env"])
    anchor = request.get("anchor")
    run_fd = open_run(anchor) if anchor is not None else None
    fds, pass_fds, cwd, executable = [], [], None, None
    try:
        if run_fd is not None:
            # The child works through the open run directory itself, so outputs land in the inode the finality and
            # the pull both check, even if the pathname is later replaced.
            run, root = anchor["run_dir"], f"/proc/self/fd/{run_fd}"
            require(env.get("TMPDIR") == run, "run-bound TMPDIR drift")
            argv = [root + arg[len(run):] if arg == run or arg.startswith(run + "/") else arg for arg in argv]
            env["TMPDIR"], cwd = root, root
            pass_fds.append(run_fd)
        bindings = request.get("bind")
        if bindings is None:
            exe = Path(argv[0])
            require(exe.is_absolute() and sha(exe) == request["digest"], "guest executable hash drift")
        else:
            for key, spec in bindings.items():
                index = int(key)
                require(argv[index] == spec["path"], "bound argument drift")
                fd = open_verified_file(spec["path"], spec["sha256"], executable=index == 0)
                fds.append(fd)
                pass_fds.append(fd)
                if index == 0:
                    # The executable is the verified descriptor; argv[0] stays the retained path.
                    executable = f"/proc/self/fd/{fd}"
                else:
                    argv[index] = f"/proc/self/fd/{fd}"
        return run_guest_command(argv, env, request["timeout"], request["capture"], pass_fds, run_fd,
                                 request.get("role"), request.get("execution_id"), cwd=cwd, executable=executable)
    finally:
        for fd in fds:
            os.close(fd)
        if run_fd is not None:
            os.close(run_fd)


class FrameReader:
    # Incremental parser for the helper's frames. Each completed frame is usable before later bytes arrive.
    def __init__(self, read):
        self.read = read
        self.buffer = bytearray()

    def _fill(self):
        chunk = self.read(65536)
        if chunk:
            self.buffer.extend(chunk)
        return bool(chunk)

    def frame(self):
        while b"\n" not in self.buffer:
            require(len(self.buffer) <= 4096, "receipt header too long")
            require(self._fill(), "receipt stream ended early")
        line, _, rest = bytes(self.buffer).partition(b"\n")
        self.buffer = bytearray(rest)
        header = decode(line)
        require(isinstance(header, dict) and isinstance(header.get("name"), str), "receipt frame malformed")
        if header.get("state") != "present":
            return header, b""
        size = header.get("size")
        require(type(size) is int and 0 <= size <= MAX_JSON, "receipt size drift")
        while len(self.buffer) < size:
            require(self._fill(), "receipt body truncated")
        data = bytes(self.buffer[:size])
        del self.buffer[:size]
        return header, data

    def expect_eof(self):
        require(not self.buffer and not self.read(1), "unexpected trailing receipt bytes")


@contextlib.contextmanager
def guest_frames(args, env, timeout, payload, limit):
    require(timeout > 0, "receipt deadline exhausted")
    proc = subprocess.Popen(args, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.DEVNULL, start_new_session=True)
    stdin, stdout = proc.stdin, proc.stdout
    if stdin is None or stdout is None:
        stop_process(proc)
        raise Refused("receipt pipes missing")
    timer = threading.Timer(timeout, stop_process, (proc,))
    timer.daemon = True
    timer.start()
    fd = stdout.fileno()
    seen = [0]

    def read(size):
        chunk = os.read(fd, size)
        seen[0] += len(chunk)
        require(seen[0] <= limit, "oversized receipt stream")
        return chunk

    try:
        stdin.write(payload)
        stdin.close()
        frames = FrameReader(read)
        yield frames
        frames.expect_eof()
        require(proc.wait() == 0, "receipt command failed")
    except BaseException:
        stop_process(proc)
        raise
    finally:
        timer.cancel()
        for stream in (stdin, stdout):
            with contextlib.suppress(OSError):
                stream.close()


def guest_finality_final(finality, quiesce, execution_id):
    # Only a completed, quiesced benchmark with a recorded producer makes score files final.
    return (isinstance(finality, dict) and finality.get("role") == "benchmark"
            and finality.get("execution_id") == execution_id and finality.get("timed_out") is False
            and finality.get("returncode") == 0 and finality.get("quiesced") is True
            and quiesce.get("producer") == "recorded" and quiesce.get("group_alive") is False)


def config(path):
    cfg = get_json(private_file(path))
    for value in (cfg["account"], cfg["namespace"], cfg["prior_w1"]["namespace"]):
        require(matches(value, HEX32), "invalid account or namespace pin")
    require(cfg["namespace"] != cfg["prior_w1"]["namespace"], "W1 namespace reused")
    require(matches(cfg["aws"]["account"], r"[0-9]{12}")
            and matches(cfg["aws"]["instance"], r"i-[a-f0-9]{8,17}")
            and matches(cfg["aws"]["region"], r"[a-z0-9-]+")
            and matches(cfg["aws"]["profile"], r"[a-zA-Z0-9_-]+"), "invalid EC2 pin")
    require(matches(cfg["id"], r"[A-Za-z0-9-][A-Za-z0-9_-]{0,63}"), "invalid execution ID")
    for name in ("door", "leaf", "fixture_bucket", "exchange_bucket", "control_bucket"):
        require(matches(cfg[name], NAME), "invalid Worker or bucket name")
    require(cfg["door"] != cfg["leaf"] and
            len({cfg[name] for name in ("fixture_bucket", "exchange_bucket", "control_bucket")}) == 3,
            "Worker or bucket identity collision")
    prefix = cfg["prefix"]
    require(matches(prefix, r"(?:[A-Za-z0-9._=-]+/)+")
            and not {".", ".."}.intersection(prefix.split("/")), "invalid export prefix")
    previous = cfg["prior_w1"]
    old_root = previous["key"].removesuffix("_ops/stop.json")
    if (previous["bucket"] == cfg["control_bucket"]
            or previous["exchange_bucket"] == cfg["exchange_bucket"]):
        require(not (prefix.startswith(old_root) or old_root.startswith(prefix)), "W1 scope overlaps launch")
    require(matches(previous["bucket"], NAME) and matches(previous["exchange_bucket"], NAME)
            and matches(previous["sha256"], SHA)
            and matches(previous["key"], r"[^/].*/_ops/stop\.json"), "invalid W1 STOP pin")
    require(matches(cfg["owner"], r"[A-Za-z0-9][A-Za-z0-9._ -]{0,127}"), "invalid STOP owner")

    versions = cfg["versions"]
    require(set(versions) == {"closed", "active", "leaf"}
            and len({row["id"] for row in versions.values()}) == 3, "invalid Worker version set")
    for row in versions.values():
        require(matches(row["id"], UUID) and matches(row["bindings_sha256"], SHA)
                and matches(row["script_etag"], SHA),
                "invalid Worker version pin")
    require(set(cfg["apps"]) == {"coordinator", "native"}, "exact app inventory required")
    require(cfg["apps"]["coordinator"]["id"] != cfg["apps"]["native"]["id"]
            and matches(cfg["apps"]["native"]["namespace"], HEX32)
            and cfg["apps"]["native"]["namespace"] != cfg["namespace"], "app namespace collision")
    for row in cfg["apps"].values():
        require(matches(row["id"], UUID) and matches(row["image"], NAME)
                and matches(row["digest"], SHA) and matches(row["instance_type"], NAME)
                and type(row["max_instances"]) is int and 1 <= row["max_instances"] <= 16,
                "invalid app/image pin")

    require(cfg["source"] == REVISION, "wrong runtime candidate")
    # These hashes come from the separately approved candidate artifacts and fixture manifest.
    require(set(cfg["files"]) == {"benchmark", "front_door", "worker_bundle", "bridge", "dataset", "pricing"},
            "incomplete artifact pins")
    for row in cfg["files"].values():
        file = Path(row["path"])
        require(file.is_absolute() and file.resolve() == file and file.is_file()
                and matches(row["sha256"], SHA) and sha(file) == row["sha256"],
                "candidate artifact hash mismatch")
    require(all(Path(part).is_absolute() for part in cfg["tool_path"].split(os.pathsep)),
            "tool search path must be explicit and absolute")
    for tool in ("aws_cli", "wrangler"):
        require(Path(cfg[tool]).is_absolute() and os.access(cfg[tool], os.X_OK), "invalid tool path")
    if guest := cfg.get("guest"):
        require(all(Path(guest[key]).is_absolute() for key in ("ssh", "config", "python", "launcher"))
                and matches(guest["host"], r"[A-Za-z0-9][A-Za-z0-9._-]*"),
                "invalid private Linux guest route")
        validate_guest_local(guest)
    require(type(cfg["port"]) is int and 1024 <= cfg["port"] <= 65535, "invalid loopback port")
    require(type(cfg["deadline_ms"]) is int and len(str(cfg["deadline_ms"])) == 13,
            "invalid profile deadline")
    require(type(cfg["handoff_seconds"]) is int and 1 <= cfg["handoff_seconds"] <= LIFETIME - WORK - TAIL,
            "invalid handoff margin")
    budget = cfg["budget"]
    for key in ("application_cap_usd", "provider_reserve_usd"):
        require(type(budget[key]) in (int, float) and math.isfinite(budget[key])
                and budget[key] > 0, "missing independent budget approvals")
    require(budget["application_cap_usd"] <= 50 and isinstance(budget["decision"], str)
            and budget["decision"].strip() and isinstance(budget["billing_owner"], str)
            and budget["billing_owner"].strip(), "missing budget decision or billing owner")
    require(set(cfg["identities"]) == {"benchmark", "workers", "guarded_native"},
            "missing candidate provenance")
    for row in cfg["identities"].values():
        file = private_file(Path(row["path"]))
        require(matches(row["sha256"], SHA) and sha(file) == row["sha256"]
                and {"source_sha=" + REVISION, "tracked_tree=clean"}.issubset(
                    file.read_text().splitlines()), "retained artifact source mismatch")
    for key in ("campaign_lock", "evidence_dir"):
        require(Path(cfg[key]).is_absolute() and Path(cfg[key]).resolve() == Path(cfg[key]),
                "noncanonical private path")
        require(not Path(cfg[key]).is_relative_to(Path(__file__).resolve().parents[5]),
                "runtime paths must be outside this checkout")
    return cfg


def app_shape_matches(configuration, pinned_type):
    if "instance_type" in configuration:
        return (configuration["instance_type"] == pinned_type
                and not {"vcpu", "memory_mib", "disk"}.intersection(configuration))

    expected = INSTANCE_RESOURCES.get(pinned_type)
    if expected is None:
        return False
    expected_vcpu, expected_memory, expected_size_mb, expected_size = expected
    vcpu = configuration.get("vcpu")
    memory = configuration.get("memory_mib")
    disk = configuration.get("disk")
    return (type(vcpu) in (int, float) and vcpu == expected_vcpu
            and type(memory) is int and memory == expected_memory
            and isinstance(disk, dict) and disk.keys() in ({"size_mb"}, {"size_mb", "size"})
            and type(disk["size_mb"]) is int and disk["size_mb"] == expected_size_mb
            and ("size" not in disk or disk["size"] == expected_size))


def app_unplaced(inventory):
    return not inventory["instances"] and all(
        actor["deployment_id"] is None and actor["placement_id"] is None
        for actor in inventory["durable_objects"]
    )


def credential_env(pair):
    return {"AWS_ACCESS_KEY_ID": pair["id"], "AWS_SECRET_ACCESS_KEY": pair["key"],
            "AWS_REGION": "auto", "AWS_EC2_METADATA_DISABLED": "true", "AWS_MAX_ATTEMPTS": "1"}


def read_credentials(path, cfg):
    deadline = cfg["deadline_ms"]
    creds = get_json(private_file(path))
    for key in ("management", "provisioning", "registry", "coordinator"):
        require(matches(creds.get(key), TOKEN), "invalid runtime secret")
    require(creds["provisioning"] not in (creds["management"], creds["registry"]),
            "account token bearer must be separate")
    require(set(creds["scopes"]) == set(SCOPES), "wrong scoped R2 credentials")
    require(len({p["id"] for p in creds["scopes"].values()}) == len(SCOPES), "reused R2 credentials")
    require(set(cfg["lease_policies"]) == set(SCOPES), "missing approved R2 lease scopes")
    for role, pair in creds["scopes"].items():
        require(matches(pair["id"], HEX32) and matches(pair["key"], TOKEN)
                and {"id": pair["id"], "policies_sha256": pair["policies_sha256"]} == cfg["lease_policies"][role]
                and matches(pair["policies_sha256"], SHA)
                and deadline + (CLOSEOUT + 60) * 1000 < expiry(pair["expires_on"])
                <= deadline + 3_600_000, "R2 lease outside cleanup or short-lived window")
    return creds


def remaining(wall_ms, monotonic_end):
    return min((wall_ms - now_ms()) / 1000, monotonic_end - time.monotonic())


def deadline_window(cfg, handoff):
    left = (cfg["deadline_ms"] - now_ms()) / 1000
    minimum = WORK + TAIL + (cfg["handoff_seconds"] if handoff else 0)
    require(minimum <= left <= LIFETIME, "profile work, reserve or handoff window unavailable")
    return time.monotonic() + left


def get_json(path):
    with path.open("rb") as stream:
        return decode(stream.read(MAX_JSON + 1))


def run_command(args, env, timeout, capture=True, payload=None) -> Any:
    require(timeout > 0, "command deadline exhausted")
    with subprocess.Popen(args, env=env, stdin=subprocess.PIPE if payload else subprocess.DEVNULL,
                          stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True) as proc:
        try:
            out, _ = proc.communicate(input=payload, timeout=timeout)
            require(proc.returncode == 0, "command failed")
            return decode(out) if capture else None
        except BaseException:
            if proc.poll() is None:
                stop_process(proc)
            raise


def stop_process(proc):
    if proc is None:
        return
    # macOS reports EPERM for signals to an exiting group leader; on that path the wait below still reaps it.
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    except PermissionError:
        pass
    try:
        proc.wait(timeout=2)
    except subprocess.TimeoutExpired:
        pass
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(proc.pid, signal.SIGKILL)
    proc.wait(timeout=2)


@contextlib.contextmanager
def http_response(host, path, headers, *, port, method, data, timeout):
    require(timeout > 0, "HTTP deadline exhausted")
    conn = (http.client.HTTPConnection(host, port, timeout=timeout) if port
            else http.client.HTTPSConnection(host, timeout=timeout))
    timer = None
    try:
        started = time.monotonic()
        conn.connect()
        require(time.monotonic() - started < timeout, "HTTP connection deadline")
        def interrupt(sock):
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        timer = threading.Timer(max(0, timeout - (time.monotonic() - started)), interrupt, (conn.sock,))
        timer.daemon = True
        timer.start()
        conn.request(method, path, body=encode(data) if data is not None else None,
                     headers={**headers, "Content-Type": "application/json", "Connection": "close"})
        with conn.getresponse() as response:
            yield response, started + timeout
    finally:
        if timer is not None:
            timer.cancel()
        conn.close()


def http_json(host, path, headers, *, port=None, method="GET", data=None,
              timeout: float = 8, header=None, keep_status=False) -> Any:
    with http_response(host, path, headers, port=port, method=method, data=data, timeout=timeout) as (response, end):
        require(response.status == 200 or (keep_status and response.status == 503), "unexpected HTTP status")
        if header is not None:
            return response.getheader(header)
        chunks = bytearray()
        while len(chunks) <= MAX_JSON:
            require(time.monotonic() < end, "HTTP body deadline")
            chunk = response.read1(min(65536, MAX_JSON + 1 - len(chunks)))
            if not chunk:
                break
            chunks.extend(chunk)
        doc = decode(bytes(chunks)) if chunks else None
        return {"status": response.status, "body": doc} if keep_status else doc


def bridge_health(port, timeout):
    probe_end = time.monotonic() + timeout
    try:
        with http_response("127.0.0.1", "/healthz", {}, port=port, method="GET", data=None,
                           timeout=timeout) as (response, end):
            status = response.status
            ready = status == 200 and response.read(3) == b"ok" and response.length in (0, None)
            if time.monotonic() >= end:
                raise TimeoutError
            return [status, ready]
    except http.client.RemoteDisconnected:
        raise
    except http.client.HTTPException:
        if time.monotonic() >= probe_end:
            raise TimeoutError from None
        return [None, False]


def profile_identity(doc, cfg):
    launch = doc.get("launch") if isinstance(doc, dict) else None
    return (isinstance(launch, dict) and launch.get("execution_id") == cfg["id"]
            and launch.get("deadline") == cfg["deadline_ms"] and matches(launch.get("label"), UUID)
            and type(launch.get("reserved_at")) is int
            and cfg["deadline_ms"] - LIFETIME * 1000 <= launch["reserved_at"]
            < cfg["deadline_ms"] - TAIL * 1000)


def stop_confirmed(doc, cfg):
    if not profile_identity(doc, cfg):
        return False
    stop = doc.get("stop") or {}
    if not isinstance(stop, dict):
        return False
    receipt = stop.get("receipt") or {}
    if not isinstance(receipt, dict):
        return False
    return (stop.get("confirmed") is True and receipt.get("execution_id") == cfg["id"]
            and receipt.get("publication_fenced") is True
            and (receipt.get("fence") or {}).get("failed") == [])


def execution_state(doc, cfg):
    require(doc["contract_version"] == 3 and doc["execution_id"] == cfg["id"]
            and type(doc["deadline_at_ms"]) is int
            and 0 < doc["deadline_at_ms"] <= cfg["deadline_ms"] - TAIL * 1000,
            "execution record identity or deadline mismatch")
    state = doc["state"]
    require(isinstance(state, dict) and len(state) == 1, "execution fence unsettled")
    kind, detail = next(iter(state.items()))
    require(kind == "Published" or (kind in {"Cancelled", "DeadlineExceeded"}
            and detail.get("fenced") is True), "execution fence unsettled")
    return kind


def verify_score(card, submission, cfg, record):
    settings = card["settings"]
    require(card["mode"] == MODE and card["target"] == "cloudflare" and
            card["fixture_sha256"] == cfg["files"]["dataset"]["sha256"] and card["source"] == {
                "revision": REVISION, "tracked_tree": "clean",
                "binary_sha256": cfg["files"]["benchmark"]["sha256"]},
            "scorecard candidate identity mismatch")
    root = f"r2://{cfg['exchange_bucket']}/{cfg['prefix']}x/{cfg['id']}/"
    catalog = ",".join(f"{t}=r2://{cfg['fixture_bucket']}/1g/{t}/" for t in ("fact", "dim"))
    require(submission == {"mode": MODE, "state": "may_have_submitted",
                           "execution_id": cfg["id"], "execution_root": root},
            "submission receipt identity mismatch")
    require(settings["pinned_w2_execution_id"] == cfg["id"] and settings["workloads"] == ["W2"]
            and settings["concurrency"] == [1] and settings["reps"] == 0
            and settings["deadline_ms"] == WORK * 1000 and settings["fixture_prefix"] == "1g/"
            and settings["catalog"] == catalog and settings["control_bucket"] == cfg["control_bucket"]
            and settings["stop_owner"] == cfg["owner"]
            and settings["spend_cap_usd"] == cfg["budget"]["application_cap_usd"]
            and settings["pinned_versions"] == [{"table": "fact", "version": 0},
                                                {"table": "dim", "version": 0}]
            and card["verdict"]["all_identical"] is True and len(card["runs"]) == 1,
            "scorecard schedule or parity mismatch")
    row = card["runs"][0]
    require(row["status"] == 200 and row["execution_id"] == cfg["id"] and row["workload"] == "W2"
            and row["native_invocations"] == 0 and row["oracle"] == "identical"
            and row["actual_digest"] == row["expected_digest"] and row["actual_digest"]["types"]
            and row["publication_seal"] == record["state"]["Published"]["seal"],
            "missing independent Parquet parity or matching seal")


class Operator:
    def __init__(self, cfg, creds, evidence, end, interlock):
        self.cfg = cfg
        self.creds: dict[str, Any] = creds
        self.dir = evidence
        self.end = end
        self.closeout_end = end + CLOSEOUT
        self.phase_end = end - TAIL
        self.launcher_sha256 = sha(Path(__file__)) if cfg.get("guest") else None
        self.interlock = interlock
        self.deadline = cfg["deadline_ms"]
        self.account_path = f"/accounts/{cfg['account']}"
        self.endpoint = f"https://{cfg['account']}.r2.cloudflarestorage.com"
        self.catalog = ",".join(f"{t}=r2://{cfg['fixture_bucket']}/1g/{t}/" for t in ("fact", "dim"))
        self.root = f"r2://{cfg['exchange_bucket']}/{cfg['prefix']}"
        self.stop_key = cfg["prefix"] + "_ops/stop.json"
        self.record_key = f"{cfg['prefix']}x/{cfg['id']}/_control/{cfg['id']}/_execution.json"
        self.port = cfg["port"]
        self.base_env = {"PATH": cfg["tool_path"], "HOME": str(Path.home()), "LC_ALL": "C"}
        self.cf_env = {**self.base_env, "CLOUDFLARE_ACCOUNT_ID": cfg["account"],
                       "CLOUDFLARE_API_TOKEN": creds["management"], "WRANGLER_SEND_METRICS": "false",
                       "CLOUDFLARE_LOAD_DEV_VARS_FROM_DOT_ENV": "false",
                       "WRANGLER_WRITE_LOGS": "false", "WRANGLER_LOG_SANITIZE": "true"}
        self.bridge = None
        self.forward = None
        self.forward_ready = threading.Event()
        self.may_activate = False
        self.may_submit = False
        self.seeded = False
        self.may_resume = False
        self.fresh_profile_verified = False
        self.verified_leases: set[str] = set()
        self.started = now_ms()
        # Run-directory anchor from guest preparation; the post-closeout phase timer is injected by execute().
        self.anchor: dict[str, Any] | None = None
        self.arm: Any = lambda seconds: None

    def retain(self, name, data):
        write_receipt(self.dir / f"{name}.json", encode(data))

    def attempt(self, name, fn, *args) -> Any:
        try:
            result = fn(*args)
            self.retain(name, result)
            return result
        except Exception:
            try:
                self.retain(name, {"unverified": True})
            except OSError:
                pass
            return None

    def operation_timeout(self, seconds):
        left = min(seconds, self.phase_end - time.monotonic())
        require(left > 0, "operator closeout deadline exhausted")
        return left

    def cf_document(self, path, *, bearer, method="GET", timeout=8):
        doc = http_json("api.cloudflare.com", "/client/v4" + self.account_path + path,
                        {"Authorization": f"Bearer {bearer}"},
                        method=method, timeout=self.operation_timeout(timeout))
        require(isinstance(doc, dict) and doc.get("success") is True, "Cloudflare API refused")
        return doc

    def cf(self, path):
        return self.cf_document(path, bearer=self.creds["management"])["result"]

    def account_tokens(self, token_id=None, *, page=1, revoke=False):
        if token_id is None:
            require(not revoke, "token ID required for revocation")
            path = f"/tokens?include_expired=true&per_page=50&page={page}"
        else:
            require(matches(token_id, HEX32), "invalid account token ID")
            path = "/tokens/" + token_id
        return self.cf_document(path, bearer=self.creds["provisioning"], method="DELETE" if revoke else "GET",
                                timeout=TOKEN_DELETE_TIMEOUT if revoke else 8)

    def wr(self, *args, timeout=12):
        return run_command([self.cfg["wrangler"], *args, "--config", str(self.dir / "bridge.json")],
                           self.cf_env, self.operation_timeout(timeout))

    def aws(self, scope, *args):
        return run_command([self.cfg["aws_cli"], "--endpoint-url", self.endpoint,
                            "--no-cli-pager", "--output", "json", "s3api", *args],
                           {**self.base_env, **credential_env(self.creds["scopes"][scope])},
                           self.operation_timeout(12), capture=args[0] != "delete-object")

    def aws_exclusion(self):
        pin = self.cfg["aws"]
        env = {**self.base_env, "AWS_EC2_METADATA_DISABLED": "true", "AWS_MAX_ATTEMPTS": "1"}
        cmd = [self.cfg["aws_cli"], "--profile", pin["profile"], "--region", pin["region"],
               "--no-cli-pager", "--output", "json"]
        caller = run_command([*cmd, "sts", "get-caller-identity"], env, 12)
        require(caller["Account"] == pin["account"], "AWS account mismatch")
        doc = run_command([*cmd, "ec2", "describe-instances", "--instance-ids", pin["instance"]],
                          env, 12)
        reservation, = doc["Reservations"]
        row, = reservation["Instances"]
        require(reservation["OwnerId"] == pin["account"] and row["InstanceId"] == pin["instance"]
                and row["State"]["Name"] == "stopped"
                and {"Key": "Purpose", "Value": "temporary-native-baseline"} in row["Tags"],
                "authorized EC2 baseline not confirmed stopped")
        return {"observed_at_ms": now_ms(), "account": pin["account"], "instance": pin["instance"],
                "region": pin["region"], "state": "stopped"}

    def serves(self, worker, version):
        # Cloudflare's unfiltered page 1 lists the serving deployment first.
        rows = self.cf(f"/workers/scripts/{worker}/deployments?page=1")["deployments"]
        require(isinstance(rows, list) and rows, "empty Worker deployment feed")
        current = rows[0]
        current_at = dt.datetime.fromisoformat(current["created_on"])
        require(current_at.tzinfo is not None, "malformed current Worker deployment timestamp")
        ids = set()
        for row in rows:
            deployment_id = row["id"]
            created = dt.datetime.fromisoformat(row["created_on"])
            require(matches(deployment_id, UUID) and deployment_id not in ids and created.tzinfo is not None,
                    "malformed Worker deployment identity")
            require(created <= current_at, "Worker deployment history conflicts with the first row")
            ids.add(deployment_id)
        return (current["strategy"] == "percentage"
                and current["versions"] == [{"version_id": version, "percentage": 100}])

    def version(self, role, *, check_serving=True):
        cfg = self.cfg
        worker = cfg["leaf" if role == "leaf" else "door"]
        pin = cfg["versions"][role]
        path = f"/workers/scripts/{worker}"
        doc = self.cf(f"{path}/versions/{pin['id']}")
        bindings = sorted(doc["resources"]["bindings"], key=lambda b: b["name"])
        require(doc["id"] == pin["id"] and len({b["name"] for b in bindings}) == len(bindings)
                and hashlib.sha256(encode(bindings)).hexdigest() == pin["bindings_sha256"]
                and doc["resources"]["script"]["etag"] == pin["script_etag"],
                "Worker binding pin mismatch")
        sub = self.cf(path + "/subdomain")
        require(sub["enabled"] is False and sub["previews_enabled"] is False
                and self.cf(f"/workers/services/{worker}/environments/production/routes") == []
                and self.cf(f"/workers/domains/records?service={worker}&environment=production") == [],
                "Worker must have only private routes")
        by_name = {b["name"]: b for b in bindings}
        if role == "leaf":
            require(by_name["TABLES"]["bucket_name"] == cfg["fixture_bucket"]
                    and by_name["OUTPUT"]["bucket_name"] == cfg["exchange_bucket"]
                    and by_name["STOP_STATUS"]["service"] == cfg["door"]
                    and by_name["STOP_STATUS"]["entrypoint"] == "StopStatus", "Leaf binding scope mismatch")
        if role == "closed":
            require(by_name["COORDINATOR"]["namespace_id"] == cfg["namespace"],
                    "closed version must use the same coordinator namespace")
            require(not by_name.keys() & set(ADMISSION_FLAGS), "closed version has admission flags")
        if role == "active":
            expected = {
                "ALLOW_HOSTED": "1", "PRIVATE_M3": "1", "PRIVATE_EXPORT_BOUND": "1",
                "PRIVATE_EXPORT_EXECUTION_ID": cfg["id"], "PRIVATE_EXPORT_DEADLINE_MS": str(self.deadline),
                "TABLE_URI_PREFIX": f"r2://{cfg['fixture_bucket']}/1g/",
                "TABLES_CATALOG": self.catalog, "OUTPUT_URI_PREFIX": self.root,
                "CONTROL_BUCKET": cfg["control_bucket"], "TABLES_S3_ENDPOINT": self.endpoint,
                "OUTPUT_S3_ENDPOINT": self.endpoint, "STOP_OWNER": cfg["owner"],
                "SPEND_CAP_USD": str(cfg["budget"]["application_cap_usd"]),
                "BUCKET_ALLOWLIST": ",".join(cfg[k] for k in ("fixture_bucket", "exchange_bucket", "control_bucket")),
            }
            require(all(by_name[k]["type"] == "plain_text" and by_name[k]["text"] == val
                        for k, val in expected.items()), "bound profile readback mismatch")
            require((by_name["CLOUDFLARE_ACCOUNT_ID"]["type"] == "secret_text"
                     or by_name["CLOUDFLARE_ACCOUNT_ID"].get("text") == cfg["account"])
                    and all(by_name[key]["type"] == "secret_text" for key in (
                        "COORDINATOR_SECRET", "LEAF_SHARED_SECRET", "TABLES_READ_ACCESS_KEY_ID",
                        "TABLES_READ_SECRET_ACCESS_KEY", "OUTPUT_ACCESS_KEY_ID", "OUTPUT_SECRET_ACCESS_KEY",
                        "CONTROL_ACCESS_KEY_ID", "CONTROL_SECRET_ACCESS_KEY")), "profile secret binding drift")
            require(by_name["COORDINATOR"]["namespace_id"] == cfg["namespace"]
                    and by_name["NATIVE_EXECUTOR"]["namespace_id"] == cfg["apps"]["native"]["namespace"]
                    and by_name["LEAF"]["service"] == cfg["leaf"]
                    and by_name["CONTROL"]["bucket_name"] == cfg["control_bucket"],
                    "profile namespace or service binding mismatch")
        if check_serving and role != "active":
            require(self.serves(worker, pin["id"]), "serving Worker version drift")
        return pin["id"]

    def require_activation_budget(self):
        deadline_window(self.cfg, True)
        require(remaining(self.deadline, self.end) >= WORK + TAIL + self.cfg["handoff_seconds"],
                "monotonic handoff budget exhausted")

    def deploy(self, role):
        worker = self.cfg["door"]
        version = self.cfg["versions"][role]["id"]
        # CLI deployment output is informational. Independently verify serving state afterwards.
        args = [self.cfg["wrangler"], "versions", "deploy", version + "@100%", "--yes",
                "--durable-objects-code-update-mode", "immediate",
                "--name", worker, "--config", str(self.dir / "bridge.json")]
        timeout = self.operation_timeout(25)
        if role == "active":
            self.require_activation_budget()
            self.may_activate = True
        run_command(args, self.cf_env, timeout, capture=False)

    def serving_active(self):
        worker = self.cfg["door"]
        version = self.version("active")
        require(self.serves(worker, version), "bound version did not activate")
        return version

    def apps(self, verify_images=False):
        rows = {}
        for role, pin in self.cfg["apps"].items():
            info = self.wr("containers", "info", pin["id"], "--json")
            image = f"registry.cloudflare.com/{self.cfg['account']}/{pin['image']}"
            configuration = info["configuration"]
            tag = configuration["image"]
            namespace = self.cfg["namespace"] if role == "coordinator" else pin["namespace"]
            require(info["id"] == pin["id"] and info["account_id"] == self.cfg["account"]
                    and info["durable_objects"]["namespace_id"] == namespace
                    and info["scheduling_policy"] == "default"
                    and type(info["max_instances"]) is int and info["max_instances"] == pin["max_instances"]
                    and app_shape_matches(configuration, pin["instance_type"])
                    and tag in (f"{image}:{REVISION}", f"{image}@sha256:{pin['digest']}"),
                    "container image config drift")
            if verify_images:
                auth = base64.b64encode(("v1:" + self.creds["registry"]).encode()).decode()
                ref = tag.removeprefix(image)[1:]
                digest = http_json("registry.cloudflare.com",
                                   f"/v2/{self.cfg['account']}/{pin['image']}/manifests/{ref}",
                                   {"Authorization": f"Basic {auth}", "Accept":
                                    "application/vnd.oci.image.manifest.v1+json, "
                                    "application/vnd.docker.distribution.manifest.v2+json"},
                                   method="HEAD", header="Docker-Content-Digest")
                require(digest == "sha256:" + pin["digest"], "registry manifest digest drift")
            rows[role] = self.app_inventory(pin["id"])
        return rows

    def app_inventory(self, app_id):
        # Wrangler's exact search filters rows, and its JSON join drops unmatched deployments.
        path = f"/containers/dash/applications/{app_id}/instances"
        inventory = {"instances": [], "durable_objects": []}
        cursors = set()
        query: dict[str, Any] = {"per_page": 50}
        while True:
            doc = self.cf_document(f"{path}?{urlencode(query)}", bearer=self.creds["management"])
            result, info = doc.get("result"), doc.get("result_info")
            if doc.get("errors") != [] or not isinstance(info, dict) or not isinstance(result, dict):
                raise Refused("incomplete placement inventory")
            per_page = info.get("per_page", query["per_page"])
            page_token = query.get("page_token")
            require(type(per_page) is int and per_page == query["per_page"]
                    and info.get("page_token", page_token) == page_token,
                    "placement inventory pagination mismatch")
            instances = result.get("instances")
            actors = result.get("durable_objects", [])
            if not isinstance(instances, list) or not isinstance(actors, list):
                raise Refused("incomplete placement inventory")
            for row in instances:
                require(isinstance(row, dict) and isinstance(row.get("id"), str) and row["id"].strip(),
                        "invalid container deployment row")
                inventory["instances"].append(row["id"])
            for actor in actors:
                require(isinstance(actor, dict) and matches(actor.get("id"), SHA),
                        "invalid container actor row")
                deployment, placement = actor.get("deployment_id"), actor.get("placement_id")
                require(all(ref is None or (isinstance(ref, str) and ref.strip())
                            for ref in (deployment, placement)),
                        "malformed container assignment")
                inventory["durable_objects"].append({
                    "id": actor["id"], "deployment_id": deployment, "placement_id": placement
                })
            cursor = info.get("next_page_token")
            if cursor is None:
                return inventory
            require(isinstance(cursor, str) and cursor.strip() and cursor not in cursors,
                    "invalid placement inventory cursor")
            cursors.add(cursor)
            query["page_token"] = cursor

    def fetch(self, scope, bucket, key, name):
        path = self.dir / name
        meta = self.aws(scope, "get-object", "--bucket", bucket, "--key", key, str(path))
        require(path.stat().st_size <= MAX_JSON, "oversized object readback")
        return path.read_bytes(), meta

    def listing(self, scope, bucket, prefix, keys):
        doc = self.aws(scope, "list-objects-v2", "--bucket", bucket, "--prefix", prefix,
                       "--max-keys", "2", "--no-paginate")
        found = [row["Key"] for row in doc.get("Contents", [])]
        require(doc["IsTruncated"] is False and doc["Prefix"] == prefix and
                not doc.get("CommonPrefixes") and doc["KeyCount"] == len(found) and found == keys,
                "unexpected objects in scoped prefix")

    def w1(self, phase):
        pin = self.cfg["prior_w1"]
        body, _ = self.fetch("w1_reader", pin["bucket"], pin["key"], f"w1-{phase}.bin")
        require(hashlib.sha256(body).hexdigest() == pin["sha256"], "original W1 STOP drift")
        return True

    def seed_stop(self):
        ctl = self.cfg["control_bucket"]
        self.listing("control_operator", ctl, self.cfg["prefix"], [])
        self.listing("result_reader", self.cfg["exchange_bucket"], self.cfg["prefix"], [])
        seed = {"version": 1, "stopped_by": self.cfg["owner"], "reason": "private export preflight",
                "at_ms": now_ms()}
        path = self.dir / "seed.json"
        write_receipt(path, encode(seed))
        self.aws("control_operator", "put-object", "--bucket", ctl, "--key", self.stop_key,
                 "--if-none-match", "*", "--body", str(path))
        self.seeded = True
        body, meta = self.fetch("control_operator", ctl, self.stop_key, "seed-readback.bin")
        require(body == path.read_bytes() and matches(meta["ETag"], r'"[a-f0-9]{32}"'),
                "STOP seed readback differs")
        self.listing("control_operator", ctl, self.cfg["prefix"], [self.stop_key])
        return meta["ETag"]

    def receipt(self, method="GET", timeout=6):
        return http_json("127.0.0.1", PROFILE + ("stop" if method == "POST" else "receipt"),
                         {"x-axon-coordinator-secret": self.creds["coordinator"]}, port=self.port,
                         method=method, timeout=timeout, keep_status=method == "POST")

    def bridge_start(self):
        pin = self.cfg["files"]["bridge"]
        require(sha(Path(pin["path"])) == pin["sha256"], "bridge source hash drift")
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", self.port))
        self.bridge = subprocess.Popen(
            [self.cfg["wrangler"], "dev", "--ip", "127.0.0.1", "--port", str(self.port),
             "--config", str(self.dir / "bridge.json"), "--persist-to", str(self.dir / "bridge-state")],
            env=self.cf_env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True)

    def ssh(self):
        guest = self.cfg["guest"]
        return [guest["ssh"], "-F", guest["config"], "-o", "BatchMode=yes",
                "-o", "StrictHostKeyChecking=yes", "-o", "ExitOnForwardFailure=yes",
                "-o", "ControlMaster=no", "-o", "ControlPath=none", "-o", "ConnectTimeout=5"]

    def guest_command(self, mode):
        guest = self.cfg["guest"]
        digest = self.launcher_sha256
        if digest is None:
            raise Refused("guest launcher pin missing")
        return [*self.ssh(), guest["host"], shlex.join(
            [guest["python"], "-I", "-B", "-c", GUEST_BOOTSTRAP, guest["launcher"], digest, mode])]

    def input_path(self, role):
        # Shared-path launches keep the host path; guest-local launches name the staged guest copy.
        if guest_local(self.cfg):
            return self.cfg["guest"]["inputs"][role]
        return self.cfg["files"][role]["path"]

    def out_dir(self):
        return Path(self.cfg["guest"]["run_dir"]) if guest_local(self.cfg) else self.dir

    def guest_prepare(self):
        guest = self.cfg["guest"]
        digests = {role: self.cfg["files"][role]["sha256"] for role in GUEST_INPUT_ROLES}
        request = {"run_dir": guest["run_dir"], "min_free_bytes": guest["min_free_bytes"],
                   "inputs": {role: {"path": guest["inputs"][role], "sha256": digests[role]}
                              for role in GUEST_INPUT_ROLES}}
        result = run_command(self.guest_command("--guest-prepare"), self.base_env,
                             self.operation_timeout(GUEST_PREPARE_TIMEOUT), payload=encode(request))
        require(isinstance(result, dict) and set(result) == {"anchor", "filesystem", "inputs", "backing", "probes"}
                and result["filesystem"] == "ext4" and result["inputs"] == digests
                and isinstance(result["anchor"], dict) and result["anchor"].get("run_dir") == guest["run_dir"],
                "guest run directory or input drift")
        return result

    def receive_frame(self, frames, name):
        header, data = frames.frame()
        require(header.get("name") == name, "receipt frame order drift")
        state = header.get("state")
        if state == "present":
            size = header.get("size")
            require(type(size) is int and size == len(data) and size <= GUEST_RECEIPTS[name], "receipt size drift")
            require(hashlib.sha256(data).hexdigest() == header.get("sha256"), "receipt digest drift")
            publish_no_clobber(self.dir / name, data)
            return {"state": "present", "size": size, "sha256": header["sha256"]}
        require(state in ("absent", "refused"), "receipt state drift")
        return {"state": state, "reason": header.get("reason")}

    def pull_receipts(self):
        # The submission is published as its frame completes, so a later malformed frame cannot take it back.
        # Score files are transmitted only for a final producer, and the launch succeeds only with all three.
        published, meta = {}, None
        try:
            with guest_frames(self.guest_command("--guest-read"), self.base_env, RECEIPT_PULL_TIMEOUT,
                              encode({"anchor": self.anchor, "files": GUEST_RECEIPTS, "execution_id": self.cfg["id"]}),
                              RECEIPT_STREAM_LIMIT) as frames:
                published[GUEST_SUBMISSION] = self.receive_frame(frames, GUEST_SUBMISSION)
                meta_header, _ = frames.frame()
                require(meta_header.get("name") == GUEST_META and meta_header.get("state") == "present"
                        and isinstance(meta_header.get("meta"), dict), "receipt meta frame drift")
                meta = meta_header["meta"]
                if meta.get("final") is True:
                    for name in (GUEST_SCORE_JSON, GUEST_SCORE_MD):
                        published[name] = self.receive_frame(frames, name)
                frames.expect_eof()
        finally:
            self.retain("guest-receipt-manifest", {"meta": meta, "files": published})
        final = bool(meta and meta.get("final") is True)
        complete = final and all(published.get(name, {}).get("state") == "present" for name in GUEST_RECEIPTS)
        refused = [name for name, row in published.items() if row["state"] == "refused"]
        require(not refused, "guest receipt refused")
        return {"final": final, "complete": complete, "files": published}

    def start_guest_forward(self):
        if self.cfg.get("guest"):
            endpoint = f"127.0.0.1:{self.port}"
            # Route OpenSSH's protocol diagnostics to a private pipe, separate from stderr and banners.
            self.forward = subprocess.Popen([
                *self.ssh(), "-N", "-o", "ForkAfterAuthentication=no", "-o", "PermitLocalCommand=no",
                "-o", "LogLevel=DEBUG1", "-E", "/dev/fd/1", "-R", f"{endpoint}:{endpoint}",
                self.cfg["guest"]["host"]], env=self.base_env, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
            log = self.forward.stdout
            require(log is not None, "guest forward confirmation pipe missing")
            threading.Thread(target=self.observe_guest_forward, args=(log, endpoint), daemon=True).start()

    def observe_guest_forward(self, log, endpoint):
        # Match only the remote-forward success callback for this exact OpenSSH process and endpoint pair.
        ack = f"debug1: remote forward success for: listen {endpoint}, connect {endpoint}".encode("ascii")
        with log, contextlib.suppress(OSError):
            line_start = True
            while line := log.readline(4096):
                if line_start and line in (ack + b"\n", ack + b"\r\n"):
                    self.forward_ready.set()
                line_start = line.endswith(b"\n")

    def verify_guest_listener(self, present, timeout=8):
        if not self.cfg.get("guest"):
            return
        result = run_command(self.guest_command("--guest-listeners"), self.base_env, timeout)
        require(isinstance(result, list) and all(isinstance(x, str) for x in result),
                "invalid guest listener reply")
        listeners = [x for x in result if x.endswith(f":{self.port}")]
        require(listeners == ([f"127.0.0.1:{self.port}"] if present else []),
                "guest forwarding listener drift")

    def bench_command(self, role, argv, env, timeout, capture=False, bind=None):
        timeout = self.operation_timeout(timeout)
        if not self.cfg.get("guest"):
            require(sha(Path(argv[0])) == self.cfg["files"][role]["sha256"], "local executable hash drift")
            return run_command(argv, env, timeout, capture=capture)
        request = {"argv": argv, "env": env, "timeout": max(0, timeout - 2),
                   "digest": self.cfg["files"][role]["sha256"], "capture": capture}
        if guest_local(self.cfg):
            # Each bound argument is re-verified on the guest and invoked through its descriptor.
            require(bind is not None, "guest-local invocation must bind its inputs")
            request["bind"] = {str(index): {"path": argv[index], "sha256": self.cfg["files"][name]["sha256"]}
                               for index, name in bind.items()}
            request["role"] = role
            if role == "benchmark":
                require(self.anchor is not None, "guest run directory not prepared")
                request["anchor"] = self.anchor
                request["execution_id"] = self.cfg["id"]
        return run_command(self.guest_command("--guest-exec"), self.base_env, timeout,
                           capture=capture, payload=encode(request))

    def wait_bridge_ready(self):
        started = time.monotonic()
        margin = self.cfg["handoff_seconds"]
        # Keep the entire activation handoff, work window, and STOP tail available.
        spare = remaining(self.deadline, self.end) - WORK - TAIL - margin
        phase_end = self.phase_end
        self.phase_end = min(phase_end, started + max(0, min(margin, spare)))
        failure: dict[str, str | int] = {"step": "bridge-start", "category": "deadline"}
        guest = self.cfg.get("guest")

        def check_processes():
            for step, proc in (("bridge-start", self.bridge), ("guest-forward", self.forward)):
                if proc is None:
                    continue
                code = proc.poll()
                if code is not None:
                    failure.update(step=step, category="process-exit", exit_code=code)
                    raise Refused("readiness process exited")

        try:
            self.operation_timeout(margin)
            failure["category"] = "start-failed"
            self.bridge_start()
            require(self.bridge is not None, "private bridge not started")
            if guest:
                check_processes()
                failure.update(step="guest-vacancy", category="unverified")
                self.verify_guest_listener(False, timeout=self.operation_timeout(5))
                self.operation_timeout(margin)
                failure.update(step="guest-forward", category="start-failed")
                self.start_guest_forward()
                require(self.forward is not None, "guest forward not started")
                failure["category"] = "confirmation-missing"
                while not self.forward_ready.is_set():
                    check_processes()
                    time.sleep(self.operation_timeout(0.25))
            while True:
                check_processes()
                failure.update(step="guest-listener" if guest else "door-health", category="listener-stalled")
                try:
                    if guest:
                        self.verify_guest_listener(True, timeout=self.operation_timeout(5))
                        failure["step"] = "door-health"
                        # Use the same pinned SSH route and loopback port as the benchmark.
                        timeout = self.operation_timeout(5)
                        reply = run_command(self.guest_command("--guest-bridge-health"), self.base_env, timeout,
                                            payload=encode({"port": self.port, "timeout": min(2, timeout)}))
                    else:
                        reply = bridge_health(self.port, self.operation_timeout(2))
                except ValueError:
                    reply = None
                except (OSError, Refused, subprocess.TimeoutExpired):
                    left = self.phase_end - time.monotonic()
                    if left <= 0:
                        check_processes()
                        raise
                    time.sleep(min(0.25, left))
                    continue
                check_processes()
                self.operation_timeout(margin)
                if isinstance(reply, list) and len(reply) == 2 and type(reply[0]) is int:
                    status, ready = reply
                    if status == 200 and ready is True:
                        break
                    if 100 <= status <= 599:
                        failure["http_status"] = status
                failure["category"] = "invalid-reply"
                raise Refused("invalid readiness reply")
            failure.update(step="closed-serving", category="unverified")
            require(self.serves(self.cfg["door"], self.cfg["versions"]["closed"]["id"]),
                    "pinned closed Door is not serving")
            self.operation_timeout(margin)
            check_processes()
        except Exception:
            failure["elapsed_ms"] = max(0, int((time.monotonic() - started) * 1000))
            self.retain("bridge-readiness-failure", failure)
            raise
        finally:
            self.phase_end = phase_end

    def wait_fresh(self):
        require(self.bridge is not None, "private bridge not started")
        until = time.monotonic() + self.cfg["handoff_seconds"]
        while time.monotonic() < until:
            if self.bridge is None or self.bridge.poll() is not None:
                raise Refused("private bridge exited")
            try:
                doc = self.receipt(timeout=2)
                self.verify_guest_listener(True)
            except (OSError, http.client.HTTPException, Refused):
                time.sleep(0.25)
                continue
            require(doc["launch"] is None and doc["stop"] is None and doc["inactivity"] is None
                    and doc["running"] is False, "namespace already used")
            return doc
        raise Refused("private bridge not ready")

    def benchmark(self):
        cfg = self.cfg
        base = f"http://127.0.0.1:{self.port}"
        out = self.out_dir()
        args = [self.input_path("benchmark"), "run",
                "--target", "cloudflare", "--allow-hosted", "--front-door", base,
                "--catalog", self.catalog, "--dataset", self.input_path("dataset"),
                "--fixture-sha256", cfg["files"]["dataset"]["sha256"], "--fixture-prefix", "1g/",
                "--pricing", self.input_path("pricing"), "--tables-s3-endpoint", self.endpoint,
                "--output-root", self.root, "--output-s3-endpoint", self.endpoint,
                "--control-bucket", cfg["control_bucket"], "--bucket-allowlist",
                ",".join(cfg[k] for k in ("fixture_bucket", "exchange_bucket", "control_bucket")),
                "--stop-owner", cfg["owner"], "--spend-cap-usd", str(cfg["budget"]["application_cap_usd"]),
                "--pinned-w2-execution-id", cfg["id"], "--workloads", "W2", "--concurrency", "1",
                "--reps", "0", "--deadline-ms", str(WORK * 1000), "--keep-results",
                "--json", str(out / "score.json"), "--markdown", str(out / "score.md")]
        scopes = self.creds["scopes"]
        env = {**self.base_env, **credential_env(scopes["fixture_reader"]),
               "BENCH_OUTPUT_ACCESS_KEY_ID": scopes["result_reader"]["id"],
               "BENCH_OUTPUT_SECRET_ACCESS_KEY": scopes["result_reader"]["key"],
               "COORDINATOR_SECRET": self.creds["coordinator"],
               # #301 requires a nonempty value at startup even with no metrics sources.
               "LEAF_SHARED_SECRET": "unused-pinned-w2",
               "CLOUDFLARE_ACCOUNT_ID": cfg["account"], "TMPDIR": str(out)}
        bind = {0: "benchmark", args.index("--dataset") + 1: "dataset", args.index("--pricing") + 1: "pricing"}
        self.bench_command("benchmark", args, env, remaining(self.deadline - TAIL * 1000, self.end - TAIL),
                           bind=bind if guest_local(cfg) else None)

    def drain(self, initial):
        end = time.monotonic() + DRAIN
        seen = set()
        native = True
        while time.monotonic() < end:
            self.operation_timeout(2)
            try:
                rows = self.apps()
            except (OSError, ValueError, KeyError, http.client.HTTPException, Refused):
                time.sleep(2)
                continue
            seen.update(actor["id"] for actor in rows["coordinator"]["durable_objects"])
            native &= not any(rows["native"].values())
            if all(app_unplaced(inventory) for inventory in rows.values()):
                return {"rows": rows, "observed_at_ms": now_ms(), "zero_native": native,
                        "coordinator_ids": sorted(seen - initial["coordinator"])}
            time.sleep(2)
        raise Refused("Cloudflare placements still active")

    def local_drain(self):
        try:
            stop_process(self.forward)
        finally:
            stop_process(self.bridge)
        self.verify_guest_listener(False)
        with socket.socket() as probe:
            probe.settimeout(2)
            require(probe.connect_ex(("127.0.0.1", self.port)) == errno.ECONNREFUSED,
                    "loopback bridge listener remains")
        return True

    def rollback(self):
        worker = self.cfg["door"]
        closed = self.cfg["versions"]["closed"]["id"]

        def closed_is_serving():
            try:
                return self.serves(worker, closed)
            except Exception:
                return False

        observe_until = None
        while time.monotonic() < self.phase_end:
            try:
                if closed_is_serving():
                    return self.version("closed")
                if observe_until is None or time.monotonic() >= observe_until:
                    self.version("closed", check_serving=False)
                    if observe_until is not None and closed_is_serving():
                        return self.version("closed")
                    try:
                        self.deploy("closed")
                    finally:
                        # Both acknowledgement and reply loss can precede serving readback.
                        observe_until = time.monotonic() + ROLLBACK_OBSERVATION
            except Exception:
                pass
            time.sleep(max(0, min(ROLLBACK_BACKOFF, self.phase_end - time.monotonic())))
        raise Refused("pinned closed Worker version unconfirmed by rollback deadline")

    def stop_profile(self):
        last = None
        if self.bridge is None:
            return None
        # One manual delivery leaves the second manual slot and the alarm capacity available.
        left = remaining(self.deadline, self.end)
        if left > 20:
            self.attempt("profile-stop", lambda: self.receipt("POST", timeout=19))
        while (left := remaining(self.deadline, self.end)) > 0:
            try:
                last = self.receipt(timeout=min(4, left))
                if last["launch"] is None or stop_confirmed(last, self.cfg):
                    return last
            except (OSError, ValueError, KeyError, http.client.HTTPException, Refused):
                pass
            time.sleep(min(1, left))
        return last

    def retired_stop(self):
        cfg = self.cfg
        scope = "control_operator"
        raw, _ = self.fetch(scope, cfg["control_bucket"], self.stop_key, "retired-stop.bin")
        stop = decode(raw)
        require(stop["version"] == 1 and stop["stopped_by"] == cfg["owner"]
                and stop["reason"] == RETIRE_REASON and self.started <= stop["at_ms"] <= now_ms(),
                "retired STOP identity unconfirmed")
        return stop

    def fence(self):
        cfg = self.cfg
        raw, _ = self.fetch("control_operator", cfg["control_bucket"], self.record_key, "execution-record.bin")
        record = decode(raw)
        execution_state(record, cfg)
        return record

    def ledger(self):
        cfg = self.cfg
        body, _ = self.fetch("control_operator", cfg["control_bucket"],
                             cfg["prefix"] + "_ops/ledger.json", "ledger.bin")
        doc = decode(body)
        require(doc["version"] == 1 and doc["executions"] == 1 and doc["open"] == {}
                and type(doc["usd"]) in (int, float)
                and 0 <= doc["usd"] <= cfg["budget"]["application_cap_usd"],
                "application ledger did not settle one execution under cap")
        return doc

    def verify_leases(self):
        scopes = self.creds["scopes"]
        require({pair["id"] for pair in scopes.values()} <= self.visible_token_ids(),
                "approved leases missing from account token inventory")
        rows = {}
        for role, pair in scopes.items():
            row = self.account_tokens(pair["id"])["result"]
            require(row["id"] == pair["id"] and row["status"] == "active"
                    and expiry(row["expires_on"]) == expiry(pair["expires_on"])
                    and hashlib.sha256(encode(row["policies"])).hexdigest() == pair["policies_sha256"],
                    "provider R2 lease differs from approved scope")
            self.verified_leases.add(role)
            rows[role] = {"expires_on": row["expires_on"], "policies_sha256": pair["policies_sha256"]}
        return rows

    def fallback_fence(self):
        # The profile and its alarm had their entire STOP reserve. Use only the separately
        # scoped control credentials and the retained coordinator's programmatic fence.
        scope = self.creds["scopes"]["control_operator"]
        exchange = self.creds["scopes"]["result_reader"]
        env = {**self.base_env, **credential_env(exchange), "OUTPUT_URI_PREFIX": self.root,
               "CONTROL_AWS_ACCESS_KEY_ID": scope["id"], "CONTROL_AWS_SECRET_ACCESS_KEY": scope["key"],
               "CONTROL_BUCKET": self.cfg["control_bucket"], "AWS_ENDPOINT": self.endpoint,
               "CLOUDFLARE_ACCOUNT_ID": self.cfg["account"]}
        args = [self.input_path("front_door"), "stop", "--json",
                "--reason", RETIRE_REASON, "--owner", self.cfg["owner"], "--allow-hosted",
                "--hosted-target", "cloudflare", "--stop-owner", self.cfg["owner"],
                "--bucket-allowlist", self.cfg["exchange_bucket"] + "," + self.cfg["control_bucket"],
                "--spend-cap-usd", str(self.cfg["budget"]["application_cap_usd"])]
        # The independent command's external transport does not debit the profile's STOP pool.
        reply = self.bench_command("front_door", args, env, 45, capture=True,
                                   bind={0: "front_door"} if guest_local(self.cfg) else None)
        require(reply["publication_fenced"] is True and reply["fence"]["failed"] == [],
                "independent STOP fence refused")
        return reply

    def visible_token_ids(self):
        # Only a complete, successful account-scoped inventory can prove absence.
        ids = set()
        page = 1
        total = None
        while True:
            doc = self.account_tokens(page=page)
            rows = doc["result"]
            info = doc["result_info"]
            if total is None:
                total = info["total_count"]
            require(doc["errors"] == [] and isinstance(rows, list) and type(total) is int and total >= 0
                    and info["page"] == page and info["per_page"] == 50
                    and info["count"] == len(rows) == min(50, total - len(ids))
                    and info["total_count"] == total, "incomplete account token inventory")
            for row in rows:
                token_id = row["id"]
                require(matches(token_id, HEX32) and token_id not in ids, "ambiguous account token inventory")
                ids.add(token_id)
            if len(ids) == total:
                return ids
            page += 1

    def revoke(self):
        scopes = self.creds["scopes"]
        acknowledged = {}
        for role, pair in scopes.items():
            try:
                row = self.account_tokens(pair["id"], revoke=True)["result"]
                acknowledged[role] = row["id"] == pair["id"]
            except Exception:
                acknowledged[role] = False
        self.attempt("revocation-delete-acknowledged", lambda: acknowledged)

        closeout_end = self.phase_end
        self.phase_end = min(closeout_end, time.monotonic() + TOKEN_READBACK_WINDOW)
        try:
            visible = self.visible_token_ids()
        except Exception:
            return dict.fromkeys(scopes, False)
        finally:
            self.phase_end = closeout_end
        # A scoped list may omit tokens outside its visibility. Establish authority
        # for each ID by prior exact token readback or an exact DELETE acknowledgement.
        return {role: (acknowledged[role] or role in self.verified_leases)
                and pair["id"] not in visible for role, pair in scopes.items()}

    def meter(self, profile, drain):
        cfg = self.cfg
        require(profile_identity(profile, cfg), "no launch attribution")
        label = "axon_w2_launch=" + profile["launch"]["label"]
        window = {"start": iso(profile["launch"]["reserved_at"]), "end": iso(drain["observed_at_ms"] + 1000)}
        # Adaptive analytics can arrive after this first read. Retain the raw observation and
        # leave the provider reserve pending until the named owner verifies placement coverage.
        query = """query($account:String,$start:Time,$end:Time,$label:String) {
          viewer { accounts(filter:{accountTag:$account}) {
            containersUsageAdaptiveGroups(limit:1000, filter:{
              datetime_geq:$start, datetime_leq:$end, labels_has:$label
            }) { dimensions { applicationId instanceId placementId }
                 sum { txBytes cpuTimeSec allocatedMemory allocatedDisk } }
          } }
        }"""
        result = http_json("api.cloudflare.com", "/client/v4/graphql",
                           {"Authorization": f"Bearer {self.creds['management']}"},
                           method="POST", data={"query": query, "variables":
                               {"account": cfg["account"], "label": label, **window}}, timeout=self.operation_timeout(12))
        return {"label": label, "window": window, "response": result,
                "application": cfg["apps"]["coordinator"]["id"],
                "observed_instances": drain["coordinator_ids"]}

    def run(self):
        cfg = self.cfg
        initial = {}
        client_ok = False
        phase = "preflight"
        try:
            self.retain("budget", cfg["budget"])
            self.retain("leases-before", self.verify_leases())
            self.retain("closed-before", self.version("closed"))
            self.retain("leaf-before", self.version("leaf"))
            self.retain("active-before", self.version("active"))
            rows = self.apps(verify_images=True)
            require(not any(rows["native"].values()) and app_unplaced(rows["coordinator"]),
                    "applications already active")
            initial = {role: {actor["id"] for actor in inventory["durable_objects"]}
                       for role, inventory in rows.items()}
            self.retain("apps-before", rows)
            self.retain("w1-before", self.w1("before"))
            self.verify_guest_listener(False)
            if guest_local(cfg):
                # Before any provider mutation: the fresh run directory and pinned inputs must match.
                phase = "guest-preflight"
                preflight = self.guest_prepare()
                self.retain("guest-preflight", preflight)
                self.anchor = preflight["anchor"]
            deadline_window(cfg, True)
            phase = "aws-exclusion"
            self.retain("aws-exclusion", self.aws_exclusion())
            deadline_window(cfg, True)
            phase = "seed"
            etag = self.seed_stop()
            phase = "bridge-readiness"
            self.wait_bridge_ready()
            self.require_activation_budget()
            phase = "activate"
            self.retain("activation-intent", {"execution_id": cfg["id"], "deadline_ms": self.deadline})
            write_receipt(self.interlock, encode({"execution_id": cfg["id"], "evidence": str(self.dir)}))
            self.require_activation_budget()
            self.deploy("active")
            self.retain("active-serving", self.serving_active())
            self.retain("fresh-profile", self.wait_fresh())
            self.fresh_profile_verified = True
            require(remaining(self.deadline, self.end) >= WORK + TAIL, "work budget consumed during handoff")
            phase = "resume"
            body, meta = self.fetch("control_operator", cfg["control_bucket"], self.stop_key, "pre-resume-stop.bin")
            require(body == (self.dir / "seed.json").read_bytes() and meta["ETag"] == etag,
                    "STOP changed before resume")
            # R2 does not document conditional DeleteObject. This fresh prefix has one
            # campaign writer, and no workload or control route has opened it yet.
            self.retain("resume-intent", {"execution_id": cfg["id"]})
            self.may_resume = True
            self.aws("control_operator", "delete-object", "--bucket", cfg["control_bucket"], "--key", self.stop_key)
            self.listing("control_operator", cfg["control_bucket"], cfg["prefix"], [])
            require(remaining(self.deadline, self.end) >= WORK + TAIL, "work budget consumed before benchmark")
            phase = "benchmark"
            self.retain("benchmark-intent", {"execution_id": cfg["id"], "root": self.root})
            self.may_submit = True
            self.benchmark()
            client_ok = True
        except Exception:
            self.attempt("interrupted-phase", lambda: phase)
        finally:
            profile = closed = retired = record = drain = revoked = ledger = w1 = None
            ordered_drain = False
            self.phase_end = self.closeout_end - REVOCATION_RESERVE
            try:
                if self.may_activate:
                    try:
                        profile = self.attempt("profile-receipt", self.stop_profile)
                    finally:
                        cleanup_end = self.phase_end
                        self.phase_end = min(cleanup_end - EMERGENCY_ROLLBACK_RESERVE,
                                             time.monotonic() + ROLLBACK_WINDOW)
                        try:
                            closed = self.attempt("closed-serving", self.rollback)
                        finally:
                            self.phase_end = cleanup_end
                listeners = self.attempt("listeners-drained", self.local_drain)
                if self.may_activate:
                    cleanup_end = self.phase_end
                    self.phase_end -= EMERGENCY_ROLLBACK_RESERVE
                    try:
                        drain = self.attempt("placements-drained", self.drain, initial)
                    finally:
                        self.phase_end = cleanup_end
                    closed_after_drain = self.attempt("closed-after-drain", self.version, "closed")
                    ordered_drain = bool(closed and closed_after_drain and drain)
                    closed = closed_after_drain
                    if not closed:
                        closed = self.attempt("emergency-rollback", self.rollback)
                    if self.may_resume:
                        if closed and drain and not stop_confirmed(profile, cfg):
                            self.attempt("independent-stop", self.fallback_fence)
                        retired = self.attempt("exact-stop", self.retired_stop)
                    if self.may_submit:
                        record = self.attempt("exact-fence", self.fence)
                        ledger = self.attempt("settled-ledger", self.ledger) if client_ok else None
                    w1 = self.attempt("w1-after", self.w1, "after")
            finally:
                # Verified or not, end the attempt-owned leases after the bounded recovery work.
                self.phase_end = self.closeout_end
                revoked = self.attempt("revocation", self.revoke)
                if drain and profile:
                    self.attempt("provider-usage", self.meter, profile, drain)
        # Receipt transfer is its own phase after safety closeout. Its timer is armed only now, and it is
        # disarmed afterwards, so the closeout watchdog itself is never extended.
        receipts = None
        if self.may_submit and guest_local(cfg):
            self.arm(RECEIPT_PHASE_TIMEOUT)
            try:
                receipts = self.attempt("guest-receipts", self.pull_receipts)
            finally:
                self.arm(0)
        # Score files count only from a final producer. A failed or partial pull can never supply that.
        ready = client_ok and (not guest_local(cfg) or (receipts is not None and receipts["complete"] is True))
        parity = False
        if ready and isinstance(record, dict) and "state" in record:
            try:
                verify_score(get_json(self.dir / "score.json"), get_json(self.dir / "score.json.submission.json"),
                             cfg, record)
                parity = True
            except Exception:
                pass
        unconfirmed_revocations = [role for role in SCOPES if not revoked or revoked.get(role) is not True]
        settled = bool(self.fresh_profile_verified and closed and ordered_drain and drain
                       and drain["zero_native"] and listeners and w1
                       and (not self.may_resume or retired) and (not self.may_submit or record)
                       and not unconfirmed_revocations)
        success = bool(settled and parity and ledger)
        closeout = {
            "result": "verified_with_billing_pending" if success else "unresolved_or_failed",
            "execution_id": cfg["id"], "may_submit": self.may_submit, "seeded": self.seeded,
            "closure_verified": settled, "verified_parity": parity,
            "unconfirmed_revocations": unconfirmed_revocations,
            "billing_reconciliation": {"owner": cfg["budget"]["billing_owner"], "reserve_held": True},
        }
        if guest_local(cfg):
            # Added only for guest-local launches, so the shared-path closeout schema is unchanged.
            closeout["guest_receipts_pulled"] = receipts is not None
            closeout["guest_final"] = bool(receipts and receipts["final"])
            closeout["guest_receipts_complete"] = bool(receipts and receipts["complete"])
        self.retain("closeout", closeout)
        if success or (settled and not self.may_submit):
            self.interlock.unlink()
            sync_directory(self.interlock.parent)
        return 0 if success else 2


def guest_mode(mode):
    if mode == "--guest-listeners":
        output = subprocess.run(["ss", "-H", "-ltn"], env={"PATH": os.defpath},
                                timeout=4, check=True, capture_output=True, text=True)
        print(json.dumps([row.split()[3] for row in output.stdout.splitlines()]))
        return 0
    if mode == "--guest-bridge-health":
        request = decode(sys.stdin.buffer.read(256))
        port, timeout = request["port"], request["timeout"]
        require(type(port) is int and 1024 <= port <= 65535 and type(timeout) in (float, int)
                and 0 < timeout <= 2, "invalid bridge health probe")
        print(encode(bridge_health(port, timeout)).decode())
        return 0
    if mode == "--guest-exec":
        request = decode(sys.stdin.buffer.read(MAX_JSON + 1))
        result = exec_guest(request)
        if request["capture"]:
            print(json.dumps(result))
        return 0
    if mode == "--guest-prepare":
        print(encode(prepare_guest(decode(sys.stdin.buffer.read(MAX_JSON + 1)))).decode())
        return 0
    if mode == "--guest-read":
        read_guest_stream(decode(sys.stdin.buffer.read(MAX_JSON + 1)), sys.stdout.buffer)
        return 0
    raise Refused("invalid guest helper mode")


def execute(config_path, credentials_path):
    checkout = Path(__file__).resolve().parents[5]
    require(not any(path.is_relative_to(checkout) for path in (config_path, credentials_path)),
            "private operator inputs must be outside this checkout")
    cfg = config(config_path)
    creds = read_credentials(credentials_path, cfg)
    lock_path = Path(cfg["campaign_lock"])
    interlock = lock_path.with_name(lock_path.name + ".unresolved")
    with private_file(lock_path).open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(not os.path.lexists(interlock), "campaign has an unresolved launch")
        end = deadline_window(cfg, True)
        evidence = Path(cfg["evidence_dir"])
        require(evidence.parent.stat().st_uid == os.getuid() and evidence.parent.stat().st_mode & 0o077 == 0,
                "evidence parent must be private")
        evidence.mkdir(mode=0o700)
        sync_directory(evidence.parent)
        # Preserve the one-use evidence directory across every outcome.
        write_receipt(evidence / "bridge.json", encode({
            "name": "private-w2-operator-bridge", "account_id": cfg["account"],
            "main": cfg["files"]["bridge"]["path"], "compatibility_date": "2026-11-01",
            "workers_dev": False, "preview_urls": False,
            "vars": {"PRIVATE_EXPORT_BOUND": "1"},
            "services": [{"binding": "DOOR", "service": cfg["door"], "remote": True}],
        }))
        # The detached owner keeps this same lock and performs teardown if its caller disappears.
        # The provider mutation cutoff is independent of the locked STOP tail.
        pid = os.fork()
        if pid == 0:
            os.setsid()
            for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
                signal.signal(sig, signal.SIG_IGN)
            code = 2

            def hard_deadline(_signum, _frame):
                raise Refused("detached closeout watchdog expired")

            signal.signal(signal.SIGALRM, hard_deadline)
            # The original hard watchdog covers STOP, rollback, drain, and revocation with no extension.
            signal.setitimer(signal.ITIMER_REAL, max(1, end + CLOSEOUT - time.monotonic()))
            try:
                operator = Operator(cfg, creds, evidence, end, interlock)
                # Only the post-closeout receipt phase re-arms the timer, and it does so with its own bound.
                operator.arm = lambda seconds: signal.setitimer(signal.ITIMER_REAL, seconds)
                code = operator.run()
            except BaseException:
                pass
            os._exit(code)
        _, status = os.waitpid(pid, 0)
        return os.waitstatus_to_exitcode(status)


if __name__ == "__main__":
    os.umask(0o077)
    if len(sys.argv) == 2:
        try:
            sys.exit(guest_mode(sys.argv[1]))
        except Exception:
            sys.exit(2)
    try:
        require(len(sys.argv) == 3, "expected private config and credential files")
        result = execute(Path(sys.argv[1]), Path(sys.argv[2]))
    except Exception:
        result = 2
    print("M3 W2 verified; billing reconciliation pending" if result == 0
          else "M3 W2 refused or unresolved; inspect private evidence", flush=True)
    sys.exit(result)
