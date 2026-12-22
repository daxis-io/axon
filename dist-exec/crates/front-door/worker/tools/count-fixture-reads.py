"""Report filesystem events for the pre-staged COUNT fixture between request boundaries."""
import ctypes
import json
import os
import struct
import sys

event = struct.Struct("iIII")
opened, accessed = 0x20, 0x01
libc = ctypes.CDLL(None, use_errno=True)
watch = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
if watch < 0:
    raise OSError(ctypes.get_errno(), "inotify_init1")

files = {}
for name in sys.argv[1:]:
    watch_id = libc.inotify_add_watch(watch, os.fsencode(name), opened | accessed)
    if watch_id < 0 or watch_id in files:
        raise OSError(ctypes.get_errno(), f"inotify_add_watch: {name}")
    files[watch_id] = os.path.basename(name)

print("ready", flush=True)
for _ in sys.stdin:
    observations = []
    while True:
        try:
            data = os.read(watch, 65536)
        except BlockingIOError:
            break
        for watch_id, mask, _, length in event.iter_unpack(data):
            if length or watch_id not in files or mask not in (opened, accessed):
                raise RuntimeError(f"invalid inotify event: {watch_id} {mask} {length}")
            observations.append({"file": files[watch_id], "op": "open" if mask == opened else "access"})
    print(json.dumps(observations), flush=True)
