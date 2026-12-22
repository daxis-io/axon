"""Create disposable Wrangler configurations. The three checked-in configs stay placeholders."""
import json
from pathlib import Path
import secrets
import sys
import tomllib

root = Path(__file__).resolve().parents[1]
scratch = Path(sys.argv[1]).resolve()
(scratch / "base").mkdir()
(scratch / "late").mkdir()
(scratch / "base/Dockerfile").write_text("FROM ballista-one-container:ci\n")
(scratch / "late/Dockerfile").write_text(
    "FROM ballista-one-container:ci\nCOPY --chmod=0555 probe /qualify/probe\n"
    'ENTRYPOINT ["/qualify/probe"]\n'
)
door = tomllib.loads((root / "wrangler.door.toml").read_text())
stop = tomllib.loads((root / "wrangler.stop.toml").read_text())
leaf = tomllib.loads((root / "wrangler.leaf.toml").read_text())
assert all(not (c["workers_dev"] or c["preview_urls"] or c.get("routes")) for c in (door, stop, leaf))
assert door["containers"][0]["max_instances"] == 1
assert door["vars"]["OBSERVE_BALLISTA_PORTS"] == "0"
assert door["vars"]["OUTPUT_URI_PREFIX"] == stop["vars"]["OUTPUT_URI_PREFIX"] == leaf["vars"]["OUTPUT_URI_PREFIX"]
door["durable_objects"]["bindings"] = [
    {"name": "DOOR", "class_name": "RunnerDoor"},
    {"name": "LATE_DOOR", "class_name": "LateDoor"},
]
door["migrations"][0]["new_sqlite_classes"] = ["RunnerDoor", "LateDoor"]
door["containers"] = [
    {**door["containers"][0], "class_name": "RunnerDoor", "image": str(scratch / "base/Dockerfile")},
    {**door["containers"][0], "class_name": "LateDoor", "image": str(scratch / "late/Dockerfile")},
]
door["vars"]["OBSERVE_BALLISTA_PORTS"] = "1"
door["dev"] = {"ip": "127.0.0.1", "port": 18787, "enable_containers": True}
door["r2_buckets"] = [*stop["r2_buckets"], leaf["r2_buckets"][0]]
leaf["r2_buckets"] += stop["r2_buckets"]
values = {"DOOR_SECRET": secrets.token_hex(32), "LEAF_SHARED_SECRET": secrets.token_hex(32)}
for name, config in [("door", door), ("leaf", leaf), ("stop", stop)]:
    path = scratch / name
    path.mkdir()
    config["main"] = str(root / "rehearsal" / (name + ".mjs"))
    (path / "wrangler.json").write_text(json.dumps(config))
    bindings = values if name == "door" else {"LEAF_SHARED_SECRET": values["LEAF_SHARED_SECRET"]} if name == "leaf" else {}
    (path / ".dev.vars").write_text("".join(f"{key}={value}\n" for key, value in bindings.items()))
(scratch / "synthetic-bindings.json").write_text(json.dumps(values))
