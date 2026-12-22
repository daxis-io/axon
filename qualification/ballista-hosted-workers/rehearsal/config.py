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
def render(lane):
    path = root / f"wrangler.{lane}.toml"
    rendered = path.read_text()
    for name in ("door", "leaf", "stop"):
        rendered = rendered.replace(f"<operator-{name}-name>", f"local-ballista-{name}")
    for name in ("control", "tables", "output"):
        rendered = rendered.replace(f"<operator-{name}-bucket>", f"local-ballista-{name}")
    return tomllib.loads(rendered)


door, stop, leaf = (render(lane) for lane in ("door", "stop", "leaf"))
bound = render("door")
bound["name"] = "local-ballista-bound-door"
del bound["containers"]
door["services"].append({"binding": "BOUND_DOOR", "service": bound["name"]})
assert all(not (c["workers_dev"] or c["preview_urls"] or c.get("routes")) for c in (door, stop, leaf))
assert door["containers"][0]["max_instances"] == 1
assert door["observability"]["enabled"] is True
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
for name, config in [("door", door), ("leaf", leaf), ("stop", stop), ("bound", bound)]:
    path = scratch / name
    path.mkdir()
    config["main"] = str(root / "door.mjs" if name == "bound" else root / "rehearsal" / (name + ".mjs"))
    (path / "wrangler.json").write_text(json.dumps(config))
    bindings = values if name in ("door", "bound") else {"LEAF_SHARED_SECRET": values["LEAF_SHARED_SECRET"]} if name == "leaf" else {}
    (path / ".dev.vars").write_text("".join(f"{key}={value}\n" for key, value in bindings.items()))
(scratch / "synthetic-bindings.json").write_text(json.dumps(values))
