"""Check synthetic bindings against runner output before exposing diagnostics."""
import json
from pathlib import Path
import sys

work = Path(sys.argv[1])
inputs = work / "synthetic-bindings.json"
if not inputs.exists():
    raise SystemExit(0)
keys = list(json.loads(inputs.read_text()).values())
leaf = json.loads(inputs.read_text())["LEAF_SHARED_SECRET"]
violated = False
paths = [
    work / "dev.log",
    work / "receipts/suite.jsonl",
    *[path for path in (work / "wrangler-logs").rglob("*") if path.is_file()],
]
for path in paths:
    if path.is_file() and leaf.encode() in path.read_bytes():
        violated = True
        if path.parent.name == "receipts":
            path.write_text('{"result":"fail","error":"synthetic_credential_found"}\n')
if violated:
    print("Synthetic leaf credential appeared in Wrangler logs or receipts")
if violated or int(sys.argv[2]):
    for path in (work / "dev.log", work / "cleanup.log"):
        if path.is_file():
            tail = path.read_bytes()[-10000:].decode(errors="replace")
            for value in keys:
                tail = tail.replace(value, "[credential]")
            print(tail)
raise SystemExit(int(violated))
