"""Keep a small summary and selected synthetic top-level receipts, never shuffle/state."""
import hashlib
import json
from pathlib import Path
import sys

root=Path(sys.argv[1])
report=root/"report"
run=root/"work/run"
out=report/"joined"
out.mkdir()
priority=["joined-receipt.json","active-read-before-cancel.json","leaf-controls.json","runtime.json",
          "worker-gate.jsonl","proxy-events.json","cancel-active-read-job.json","cancel-active-read-stages.json",
          "width1-evidence.json","width2-evidence.json","fresh-width2-evidence.json"]
optional=sorted(p.name for p in run.glob("*") if p.suffix in {".json",".log"} and p.name not in priority)
budget=4*1024*1024
files={}
for name in priority + optional:
    p=run/name
    if p.is_symlink() or not p.is_file():
        continue
    total=p.stat().st_size
    cap=min(budget,512*1024)
    with p.open("rb") as stream:
        digest=hashlib.file_digest(stream,"sha256").hexdigest()
        stream.seek(0)
        data=stream.read(cap)
    if data:
        (out/(name+(".prefix" if cap<total else ""))).write_bytes(data)
    files[name]={"sha256":digest,"source_bytes":total,"retained_bytes":len(data),"truncated":len(data)<total}
    budget-=len(data)
for name in ("progress.log","build.log"):
    p=report/name
    if p.is_file() and p.stat().st_size>1024*1024:
        p.rename(root/name)
        with (root/name).open("rb") as stream:
            stream.seek(-1024*1024,2)
            (report/(name+".tail")).write_bytes(stream.read())
small=lambda name: (report/name).read_text().strip() if (report/name).is_file() else None
(report/"collection.json").write_text(json.dumps({"candidate_exit":small("candidate-exit.txt"),"phase":small("phase.txt"),
                                                 "joined_receipts":files},indent=2)+"\n")
