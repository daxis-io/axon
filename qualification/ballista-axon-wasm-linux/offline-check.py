"""Read-only fixture pins and synthetic linker/export controls."""
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

root=Path(__file__).resolve().parent
def digest(b): return hashlib.sha256(b).hexdigest()
pins={line.split()[1]:line.split()[0] for line in (root/"INPUTS.sha256").read_text().splitlines()}
with tarfile.open(root/"inputs.tar.gz") as arc:
    members=arc.getmembers()
    assert len(members)==len(pins)
    assert all(m.isfile() and m.name in pins and '..' not in Path(m.name).parts for m in members)
    contents={m.name:arc.extractfile(m).read() for m in members}
    assert pins=={name:digest(value) for name,value in contents.items()}
leaf=json.loads((root/"leaf-artifact.json").read_bytes())
assert leaf["artifact_id"]==16602725559
for module in leaf["provider_modules"]:
    assert pins["scan-leaf/build/"+module["name"]]==module["sha256"]
assert pins["front-door/src/synthetic-hosted.js"]==leaf["front_door_sha256"]
assert digest((root/"axon_ballista_spike.rs").read_bytes())=="b146131df701be11195c92390a895666dd4fea592618ef3049844dc292eaeb3b"
packet=json.loads(contents["candidate/one-partition/packet.json"])
for item in packet["objects"]:
    assert pins["candidate/one-partition/fixture/"+item["path"]]==item["sha256"]
hashes=("7d68e4d487da411728a765c0518c99c86628da19f6d7dda0ba2ac3019dce3a10",
        "6a7f0f83f00fb5624dc67892b8c9c8957655bf4a086bcb0e154079dea92dcb89")
for group in (0,1):
    data=json.loads(contents[f"candidate/paid-revenue-main-094ceaf/task-{group}.json"])
    assert data["files"][0]["row_groups"]==[{"index":group,"first_row_index":group*4,"num_rows":4}]
    data["table"]["root_uri"]=packet["root"]
    data["files"][0]["path"]=packet["root"]+"sales.parquet"
    data["aggregate"]=None
    assert digest(json.dumps(data,sort_keys=True,separators=(",",":")).encode())==hashes[group]
lock=json.loads(contents["tools/package-lock.json"])["packages"]
assert lock["node_modules/miniflare"]["version"]=="5.20261127.1-beta"
assert lock["node_modules/@cloudflare/workerd-linux-64"]["version"]=="1.20261127.1"
print("PASS: exact assets, canonical row-group templates, adapter and Linux runtime lock pins")
spec=importlib.util.spec_from_file_location("link",root/"link-adapter.py")
link=importlib.util.module_from_spec(spec)
spec.loader.exec_module(link)
with tempfile.TemporaryDirectory() as tmp:
    d=Path(tmp)
    def fake(name,ver,tag="a"):
        ext=".so" if name=="async_trait" else ".rlib"
        return {"reason":"compiler-artifact","target":{"name":name},"package_id":f"repo#example@{ver}",
                "profile":{"test":False},"filenames":[str(d/f"lib{name}-{tag}{ext}")]}
    records=[fake(n,v) for n,v in link.PINS.items()]
    assert set(link.resolve(records+[fake("base64","0.23.1")],d))==set(link.PINS)
    for invalid in (records[:-1],records+[fake("base64",link.PINS["base64"],"b")]):
        try:
            link.resolve(invalid,d)
        except ValueError:
            pass
        else:
            raise AssertionError("missing or ambiguous dependency accepted")
    report=d/"report"
    report.mkdir()
    (report/"candidate-exit.txt").write_text("42\n")
    (report/"phase.txt").write_text("loopback-only\n")
    run=d/"work/run"
    run.mkdir(parents=True)
    (run/"joined-receipt.json").write_text('{"status":"incomplete"}\n')
    (run/"worker-gate.jsonl").write_text("x"*(600*1024))
    (run/"not-uploaded.arrow").write_text("scratch")
    subprocess.run([sys.executable,str(root/"collect-joined.py"),str(d)],check=True)
    summary=json.loads((report/"collection.json").read_text())
    assert summary["candidate_exit"]=="42" and summary["joined_receipts"]["worker-gate.jsonl"]["truncated"]
    assert (report/"joined/joined-receipt.json").is_file()
    assert "not-uploaded.arrow" not in summary["joined_receipts"]
print("PASS: unique/exact linker artifact selection and failed candidate bounded retention")
