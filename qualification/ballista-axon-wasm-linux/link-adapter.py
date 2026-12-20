"""Link the unchanged adapter to compiler-artifact outputs from this locked build."""
import hashlib
import json
from pathlib import Path
import subprocess
import sys

PINS = {
    "arrow":"60.2.0","async_trait":"0.1.92","ballista":"56.0.0",
    "ballista_core":"56.0.0","ballista_executor":"56.0.0","ballista_scheduler":"56.0.0",
    "base64":"0.22.1","datafusion":"56.0.0","datafusion_proto":"56.0.0",
    "env_logger":"0.11.12","futures":"0.3.34","reqwest":"0.13.5","serde_json":"1.0.154",
    "sha2":"0.11.1","tokio":"1.54.1",
}

def resolve(records, deps):
    candidates = {name:set() for name in PINS}
    for rec in records:
        if rec.get("reason") != "compiler-artifact":
            continue
        name = rec["target"]["name"]
        version = rec["package_id"].rsplit("#",1)[-1].rsplit("@",1)[-1]
        if name not in PINS or version != PINS[name] or rec["profile"]["test"]:
            continue
        ext = ".so" if name == "async_trait" else ".rlib"
        for file in map(Path,rec["filenames"]):
            if file.suffix==ext and file.parent==deps and file.name.startswith("lib"+name+"-"):
                candidates[name].add((file,rec["package_id"]))
    if not all(len(x)==1 for x in candidates.values()):
        raise ValueError({n:len(items) for n,items in candidates.items()})
    return {name:items.pop() for name,items in candidates.items()}

def main():
    work, source, report = map(Path, sys.argv[1:])
    target=work/"target-linux/debug"
    deps=target/"deps"
    with (work/"cargo-artifacts.jsonl").open() as file:
        chosen=resolve(map(json.loads,file),deps)
    exe=work/"axon-ballista-spike"
    args=["rustc","--edition=2024","-C","debuginfo=0","-L",f"dependency={deps}","-o",str(exe)]
    entries={}
    for name,(file,pkg) in chosen.items():
        with file.open("rb") as stream:
            entries[name]={"file":file.name,"package_id":pkg,"sha256":hashlib.file_digest(stream,"sha256").hexdigest()}
        args.extend(("--extern",f"{name}={file}"))
    for native in sorted((target/"build").glob("*/out")):
        if native.is_dir():
            args.extend(("-L",f"native={native}"))
    args.append(str(source))
    (report/"link-inputs.json").write_text(json.dumps(entries,indent=2)+"\n")
    (report/"link-argv.json").write_text(json.dumps(args,indent=2)+"\n")
    subprocess.run(args,check=True)

if __name__=="__main__":
    main()
