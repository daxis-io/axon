"""Compare browser receipts against #170 and #165. DAT exit codes still report parity."""

import hashlib
import json
import sys
import tarfile
from pathlib import Path

POC = Path(__file__).resolve().parents[1]
BROWSERS = {"chromium", "firefox", "webkit"}
GENESIS = "corruption_err_missing_version_0-read_all-"
REDUCED = GENESIS + "reduced-genesis"
OPEN = {
    "log_replay_log_err_missing_protocol-read_all-listed",
    "log_replay_log_err_missing_metadata-read_all-listed",
    "checkpoints_checkpoint_only_table-read_all-original",
}


def index(lines):
    records = [json.loads(line) for line in lines]
    result = {(r["browser"], r["case"]): r for r in records}
    assert len(result) == len(records), "duplicate case"
    return result


def archives(path, member):
    with tarfile.open(path) as archive:
        return index(archive.extractfile(member))


def read(root, file):
    return index((root / file).read_text().splitlines())


def main(root, wasm, glue):
    old = read(root, "old-dat/cases.jsonl")
    new = read(root, "new-dat/cases.jsonl")
    prior = archives(POC / "conformance/receipts.tar.gz", "cases.jsonl")
    assert len(prior) == 114 and old.keys() == new.keys() == prior.keys() | {(b, REDUCED) for b in BROWSERS}
    old_inputs, new_inputs = [
        (root / directory / "inputs.json").read_bytes() for directory in ("old-dat", "new-dat")
    ]
    assert old_inputs == new_inputs
    inputs = json.loads(new_inputs)
    with tarfile.open(POC / "conformance/receipts.tar.gz") as archive:
        original = json.load(archive.extractfile("inputs.json"))
    assert {k: v for k, v in inputs.items() if k != REDUCED} == original
    reduced = inputs[REDUCED]
    assert {e["path"] for e in reduced["manifest"]} == {
        f"_delta_log/{1:020d}.crc",
        f"_delta_log/{2:020d}.json",
    }
    assert len(reduced["store"]) == 22
    assert all(r["wasm_sha256"] == wasm for r in new.values())
    assert all(
        r["wasm_sha256"] == "3999516180e56df7266ab00bf5664bf6d302357da923e229d63718ccd61141b3"
        for r in old.values()
    )
    for k, r in prior.items():
        assert (old[k]["verdict"], old[k]["result"].get("ipc_sha256")) == (
            r["verdict"],
            r["result"].get("ipc_sha256"),
        ), k
    for browser in BROWSERS:
        assert {k for (b, k), r in new.items() if b == browser and r["verdict"] != "pass"} == OPEN
        assert sorted(old[browser, REDUCED]["result"]["rows"]) == [[i] for i in range(10, 20)]
        assert old[browser, REDUCED]["verdict"] == "fail"
        for name in (
            "corruption_wrong_last_checkpoint",
            "checkpoints_missing_checkpoint_file",
            "checkpoints_incomplete_multipart",
        ):
            original = new[browser, name + "-read_all-original"]["result"]
            control = new[browser, name + "-read_all-no-hint"]["result"]
            assert original["ipc_sha256"] == control["ipc_sha256"], (browser, name)

        for receipts in old, new:
            assert sorted(receipts[browser, GENESIS + "restored-genesis"]["result"]["rows"]) == [
                [i] for i in range(20)
            ]
    for k in prior:
        if old[k]["verdict"] == "pass":
            assert old[k]["result"].get("ipc_sha256") == new[k]["result"].get("ipc_sha256"), k
    print(
        "DAT: 114 old verdicts and IPC hashes reproduce #170. Candidate has 3 Spark differences per browser."
    )
    print("Reduction: old IDs 10-19; candidate rejected. Full history: IDs 0-19 in both.")
    worker_src = root / "worker/poc/roeap-browser"
    sys.path.insert(0, str(worker_src / "size"))
    import check  # #172's corpus, transfer-size, IPC and data range comparisons.

    br_size = (root / "pkg/proof_bg.wasm.br").stat().st_size
    assert br_size <= 6 * 1024**2, "registered module exceeds the 6 MiB Brotli budget"
    check.check_corpus(
        root / "corpus",
        dict(sha256=wasm, br_bytes=br_size, raw_bytes=(root / "pkg/proof_bg.wasm").stat().st_size),
    )
    life = read(root, "recovery.jsonl")
    baseline = archives(worker_src / "qualification/lifecycle-receipts.tar.gz", "candidate.jsonl")
    assert len(life) == 69 and life.keys() == baseline.keys()
    for k, r in life.items():
        old_record = baseline[k]
        assert (
            r["worker"]
            == old_record["worker"]
            == "5431fb6343c623921aa06d503d5ff5c81705f43d269cb13e82eb293b505322bd"
        )
        assert r["wasm"] == wasm and r["glue"] == glue
        if r["case"] == "s3-discovery":
            assert r["listed"] == old_record["listed"]
            continue
        for field in (
            "ipc_sha256",
            "ipc_bytes",
            "rows",
            "transferred_bytes",
            "cancelled",
            "unusable",
            "worker_generation",
        ):
            assert r["result"].get(field) == old_record["result"].get(field), (k, field)
        if r["case"] == "anonymous-s3-lookup":
            assert check.data_ranges(r["result"]["remote"], "url") == check.data_ranges(
                old_record["result"]["remote"], "url"
            ), k
    print("Recovery: 69 #171 observations, including three remote S3 reads with reference IPC.")
    for directory, receipts in [("old-dat", old), ("new-dat", new)]:
        for h in {r["result"]["ipc_sha256"] for r in receipts.values() if "ipc_sha256" in r["result"]}:
            assert hashlib.sha256((root / directory / f"{h}.arrow").read_bytes()).hexdigest() == h
    print("Archived DAT IPC file hashes verified.")


if __name__ == "__main__":
    if not __debug__:
        sys.exit("comparison requires Python assertions")
    main(Path(sys.argv[1]).resolve(), *sys.argv[2:])
