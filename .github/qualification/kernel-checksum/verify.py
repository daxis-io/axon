"""Compare an exact browser package with the archived pre-#13 qualification."""
import argparse
import hashlib
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

BROWSERS = {"chromium", "firefox", "webkit"}
CHECKPOINT = "checkpoints_checkpoint_only_table-read_all-original"
CHANGES = {
    "log_replay_log_err_missing_protocol-read_all-listed": r"No protocol found",
    "log_replay_log_err_missing_metadata-read_all-listed": r"No (?:table )?metadata (?:found|in)",
}
REFERENCE = {
    "proof.js": "5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651",
    "proof_bg.wasm": "26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a",
    "proof_bg.wasm.br": "28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1",
}
BUDGET = 6291456


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def package(root, reference):
    pkg = root / "pkg"
    pins = {name: digest for digest, name in
            (line.split() for line in (root / "build-package.sha256").read_text().splitlines())}
    require(pins.keys() == REFERENCE.keys(), "package checksum inventory")
    if reference:
        require(pins == REFERENCE, "not the pinned pre-#13 package")
    for name, digest in pins.items():
        require(sha(pkg / name) == digest, f"artifact hash mismatch: {name}")
    encoded = (pkg / "proof_bg.wasm.br").stat().st_size
    decoded = (pkg / "proof_bg.wasm").stat().st_size
    require(0 < encoded <= BUDGET, f"Brotli WASM body {encoded} exceeds budget {BUDGET}")
    require(not reference or encoded == 5198389, "not the exact reference Brotli body size")
    body = subprocess.check_output(["brotli", "-dc", str(pkg / "proof_bg.wasm.br")])
    require(hashlib.sha256(body).hexdigest() == pins["proof_bg.wasm"], "Brotli decoded hash mismatch")
    return dict(sha256=pins["proof_bg.wasm"], glue=pins["proof.js"],
                br_sha256=pins["proof_bg.wasm.br"], br_bytes=encoded, raw_bytes=decoded,
                budget_bytes=BUDGET)


def recorded_package(root):
    receipt = json.loads((root / "qualification.json").read_text())
    result = receipt["gates"]["package"]
    require(receipt["reference_only"] is False and result["status"] == "passed",
            "expected hosted candidate package receipt")
    pin = result["result"]
    require(all(re.fullmatch(r"[a-f0-9]{64}", pin[key]) for key in ("sha256", "glue", "br_sha256")),
            "invalid recorded package digest")
    require(0 < pin["br_bytes"] <= BUDGET and pin["budget_bytes"] == BUDGET and pin["raw_bytes"] > 0,
            "invalid recorded package size")
    return pin


def index(file):
    rows = {}
    for r in map(json.loads, file.read_text().splitlines()):
        key = r["browser"], r["case"]
        require(key not in rows and r["browser_version"], f"duplicate case or missing browser version: {key}")
        rows[key] = r
    return rows


def same_coverage(actual, old, count, suite):
    require({b for b, _ in actual} == BROWSERS, f"{suite}: missing browser")
    require(len(actual) == count and actual.keys() == old.keys(), f"{suite}: case inventory changed")


def log_delta(before, after, field="path"):
    def logs(rows):
        return Counter(
            (r[field], r["status"], r.get("range"), int(r.get("sent", r.get("length")) or 0))
            for r in rows if r["method"] == "GET" and "/_delta_log/" in r[field]
        )

    old, new = logs(before), logs(after)
    return {
        "baseline_gets": old.total(), "actual_gets": new.total(),
        "baseline_bytes": sum(key[-1] * n for key, n in old.items()),
        "actual_bytes": sum(key[-1] * n for key, n in new.items()),
        "removed": [[*key, n] for key, n in (old - new).items()],
        "added": [[*key, n] for key, n in (new - old).items()],
    }


def dat(directory, baseline, pin, reference, check, deltas):
    old, actual = (index(d / "cases.jsonl") for d in (baseline, directory))
    same_coverage(actual, old, 117, "DAT")
    require(json.loads((directory / "inputs.json").read_text()) ==
            json.loads((baseline / "inputs.json").read_text()), "DAT: fixture inventory changed")
    require(sha(directory / "control-v0.json") == sha(baseline / "control-v0.json"),
            "DAT: repaired genesis control changed")
    allowed = {CHECKPOINT, *CHANGES} if reference else {CHECKPOINT}
    scores = {}
    for browser in sorted(BROWSERS):
        names = {case for b, case in actual if browser == b}
        failed = {case for case in names if actual[browser, case]["verdict"] != "pass"}
        require(failed == allowed and all(actual[browser, case]["verdict"] == "fail" for case in failed),
                f"DAT: unexpected verdicts in {browser}: {sorted(failed)}; expected {sorted(allowed)}")
        spark = {case for case in names if old[browser, case]["gate"] == "spark-parity"}
        scores[browser] = [len(spark - failed), len(spark)]
        require(scores[browser] == [22 if reference else 24, 25], f"DAT: {browser} Spark score")

    arrow = set()
    for key, row in actual.items():
        browser, case = key
        prior = old[key]
        result, before = row["result"], prior["result"]
        require(row["wasm_sha256"] == pin["sha256"] and row["gate"] == prior["gate"],
                f"DAT: loaded module or gate mismatch: {key}")
        deltas.append(dict(suite="dat", browser=browser, case=case,
                           **log_delta(prior["network"], row["network"])))
        if "ipc_sha256" in result:
            arrow.add(result["ipc_sha256"])
        if not reference and case in CHANGES:
            require(
                result.get("call") == "facade_query" and result.get("open") == "rejected"
                and result.get("scan") == "not reached" and result.get("chunks") == []
                and "ipc_sha256" not in result and not result.get("rows")
                and result.get("error", "").startswith("Error: open:")
                and re.search(CHANGES[case], result["error"], re.I)
                and all("/_delta_log/" in req["path"] for req in row["network"]),
                f"DAT: expected open refusal with zero data access or Arrow: {key}",
            )
            continue
        for field in ("open", "scan", "version", "provider", "schema", "columns", "chunks", "ipc_sha256"):
            require(result.get(field) == before.get(field), f"DAT: changed {field}: {key}")
        require(Counter(map(tuple, result.get("rows") or [])) == Counter(map(tuple, before.get("rows") or [])),
                f"DAT: changed rows: {key}")
        require(check.data_ranges(row["network"], "path") == check.data_ranges(prior["network"], "path"),
                f"DAT: changed data ranges: {key}")
        if case in allowed:
            require(result.get("open") == "succeeded" and result.get("ipc_sha256"),
                    f"DAT: expected known Spark discrepancy to remain a successful read: {key}")
    require({p.stem for p in directory.glob("*.arrow")} == arrow, "DAT: Arrow artifact inventory")
    for digest in arrow:
        require(re.fullmatch(r"[a-f0-9]{64}", digest) and sha(directory / f"{digest}.arrow") == digest,
                f"DAT: Arrow artifact hash: {digest}")
    return scores


def corpus(root, baseline, pin, check, deltas, archived=False):
    # Only the old wire receipts lack the digest. Live runs always use the #171 final worker.
    check.check_corpus(root, pin, "e27767fa" if archived else "f3c45829")
    old, actual = (index(d / "cases.jsonl") for d in (baseline, root))
    same_coverage(actual, old, 162, "Corpus")
    for (browser, case), row in actual.items():
        deltas.append(dict(suite="corpus", browser=browser, case=case,
                           **log_delta(old[browser, case]["network"], row["network"])))
    return len(actual)


def recovery(file, baseline, pin, check, deltas):
    old, actual = index(baseline), index(file)
    same_coverage(actual, old, 69, "Lifecycle/storage")
    for key, row in actual.items():
        prior = old[key]
        require(row["wasm"] == pin["sha256"] and row["glue"] == pin["glue"]
                and all(row[field] == prior[field] for field in ("fixture_rev", "worker")),
                f"Lifecycle/storage: package, worker or fixture mismatch: {key}")
        if row["case"] == "s3-discovery":
            require(row["listed"] == prior["listed"] and
                    row["fixture_manifest_sha256"] == prior["fixture_manifest_sha256"], key)
            continue
        result, before = row["result"], prior["result"]
        for field in ("ipc_sha256", "ipc_bytes", "rows", "provider", "version", "schema",
                      "batches", "transferred_bytes", "sender_bytes_after_post", "cancelled",
                      "unusable", "worker_generation"):
            require(result.get(field) == before.get(field), f"Lifecycle/storage: changed {field}: {key}")
        if row["case"] == "anonymous-s3-lookup":
            require(check.data_ranges(result["remote"], "url") == check.data_ranges(before["remote"], "url"),
                    f"Lifecycle/storage: changed S3 data ranges: {key}")
            deltas.append(dict(suite="anonymous-s3", browser=key[0], case=key[1],
                               **log_delta(before["remote"], result["remote"], "url")))
    return len(actual)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--reference", action="store_true")
    parser.add_argument("--archived-corpus", action="store_true")
    parser.add_argument("--receipts-only", action="store_true", help="recheck retained candidate receipts and Arrow files")
    args = parser.parse_args()
    if args.archived_corpus and not args.reference:
        parser.error("archived corpus is reference-only")
    if args.receipts_only and args.reference:
        parser.error("receipt replay is candidate-only")
    root, evidence = args.work.resolve(), args.evidence.resolve()
    sys.path.insert(0, str(root / "worker/poc/roeap-browser/size"))
    import check

    baseline = root / "baseline"
    report, deltas = {"reference_only": args.reference, "gates": {}}, []

    def gate(name, verify, status="passed"):
        try:
            result = verify()
        except (ValueError, KeyError, TypeError, OSError, subprocess.CalledProcessError) as exc:
            report["gates"][name] = {"status": "failed", "detail": str(exc)}
            print(f"{name}: FAILED: {exc}", file=sys.stderr)
            return None
        report["gates"][name] = {"status": status, "result": result}
        print(f"{name}: {status}")
        return result

    if args.receipts_only:
        pin = gate("package", lambda: recorded_package(evidence), status="recorded; package bytes unavailable")
    else:
        pin = gate("package", lambda: package(evidence, args.reference))
    if pin:
        gate("DAT", lambda: dat(evidence / "dat", baseline / "new-dat", pin, args.reference, check, deltas))
        gate("corpus", lambda: corpus(evidence / "corpus", baseline / "corpus", pin, check, deltas, args.archived_corpus))
        gate("lifecycle-storage", lambda: recovery(evidence / "recovery.jsonl", baseline / "recovery.jsonl",
                                                 pin, check, deltas))
    else:
        report["gates"].update({name: {"status": "blocked by package"} for name in
                                ("DAT", "corpus", "lifecycle-storage")})
    if args.receipts_only:
        (evidence / "replay-qualification.json").write_text(json.dumps(report, indent=2) + "\n")
        (evidence / "replay-log-read-delta.json").write_text(json.dumps(deltas, indent=2) + "\n")
    else:
        (evidence / "qualification.json").write_text(json.dumps(report, indent=2) + "\n")
        (evidence / "log-read-delta.json").write_text(json.dumps(deltas, indent=2) + "\n")
    return not pin or any(result["status"] != "passed" for name, result in report["gates"].items()
                          if name != "package")


if __name__ == "__main__":
    sys.exit(main())
