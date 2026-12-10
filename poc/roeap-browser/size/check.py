"""Compare fresh or archived registered-facade receipts with the pinned parent oracles."""

import argparse
import hashlib
import json
import tarfile
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
BROTLI_BUDGET_BYTES = 6_291_456
WORKERS = {
    "e27767fa": (
        "receipts.tar.gz",
        "candidate-final.jsonl",
        57,
        "8a402f0edb38c30435b27b63eaa5040b0b76641592e9db48988189b9eb82551d",
    ),
    "f3c45829": (
        "lifecycle-receipts.tar.gz",
        "candidate.jsonl",
        69,
        "5431fb6343c623921aa06d503d5ff5c81705f43d269cb13e82eb293b505322bd",
    ),
}


def require(condition, context):
    if not condition:
        raise ValueError(context)


def indexed(lines):
    records = {}
    for row in map(json.loads, lines):
        key = row["browser"], row["case"]
        require(key not in records, ("duplicate case", key))
        records[key] = row
    return records


def reference(path, member):
    with tarfile.open(HERE.parent / path) as archive:
        return indexed(archive.extractfile(member))


def data_ranges(requests, path_field):
    return Counter(
        tuple(sorted(request.items()))
        for request in requests
        if request["method"] == "GET" and "/_delta_log/" not in request[path_field]
    )


def check_corpus(directory, pin, revision):
    original = reference(
        "evidence/kernel-semantic-browser.tar.gz", "registered-semantic/cases.jsonl"
    )
    with (directory / "cases.jsonl").open() as src:
        actual = indexed(src)
    require(
        actual.keys() == original.keys() and len(actual) == 162, "registered case set"
    )
    streams = ranges = 0
    for key, row in actual.items():
        old = original[key]
        # The 57-observation campaign predates worker identity on the corpus rows.
        if revision == "f3c45829" or "worker_sha256" in row:
            require(
                row.get("worker_sha256") == WORKERS[revision][3], (key, "corpus worker")
            )
        require(
            row["wasm_sha256"] == pin["sha256"] and row["mode"] == "registered",
            (key, "module"),
        )
        require(
            row["wasm_body_bytes"]
            == {"encoded": pin["br_bytes"], "decoded": pin["raw_bytes"]},
            (key, "HTTP body sizes"),
        )
        require(row["status"] == old["status"] == "pass", (key, "oracle"))
        require(row["oracle_sha256"] == old["oracle_sha256"], (key, "fixture"))
        result, expected = row["result"], old["result"]
        seen = data_ranges(row["network"], "path")
        require(seen == data_ranges(old["network"], "path"), (key, "data GETs"))
        if "ipc_sha256" in expected:
            ipc = directory / f"{key[0]}-{key[1]}.arrow"
            require(
                hashlib.sha256(ipc.read_bytes()).hexdigest() == expected["ipc_sha256"],
                key,
            )
            for field in ("ipc_sha256", "rows", "provider", "schema", "version"):
                require(result[field] == expected[field], (key, field))
            streams += 1
            ranges += seen.total()
        else:
            require(
                "error" in result and "ipc_sha256" not in result, (key, "rejection")
            )
    require((streams, ranges) == (93, 1596), "positive corpus coverage")
    print(
        f"{directory.name}: 162 passed, {streams} byte-identical IPC streams, {ranges} matching data GETs"
    )


def check_worker(path, wasm, glue, revision):
    archive, member, count, worker_sha = WORKERS[revision]
    original = reference(Path("qualification") / archive, member)
    with path.open() as src:
        actual = indexed(src)
    require(
        actual.keys() == original.keys() and len(actual) == count, "worker case set"
    )
    for key, row in actual.items():
        old = original[key]
        require(row["wasm"] == wasm and row["glue"] == glue, (key, "package"))
        require(
            row["worker"] == old["worker"] == worker_sha
            and row["fixture_rev"] == old["fixture_rev"],
            key,
        )
        if row["case"] == "s3-discovery":
            for field in ("listed", "list_url", "fixture_manifest_sha256"):
                require(row[field] == old[field], (key, field))
            continue
        result, expected = row["result"], old["result"]
        for field in (
            "ipc_sha256",
            "ipc_bytes",
            "rows",
            "provider",
            "batches",
            "transferred_bytes",
            "sender_bytes_after_post",
            "boxed_elements",
            "worker_generation",
            "id",
            "cancelled",
            "unusable",
            "version",
        ):
            require(result.get(field) == expected.get(field), (key, field))
        require(("error" in result) == ("error" in expected), (key, "terminal"))
        if expected.get("unusable"):
            require(result["error"] == expected["error"], (key, "fatal signal"))
        if revision == "f3c45829" and row["case"] in (
            "cancel-data",
            "cancel-sidecar",
            "error",
            "unhandledrejection",
        ):
            events = row["fault_events"]
            held = [e["connection"] for e in events if "held" in e]
            closed = [
                e["connection"] for e in events if e.get("closure") in ("eof", "reset")
            ]
            require(
                len(held)
                == len(set(held))
                == (2 if row["case"] == "cancel-sidecar" else 1)
                and Counter(held) == Counter(closed)
                and result["fetch_restored"]
                and result["fetch_aborted"],
                (key, "parked read cleanup"),
            )
        if row["case"] == "anonymous-s3-lookup":
            actual_logs, expected_logs = (
                {r["url"]: r["sha256"] for r in reply["remote"] if "sha256" in r}
                for reply in (result, expected)
            )
            require(actual_logs == expected_logs, (key, "S3 log bodies"))
            require(
                data_ranges(result["remote"], "url")
                == data_ranges(expected["remote"], "url"),
                (key, "S3 ranges"),
            )
    print(f"{path.name}: {count} worker and S3 observations matched {revision}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "variant", choices=("baseline", "stripped", "postlink", "z", "z-oz")
    )
    parser.add_argument("corpus", type=Path)
    parser.add_argument("--worker", type=Path)
    parser.add_argument(
        "--worker-reference",
        choices=WORKERS,
        default="e27767fa",
        help="pinned worker revision (default: historical size receipts)",
    )
    parser.add_argument(
        "--pkg", type=Path, help="also verify the raw module, Brotli stream and glue"
    )
    args = parser.parse_args()
    pin = json.loads((HERE / "sizes.json").read_text())[args.variant]
    if args.variant == "z":
        require(
            pin["br_bytes"] <= BROTLI_BUDGET_BYTES,
            f"selected z Brotli body is {pin['br_bytes']} bytes, budget {BROTLI_BUDGET_BYTES}",
        )
    if args.pkg:
        for filename, digest in (
            ("proof_bg.wasm", "sha256"),
            ("proof_bg.wasm.br", "br_sha256"),
            ("proof.js", "glue_sha256"),
        ):
            with (args.pkg / filename).open("rb") as src:
                require(
                    hashlib.file_digest(src, "sha256").hexdigest() == pin[digest],
                    filename,
                )
        require(
            (args.pkg / "proof_bg.wasm").stat().st_size == pin["raw_bytes"], "raw size"
        )
        require(
            (args.pkg / "proof_bg.wasm.br").stat().st_size == pin["br_bytes"],
            "Brotli size",
        )
    check_corpus(args.corpus, pin, args.worker_reference)
    if args.worker:
        check_worker(
            args.worker, pin["sha256"], pin["glue_sha256"], args.worker_reference
        )
