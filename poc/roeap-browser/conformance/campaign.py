# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.57.0", "pyarrow==22.0.0"]
# ///
"""Check the #165 registered facade against pinned DAT and Trino read oracles."""

import argparse
import ast
import hashlib
import json
import re
import sys
import tarfile
import threading
from collections import Counter
from pathlib import Path
from urllib.request import urlopen

import pyarrow as pa
import pyarrow.parquet as pq
from playwright.sync_api import sync_playwright

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE.parent))
import qualify  # noqa: E402

DAT = "f063b2c9e30209d60cd406ae720017c62046f87b1edee34cf31b27278391b418"
WASM = "a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf"
GLUE = "84a86d07f5f749153a19cddf5311508c6128b89267891c99611e2177afd783c0"
TRINO = "2cdf8023efb31ad264af6b8ae4dd64928e54da03"
TRINO_BASE = f"https://raw.githubusercontent.com/trinodb/trino/{TRINO}/plugin/trino-delta-lake/src/test/"
JAVA = "java/io/trino/plugin/deltalake/TestDeltaLakeBasic.java"
JAVA_SHA = "d3f8e5c3060edcca9f02c5f4cd6e04cc8586becc9a2ab40f8cc47c37c9f95a68"
MISSING = "log_replay_log_err_missing_protocol"
TRINO_TABLE = "multipart_v2_checkpoint"
SELECTIONS = {
    MISSING: ["read_all"],
    "checkpoints_checkpoint_only_table": ["read_all"],
    "checkpoints_prior_commits_removed": ["read_all"],
    "checkpoints_v2_basic": ["read_all"],
    "checkpoints_v2_multipart_sidecar_json": ["read_v2_two_sidecars"],
    "checkpoints_wrong_version_hint": ["read_all"],
    "corruption_wrong_last_checkpoint": ["read_all"],
    "time_travel_versions": ["read_v0", "read_v2", "read_v4"],
    "reads_partition_null": ["read_all", "read_part_is_null"],
    "corruption_gap_in_versions": ["read_all"],
    "log_replay_non_contiguous_versions": ["read_all"],
    "deletion_vectors_basic_delete": ["read_v1", "read_all"],
    "identity_columns_ic_003_multiple_identity_cols": ["read_cols_id1_id2"],
}
require = qualify.require
sha = qualify.sha256


def fetch(root, path):
    target = root / path
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(urlopen(TRINO_BASE + path, timeout=60).read())
    return target.read_bytes()


def inputs(archive, cache):
    require(sha(archive.read_bytes()) == DAT, "DAT release checksum")
    files = {table: {} for table in SELECTIONS}
    with tarfile.open(archive) as tar:
        for obj in tar:
            name = Path(obj.name)
            if obj.isfile() and name.parts[0] in files:
                files[name.parts[0]][name.relative_to(name.parts[0]).as_posix()] = tar.extractfile(
                    obj
                ).read()
    java = fetch(cache, JAVA)
    require(sha(java) == JAVA_SHA, "Trino Java assertion source")
    method = java.decode().split("void testReadMultipartV2Checkpoint()", 1)[1].split("\n    }", 1)[0]
    require(f'deltalake/{TRINO_TABLE}"' in method, "Trino fixture binding")
    schema_sql, rows_sql = re.findall(r'\.matches\("VALUES (.*?)"\)', method)
    logical = [[n, t] for n, t in ast.literal_eval(schema_sql)]
    trino_rows = [list(row) for row in ast.literal_eval(rows_sql)]
    trino = {}
    for line in (HERE / "trino-blobs.tsv").read_text().splitlines():
        blob, path = line.split("\t")
        data = fetch(cache, f"resources/deltalake/{TRINO_TABLE}/{path}")
        require(
            hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest() == blob,
            path,
        )
        trino["delta/" + path] = data
    files[TRINO_TABLE] = trino
    return files, dict(
        version=4,
        logical=logical,
        rows=trino_rows,
        columns=logical,
        java_method="testReadMultipartV2Checkpoint",
        java_sha256=JAVA_SHA,
        sql="SELECT * FROM fixture",
    )


def dat_oracle(files, table, read):
    key = f"{table}_{read}"
    spec_path = f"specs/{key}.json"
    snap_path = f"specs/{table}_snapshot.json"
    spec = json.loads(files[spec_path])
    if "version" in spec:
        exact = f"specs/{table}_snapshot_v{spec['version']}.json"
        if exact in files:
            snap_path = exact
    snap = json.loads(files[snap_path])
    expected = dict(
        sources={path: sha(files[path]) for path in (spec_path, snap_path)},
        sql="SELECT * FROM fixture",
        selection=spec.get("version"),
    )
    if "error" in spec:
        require(snap["error"] == spec["error"], key)
        reason = {
            "DELTA_STATE_RECOVER_ERROR": "protocol",
            "DELTA_VERSIONS_NOT_CONTIGUOUS.GENERIC": "gap",
            "IllegalStateException": "missing_commits",
        }[spec["error"]["errorCode"]]
        expected.update(spark_error=spec["error"], reject=reason)
        return expected
    expected["version"] = spec.get("version", snap["version"])
    expected["logical"] = [
        [f["name"], f["type"], f["nullable"]]
        for f in json.loads(snap["expected"]["metadata"]["schemaString"])["fields"]
    ]
    if "columns" in spec:
        expected["sql"] = "SELECT " + ", ".join(spec["columns"]) + " FROM fixture"
    if "predicate" in spec:
        expected["sql"] += " WHERE " + spec["predicate"]
    batches = []
    for path in sorted(files):
        if path.startswith(f"expected/{key}/expected_data/") and path.endswith(".parquet"):
            expected["sources"][path] = sha(files[path])
            batches.append(pq.ParquetFile(pa.BufferReader(files[path])).read())
    data = pa.concat_tables(batches)
    expected["rows"] = [list(row.values()) for row in data.to_pylist()]
    require(len(expected["rows"]) == spec["expected"]["rowCount"], key)
    expected["columns"] = [[f.name, str(f.type), f.nullable] for f in data.schema]
    if table == "deletion_vectors_basic_delete" and read == "read_all":
        expected["reject"] = "dv"
    return expected


def cases(files, trino):
    for table, reads in SELECTIONS.items():
        for read in reads:
            oracle = dat_oracle(files[table], table, read)
            variants = {
                MISSING: ["listed", "store-only", "absent"],
                "corruption_wrong_last_checkpoint": ["original", "no-hint"],
                "checkpoints_v2_basic": [
                    "original",
                    "checkpoint-and-sidecar",
                    "missing-sidecar",
                ],
            }
            for variant in variants.get(table, ["original"]):
                if variant == "missing-sidecar":
                    oracle = dict(oracle, reject="missing_sidecar")
                yield f"{table}-{read}-{variant}", table, variant, oracle
    yield TRINO_TABLE, TRINO_TABLE, "original", trino


def check_schema(actual, expected):
    types = {"integer": "int32", "long": "int64", "string_view": "string"}

    def normalize(fields):
        return [[n, types.get(t, t), *nullable] for n, t, *nullable in fields]

    # Trino DESCRIBE asserts name/type only. DAT also supplies nullability.
    require(
        [f[: len(e)] for f, e in zip(normalize(actual), expected, strict=True)] == normalize(expected),
        f"schema {actual}, expected {expected}",
    )


def visible(path, variant):
    if variant == "absent":
        return not path.endswith(".crc")
    if variant == "no-hint":
        return path != "_delta_log/_last_checkpoint"
    if variant in ("checkpoint-and-sidecar", "missing-sidecar") and path.startswith("_delta_log/"):
        return ".checkpoint." in path and (variant != "missing-sidecar" or "/_sidecars/" not in path)
    return True


def check(result, expected, traffic, manifest, prefix):
    error = result.get("error", "")
    fetched = {
        r["path"].removeprefix(prefix) for r in traffic if r["method"] == "GET" and r["status"] == 200
    }
    require(all(m["path"] in fetched for m in manifest), "manifest priming incomplete")
    data = [r for r in traffic if "/_delta_log/" not in r["path"] and r["method"] == "GET"]
    reject = expected.get("reject")
    if reject:
        if reject == "dv":
            require(
                "deletion vectors are not supported on wasm (v1)" in error
                and not error.startswith(("Error: open:", "Error: prime:")),
                f"expected scan DV decline, got {error}",
            )
        else:
            require(
                error.startswith("Error: open:"),
                f"expected {reject} rejection at open, got {error or 'IPC success'}",
            )
            pattern = {
                "protocol": r"No protocol found",
                "gap": r"expected contiguous commit files",
                "missing_commits": r"no (delta|commit) files|missing.*commit",
                "missing_sidecar": r"sidecar|not primed",
            }[reject]
            require(re.search(pattern, error, re.I), error)
        require(not result["chunks"] and not data, "rejection transferred data or IPC")
        return
    require(not error, error)
    require(
        result["provider"].endswith("::next::DeltaScan") and result["version"] == expected["version"],
        "provider/version mismatch",
    )
    logical = [[f["name"], f["type"], f["nullable"]] for f in result["schema"]["fields"]]
    check_schema(logical, expected["logical"])
    check_schema(result["columns"], expected["columns"])
    require(
        Counter(map(tuple, result["rows"])) == Counter(map(tuple, expected["rows"])),
        "row multiset mismatch",
    )
    if expected["rows"]:
        require(
            data and all(r["status"] == 206 and r["range"] and r["sent"] > 0 for r in data),
            "missing data ranges",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dat", type=Path, required=True)
    parser.add_argument("--pkg", type=Path, required=True)
    parser.add_argument("--cache", type=Path, default=HERE / ".run/trino")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--browser",
        choices=["chromium", "firefox", "webkit"],
        nargs="+",
        default=["chromium", "firefox", "webkit"],
    )
    args = parser.parse_args()
    pkg = args.pkg
    require(
        sha((pkg / "proof.js").read_bytes()) == GLUE and sha((pkg / "proof_bg.wasm").read_bytes()) == WASM,
        "release package checksum",
    )
    files, trino = inputs(args.dat, args.cache)
    args.out.mkdir(parents=True, exist_ok=False)
    routes, inventory = {}, {}
    for key, table, variant, oracle in cases(files, trino):
        objects = {p.removeprefix("delta/"): b for p, b in files[table].items() if p.startswith("delta/")}
        store = {p: b for p, b in objects.items() if visible(p, variant)}
        for name in args.browser:
            routes.update({f"/tables/{name}/{key}/{p}": b for p, b in store.items()})
        manifest = [
            {"path": p, "size": len(b)}
            for p, b in sorted(store.items())
            if p.startswith("_delta_log/") and not (variant == "store-only" and p.endswith(".crc"))
        ]
        inventory[key] = dict(
            table=table,
            variant=variant,
            store={p: sha(b) for p, b in sorted(store.items())},
            manifest=manifest,
            oracle=oracle,
        )
    (args.out / "inputs.json").write_text(json.dumps(inventory, indent=2) + "\n")
    traffic = []
    qualify.HERE = HERE  # Same HTTP/range harness, with the callback-counting worker.
    http = qualify.server(routes, traffic, pkg)
    disconnects = []

    class Handler(http.RequestHandlerClass):
        def do_GET(self):
            try:
                super().do_GET()
            except (BrokenPipeError, ConnectionResetError) as exc:
                disconnects.append(dict(path=self.path, error=str(exc)))

        do_HEAD = do_GET

    http.RequestHandlerClass = Handler
    http.daemon_threads = False
    threading.Thread(target=http.serve_forever, daemon=True).start()
    origin = f"http://127.0.0.1:{http.server_port}"
    records = []
    with sync_playwright() as pw:
        for name in args.browser:
            browser = getattr(pw, name).launch()
            page = browser.new_page()
            page.goto(origin)
            digest = page.evaluate("""async () => {
              const bytes = await (await fetch('/pkg/proof_bg.wasm')).arrayBuffer();
              window.proofModule = await WebAssembly.compile(bytes);
              return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)),
                                b => b.toString(16).padStart(2,'0')).join('');
            }""")
            require(digest == WASM, "browser WASM identity")
            for key, case in inventory.items():
                prefix = f"/tables/{name}/{key}/"
                manifest, oracle = case["manifest"], case["oracle"]
                result = page.evaluate(
                    qualify.RUN,
                    dict(
                        url=origin + prefix,
                        manifest=manifest,
                        version=oracle.get("selection"),
                        sql=oracle["sql"],
                    ),
                )
                records.append(
                    dict(
                        browser=name,
                        browser_version=browser.version,
                        case=key,
                        prefix=prefix,
                        wasm_sha256=digest,
                        result=result,
                    )
                )
            browser.close()
    http.shutdown()
    http.server_close()

    failures = 0
    with (args.out / "cases.jsonl").open("x") as out:
        for record in records:
            result, key, prefix = record["result"], record["case"], record["prefix"]
            manifest, oracle = inventory[key]["manifest"], inventory[key]["oracle"]
            record["network"] = [r for r in traffic if r["path"].startswith(prefix)]
            record["disconnects"] = [d for d in disconnects if d["path"].startswith(prefix)]
            try:
                for event in record["disconnects"]:
                    # An already-rejected worker can cancel its outstanding sidecar request.
                    require(
                        oracle.get("reject") == "missing_sidecar"
                        and "/_sidecars/" in event["path"]
                        and any(
                            r["path"] == event["path"] and r["status"] == 404 for r in record["network"]
                        ),
                        f"unexpected client disconnect: {event}",
                    )
                error = result.get("error", "")
                if error.startswith("Error: open:"):
                    result.update(open="rejected", scan="not reached")
                elif "deletion vectors are not supported on wasm (v1)" in error:
                    result.update(open="succeeded", scan="declined during replay")
                elif error:
                    result.update(open="undetermined", scan="undetermined")
                else:
                    result.update(open="succeeded", scan="succeeded")
                ipc = bytes(result.pop("ipc"))
                require(len(ipc) == sum(result["chunks"]), "IPC callback byte count")
                if ipc:
                    h = sha(ipc)
                    (args.out / f"{h}.arrow").write_bytes(ipc)
                    result["ipc_sha256"] = h
                    data = pa.ipc.open_stream(ipc).read_all()
                    result["columns"] = [
                        [
                            f.name,
                            str(f.type.value_type if pa.types.is_dictionary(f.type) else f.type),
                            f.nullable,
                        ]
                        for f in data.schema
                    ]
                    result["rows"] = [list(row.values()) for row in data.to_pylist()]
                check(result, oracle, record["network"], manifest, prefix)
                record["verdict"] = "pass"
            except (ValueError, KeyError, TypeError) as exc:
                failures += 1
                record.update(verdict="fail", reason=str(exc))
            out.write(json.dumps(record, separators=(",", ":")) + "\n")
            out.flush()
            print(
                record["browser"],
                key,
                record["verdict"],
                record.get("reason", ""),
                flush=True,
            )
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
