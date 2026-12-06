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
from playwright.sync_api import Error as PlaywrightError, sync_playwright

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
METADATA = "log_replay_log_err_missing_metadata"
GENESIS = "corruption_err_missing_version_0"
V0 = "_delta_log/00000000000000000000.json"
V2 = "_delta_log/00000000000000000002.json"
TRINO_TABLE = "multipart_v2_checkpoint"
SELECTIONS = {
    MISSING: ["read_all"],
    METADATA: ["read_all"],
    GENESIS: ["read_all"],
    "corruption_crc_no_metadata": ["read_all"],
    "corruption_stale_last_checkpoint": ["read_all"],
    "corruption_missing_last_checkpoint": ["read_all"],
    "checkpoints_missing_checkpoint_file": ["read_all"],
    "checkpoints_incomplete_multipart": ["read_all"],
    "checkpoints_corrupt_last_checkpoint": ["read_all"],
    "corruption_incomplete_multipart_checkpoint": ["read_all"],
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
            "DELTA_STATE_RECOVER_ERROR": {MISSING: "protocol", METADATA: "metadata"}.get(table),
            "DELTA_TRUNCATED_TRANSACTION_LOG": "truncated_history",
            "DELTA_VERSIONS_NOT_CONTIGUOUS.GENERIC": "gap",
            "IllegalStateException": "missing_commits",
        }[spec["error"]["errorCode"]]
        require(reason is not None, f"unmapped DAT error in {key}")
        expected.update(spark_error=spec["error"], reject=reason)
        return expected
    expected["version"] = spec.get("version", snap["version"])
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
    if snap["version"] == expected["version"]:
        expected["logical_source"] = snap_path
        expected["logical"] = [
            [f["name"], f["type"], f["nullable"]]
            for f in json.loads(snap["expected"]["metadata"]["schemaString"])["fields"]
        ]
    else:
        require("columns" not in spec, f"no exact snapshot schema for projected {key}")
        expected["logical_source"] = f"expected/{key}/expected_data (full-column read at selected version)"
        expected["logical"] = expected["columns"]
    if table == "deletion_vectors_basic_delete" and read == "read_all":
        expected["reject"] = "dv"
    return expected


def cases(files, trino, reduced_genesis=False):
    for table, reads in SELECTIONS.items():
        for read in reads:
            oracle = dat_oracle(files[table], table, read)
            variants = {
                MISSING: ["listed", "store-only", "absent"],
                METADATA: ["listed", "store-only", "absent"],
                GENESIS: ["original", "restored-genesis"],
                "corruption_wrong_last_checkpoint": ["original", "no-hint"],
                "checkpoints_missing_checkpoint_file": ["original", "no-hint"],
                "checkpoints_incomplete_multipart": ["original", "no-hint"],
                "checkpoints_v2_basic": [
                    "original",
                    "checkpoint-and-sidecar",
                    "missing-sidecar",
                    "sidecar-store-only",
                ],
            }
            if reduced_genesis and table == GENESIS:
                variants[GENESIS].append("reduced-genesis")
            for variant in variants.get(table, ["original"]):
                if variant in ("missing-sidecar", "sidecar-store-only"):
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
    if variant == "reduced-genesis" and path.startswith("_delta_log/"):
        return path in ("_delta_log/00000000000000000001.crc", V2)
    if variant == "absent":
        return not path.endswith(".crc")
    if variant == "no-hint":
        return path != "_delta_log/_last_checkpoint"
    if variant in ("checkpoint-and-sidecar", "missing-sidecar", "sidecar-store-only") and path.startswith(
        "_delta_log/"
    ):
        if "/_sidecars/" in path:
            return variant != "missing-sidecar"
        return path == V2 or ".checkpoint." in path
    return True


def restore_genesis(objects):
    # CRC 0 describes an empty table. Reconstruct just its protocol and metadata actions.
    crc = json.loads(objects[V0.replace(".json", ".crc")])
    require(V0 not in objects and crc["numFiles"] == 0 and crc["allFiles"] == [], "expected empty v0")
    v0 = b"".join(
        json.dumps({action: crc[field]}, separators=(",", ":")).encode() + b"\n"
        for action, field in [("protocol", "protocol"), ("metaData", "metadata")]
    )
    # The original read spec expects rejection and has no expected_data. Independently
    # decode the files introduced by the two remaining append-only commits for this control.
    paths = []
    for version in (1, 2):
        lines = objects[f"_delta_log/{version:020d}.json"].splitlines()
        for action in map(json.loads, lines):
            require(set(action) in ({"commitInfo"}, {"add"}), "expected append-only control")
            if "add" in action:
                paths.append(action["add"]["path"])
    require(len(paths) == len(set(paths)) == 20, "expected 20 distinct files")
    data = pa.concat_tables([pq.ParquetFile(pa.BufferReader(objects[p])).read() for p in paths])
    rows = sorted([list(row.values()) for row in data.to_pylist()])
    require(rows == [[i] for i in range(20)], "unexpected full-history control rows")
    fields = [[f.name, str(f.type), f.nullable] for f in data.schema]
    return v0, dict(
        version=2,
        sql="SELECT * FROM fixture",
        logical=fields,
        columns=fields,
        rows=rows,
        logical_source="Parquet files referenced by v1 and v2 add actions",
        sources={
            p: sha(objects[p])
            for p in [V0.replace(".json", ".crc"), "_delta_log/00000000000000000001.json", V2, *paths]
        },
    )


def check(result, expected, traffic, manifest, prefix):
    require(result.get("call") == "facade_query", f"facade was not invoked: {result.get('error', result)}")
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
                "metadata": r"No metadata found|No table metadata found|No metadata in",
                "truncated_history": (
                    r"\bDELTA_TRUNCATED_TRANSACTION_LOG\b|log appears truncated without a checkpoint"
                    r"|(?:missing|expected) (?:the )?(?:initial commit|commit (?:version )?0)\b"
                    r"|Expected snapshot history from version 0 without a checkpoint, "
                    r"found first commit at version [1-9]\d*\b"
                    r"|(?:first commit|log segment).*?version [1-9]\d*.*?expected 0"
                ),
                "gap": r"expected contiguous commit files",
                "missing_commits": r"(?:could not find any|no) (?:delta|commit) files for version",
                "missing_sidecar": r"future would block on the inline executor|sidecar (?:file )?(?:is )?(?:missing|not found)",
            }[reject]
            require(re.search(pattern, error, re.I), error)
        require(
            not result["chunks"] and all("/_delta_log/" in r["path"] for r in traffic),
            "rejection reached a data object or IPC callback",
        )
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


def main(wasm=WASM, glue=GLUE, reduced_genesis=False):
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
        sha((pkg / "proof.js").read_bytes()) == glue and sha((pkg / "proof_bg.wasm").read_bytes()) == wasm,
        "release package checksum",
    )
    files, trino = inputs(args.dat, args.cache)
    args.out.mkdir(parents=True, exist_ok=False)
    routes, inventory = {}, {}
    for key, table, variant, oracle in cases(files, trino, reduced_genesis):
        objects = {p.removeprefix("delta/"): b for p, b in files[table].items() if p.startswith("delta/")}
        store = {p: b for p, b in objects.items() if visible(p, variant)}
        if variant == "restored-genesis":
            store[V0], oracle = restore_genesis(objects)
            (args.out / "control-v0.json").write_bytes(store[V0])
        for name in args.browser:
            routes.update({f"/tables/{name}/{key}/{p}": b for p, b in store.items()})
        manifest = [
            {"path": p, "size": len(b)}
            for p, b in sorted(store.items())
            if p.startswith("_delta_log/")
            and not (variant == "store-only" and p.endswith(".crc"))
            and not (variant == "sidecar-store-only" and "/_sidecars/" in p)
        ]
        gate = "spark-parity"
        if table == TRINO_TABLE:
            gate = "trino-parity"
        elif variant not in ("original", "listed"):
            gate = "paired-control"
        elif oracle.get("reject") == "dv":
            gate = "wasm-capability"
        inventory[key] = dict(
            table=table,
            gate=gate,
            removed_from_store=sorted(objects.keys() - store.keys()),
            added_to_store=sorted(store.keys() - objects.keys()),
            unlisted_log_objects=sorted(
                p for p in store if p.startswith("_delta_log/") and p not in {m["path"] for m in manifest}
            ),
            variant=variant,
            store={p: sha(b) for p, b in sorted(store.items())},
            manifest=manifest,
            oracle=oracle,
        )
    # Only the referenced sidecar may differ between the three derived V2 views.
    base = "checkpoints_v2_basic-read_all-"
    listed = inventory[base + "checkpoint-and-sidecar"]
    absent = inventory[base + "missing-sidecar"]
    unlisted = inventory[base + "sidecar-store-only"]
    logs = {m["path"] for m in listed["manifest"]}
    (top,) = [p for p in logs if ".checkpoint." in p and "/_sidecars/" not in p]
    actions = map(json.loads, files["checkpoints_v2_basic"]["delta/" + top].splitlines())
    references = [a["sidecar"]["path"] for a in actions if "sidecar" in a]
    (sidecar,) = ["_delta_log/_sidecars/" + path for path in references]
    require(logs == {V2, top, sidecar}, "derived V2 control requires the checkpoint-version commit")
    require(
        listed["store"] == unlisted["store"]
        and absent["store"] == {k: v for k, v in listed["store"].items() if k != sidecar},
        "sidecar store delta",
    )
    require(
        absent["manifest"]
        == unlisted["manifest"]
        == [m for m in listed["manifest"] if m["path"] != sidecar],
        "sidecar manifest delta",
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
            print(f"Starting {name}", flush=True)
            browser = None
            try:
                browser = getattr(pw, name).launch()
                page = browser.new_page()
                page.goto(origin)
                page.evaluate("""() => {
                  window.prepareProof = (async () => {
                    const bytes = await (await fetch('/pkg/proof_bg.wasm')).arrayBuffer();
                    window.proofModule = await WebAssembly.compile(bytes);
                    return Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)),
                                      b => b.toString(16).padStart(2,'0')).join('');
                  })().then(digest => ({digest}), error => ({error: String(error)}));
                  window.prepareProof.then(result => { window.proofReady = result });
                }""")
                ready = page.wait_for_function("() => window.proofReady", timeout=30_000).json_value()
                require("digest" in ready, f"WASM initialization: {ready}")
                digest = ready["digest"]
                require(digest == wasm, "browser WASM identity")
            except (PlaywrightError, ValueError) as exc:
                message = f"{name} browser startup or WASM compile failed: {exc}"
                (args.out / f"{name}-startup-error.txt").write_text(message + "\n")
                print(message, file=sys.stderr, flush=True)
                if browser is not None:
                    browser.close()
                continue
            for key, case in inventory.items():
                prefix = f"/tables/{name}/{key}/"
                manifest, oracle = case["manifest"], case["oracle"]
                try:
                    result = page.evaluate(
                        qualify.RUN,
                        dict(
                            url=origin + prefix,
                            manifest=manifest,
                            version=oracle.get("selection"),
                            sql=oracle["sql"],
                        ),
                    )
                except PlaywrightError as exc:
                    result = {"error": f"{name} {key}: {exc}"}
                records.append(
                    dict(
                        browser=name,
                        browser_version=browser.version,
                        case=key,
                        gate=case["gate"],
                        prefix=prefix,
                        wasm_sha256=digest,
                        result=result,
                    )
                )
            browser.close()
    http.shutdown()
    http.server_close()

    failures = int(len(records) != len(args.browser) * len(inventory))
    passed = set()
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
                            r["path"] == event["path"] and r["status"] in (206, 404)
                            for r in record["network"]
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
                require(
                    "ipc" in result and "chunks" in result,
                    f"worker did not report callback state: {error or result}",
                )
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
                if oracle.get("reject") == "missing_sidecar":
                    require(
                        (record["browser"], base + "checkpoint-and-sidecar") in passed,
                        "listed sidecar control must return its expected schema and five rows",
                    )
                passed.add((record["browser"], key))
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
