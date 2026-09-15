"""Build the declared 1,024-commit replay corpus from verified existing fixtures.

The unchanged Rust generator supplies a spill-8m-few table and an auxiliary
256-file, one-row-per-file bank. This script copies opaque Parquet bytes and
writes deterministic Delta actions; independent scalar expectations follow the
row formulas, not any SQL engine result. Every output root must be new.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import stat
from spill_arithmetic_oracle import scaled_decimal

TIMESTAMP_MS = 1780000000000
FINAL_VERSION = 1023
SQL = "SELECT COUNT(*) AS row_count, SUM(row_id) AS row_id_sum, SUM(quantity) AS quantity_sum, SUM(score) AS score_sum, COUNT(nullable_value) AS non_null_count FROM spill_conformance"
COLUMNS = ["row_count", "row_id_sum", "quantity_sum", "score_sum", "non_null_count"]


def check_version(version):
    if type(version) is not int or not 0 <= version <= FINAL_VERSION:
        raise ValueError("version must be an integer in 0..1023")


def commit_actions(version, base_actions, history):
    check_version(version)
    if len(history) != FINAL_VERSION:
        raise ValueError("requires exactly 1023 retained history objects")
    actions = list(base_actions) if version == 0 else []
    if version:
        old = history[version - 1]
        actions.append({"remove": {"path": old["path"], "deletionTimestamp": TIMESTAMP_MS + version,
                                  "dataChange": True, "extendedFileMetadata": True,
                                  "partitionValues": {}, "size": old["size_bytes"]}})
    if version < FINAL_VERSION:
        current = history[version]
        actions.append({"add": {"path": current["path"], "partitionValues": {},
                               "size": current["size_bytes"], "modificationTime": TIMESTAMP_MS,
                               "dataChange": True, "stats": '{"numRecords":1}'}})
    return actions


def snapshot_totals(rows, version):
    check_version(version)
    if type(rows) is not int or not 0 < rows <= 2**26:
        raise ValueError("row count must be a positive bounded integer")
    def residues(modulus):
        cycles, tail = divmod(rows, modulus)
        return cycles * modulus * (modulus - 1) // 2 + tail * (tail - 1) // 2
    count, ids, quantity, score, non_null = rows, rows * (rows - 1) // 2, residues(17) + rows, residues(1000), rows - (rows + 6) // 7
    if version < FINAL_VERSION:
        extra = version % 256
        count += 1
        ids += extra
        quantity += extra % 17 + 1
        score += extra % 1000
        non_null += int(extra % 7 != 0)
    return [str(count), str(ids), str(quantity), scaled_decimal(score, 8), str(non_null)]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verified_fixture(root, files, rows, groups):
    manifest_path = root / "fixture-manifest.json"
    manifest = json.loads(manifest_path.read_text())
    expected = dict(schema_version=1, fixture_revision="browser-external-memory-v1",
                    table_name="spill_conformance", active_file_count=files,
                    rows_per_file=rows, row_count=files * rows, group_count=groups)
    if any(manifest.get(key) != value for key, value in expected.items()):
        raise ValueError("input fixture dimensions or revision do not match the declared corpus")
    entries = manifest["objects"]
    expected_paths = {f"part-{i:05}.snappy.parquet" for i in range(files)} | {"_delta_log/00000000000000000000.json"}
    if len(entries) != len(expected_paths) or {entry["relative_path"] for entry in entries} != expected_paths:
        raise ValueError("input fixture object set differs from its declared layout")
    for entry in entries:
        path = root / "table" / entry["relative_path"]
        if not path.resolve().is_relative_to((root / "table").resolve()) or not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError("fixture object must be a confined regular file")
        if path.stat().st_size != entry["size_bytes"] or digest(path) != entry["sha256"]:
            raise ValueError("fixture object hash or size mismatch")
    return manifest, digest(manifest_path)


def generate(base, bank, output):
    manifest, base_hash = verified_fixture(base, 4, 23532, 65536)
    _, bank_hash = verified_fixture(bank, 256, 1, 256)
    output.mkdir(exist_ok=False)
    table = output / "table"
    log = table / "_delta_log"
    log.mkdir(parents=True)
    for entry in manifest["objects"]:
        if entry["relative_path"].endswith(".parquet"):
            shutil.copyfile(base / "table" / entry["relative_path"], table / entry["relative_path"])
    history = []
    provenance = {entry["relative_path"]: {"fixture": "base", "relative_path": entry["relative_path"]}
                  for entry in manifest["objects"] if entry["relative_path"].endswith(".parquet")}
    for version in range(FINAL_VERSION):
        path = f"history-{version:04}.parquet"
        shutil.copyfile(bank / "table" / f"part-{version % 256:05}.snappy.parquet", table / path)
        history.append(dict(path=path, size_bytes=(table / path).stat().st_size))
        provenance[path] = {"fixture": "row_bank", "relative_path": f"part-{version % 256:05}.snappy.parquet"}
    actions = [json.loads(line) for line in (base / "table/_delta_log/00000000000000000000.json").read_text().splitlines()]
    metadata = next(action["metaData"] for action in actions if "metaData" in action)
    protocol = next(action["protocol"] for action in actions if "protocol" in action)
    for version in range(FINAL_VERSION + 1):
        with (log / f"{version:020}.json").open("x") as stream:
            for action in commit_actions(version, actions, history):
                stream.write(json.dumps(action, sort_keys=True, separators=(",", ":")) + "\n")
    objects = [dict(relative_path=path.relative_to(table).as_posix(), size_bytes=path.stat().st_size,
                    sha256=digest(path), mode=stat.S_IMODE(path.stat().st_mode),
                    source=provenance.get(path.relative_to(table).as_posix(), {"fixture": "generated_delta_log"}))
               for path in sorted(table.rglob("*")) if path.is_file()]
    report = dict(schema_version=1, fixture_revision="full-stack-replay-1024-v1", commit_count=1024,
                  latest_version=FINAL_VERSION, active_file_count=4, retained_tombstoned_file_count=1023,
                  latest_row_count=manifest["row_count"], base_manifest_sha256=base_hash,
                  row_bank_manifest_sha256=bank_hash, objects=objects,
                  table_id=metadata["id"], table_name=metadata["name"], protocol=protocol,
                  schema_string=metadata["schemaString"], selected_versions=[0, 1, 256, 511, 1022, FINAL_VERSION],
                  qualification="generated and hashed; native/browser oracle verification pending")
    (output / "fixture-manifest.json").write_text(json.dumps(report, indent=2) + "\n")
    oracles = [dict(version=v, columns=COLUMNS, sql=SQL, rows=[snapshot_totals(manifest["row_count"], v)])
               for v in (0, 1, 256, 511, 1022, FINAL_VERSION)]
    (output / "arithmetic-oracle.json").write_text(json.dumps(oracles, indent=2) + "\n")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_fixture", type=Path)
    parser.add_argument("row_bank", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    report = generate(args.base_fixture, args.row_bank, args.output)
    print(json.dumps({key: report[key] for key in ("commit_count", "latest_version", "active_file_count", "retained_tombstoned_file_count")}))


if __name__ == "__main__":
    main()
