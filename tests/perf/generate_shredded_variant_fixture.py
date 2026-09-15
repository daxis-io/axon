"""Wrap pinned Apache shredded-Variant Parquet cases in deterministic Delta logs.

Parquet data and independent expected Variant binaries are copied unchanged.
No query engine creates expected results. Outputs still need reader verification.
"""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import uuid

COMMIT = "09f3cdbde45302f0f0c689c950e465e98a9df960"
CASES = (1, 2, 4, 6, 31, 44, 45, 46, 83, 86, 130, 133, 134, 135, 136)
TIMESTAMP_MS = 1780000000000


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def generate(source, input_manifest, output):
    provenance = json.loads(input_manifest.read_text())
    if provenance["commit"] != COMMIT:
        raise ValueError("expected the pinned parquet-testing commit")
    records = {entry["path"]: entry for entry in provenance["files"]}

    def verified(name):
        path = source / "shredded_variant" / name
        if Path(name).name != name or not path.is_file() or path.is_symlink():
            raise ValueError("expected a regular fixture file")
        entry = records["shredded_variant/" + name]
        if path.stat().st_size != entry["size_bytes"] or sha256(path) != entry["sha256"]:
            raise ValueError("upstream fixture hash or size mismatch")
        return path

    definitions = {c["case_number"]: c for c in json.loads(verified("cases.json").read_text())}
    selected = []
    for number in CASES:
        case = definitions[number]
        if "error_message" in case or "INVALID" in case["parquet_file"]:
            raise ValueError("selected corpus must contain valid cases")
        expected = case.get("variant_files", [case.get("variant_file")])
        verified(case["parquet_file"])
        for name in expected:
            if name is not None:
                verified(name)
        selected.append((case, expected))
    output.mkdir(exist_ok=False)
    for spelling, features in [("stable", ["variantType", "variantShredding"]),
                               ("preview", ["variantType", "variantShredding-preview"])]:
        root = output / spelling
        table = root / "table"
        log = table / "_delta_log"
        log.mkdir(parents=True)
        expected_root = root / "expected"
        expected_root.mkdir()
        schema = {"type": "struct", "fields": [{"name": "var", "type": "variant", "nullable": True, "metadata": {}}]}
        actions = [{"protocol": {"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": features, "writerFeatures": features}},
                   {"metaData": {"id": str(uuid.uuid5(uuid.NAMESPACE_URL, COMMIT + "/shredded/" + spelling)),
                                 "name": "shredded_variant", "format": {"provider": "parquet", "options": {}},
                                 "schemaString": json.dumps(schema, separators=(",", ":")), "partitionColumns": [],
                                 "configuration": {}, "createdTime": TIMESTAMP_MS}}]
        expected_rows = []
        for case, expected in selected:
            name = case["parquet_file"]
            shutil.copyfile(verified(name), table / name)
            actions.append({"add": {"path": name, "size": (table / name).stat().st_size, "partitionValues": {},
                                    "modificationTime": TIMESTAMP_MS, "dataChange": True,
                                    "stats": json.dumps({"numRecords": len(expected)}, separators=(",", ":"))}})
            for index, binary in enumerate(expected):
                if binary is not None:
                    shutil.copyfile(verified(binary), expected_root / binary)
                expected_rows.append(dict(case_number=case["case_number"], source_row=index,
                                          sql_null=binary is None, variant_binary=binary,
                                          sha256=None if binary is None else sha256(expected_root / binary)))
        (log / "00000000000000000000.json").write_text("".join(json.dumps(a, sort_keys=True, separators=(",", ":")) + "\n" for a in actions))
        objects = [dict(relative_path=p.relative_to(table).as_posix(), size_bytes=p.stat().st_size, sha256=sha256(p))
                   for p in sorted(table.rglob("*")) if p.is_file()]
        manifest = dict(schema_version=1, fixture_revision="full-stack-shredded-variant-v1", version=0,
                        table_name="shredded_variant", logical_schema=schema, reader_features=features,
                        source_commit=COMMIT, input_manifest_sha256=sha256(input_manifest), selected_cases=CASES,
                        active_file_count=len(selected), row_count=len(expected_rows), objects=objects,
                        physical_projection_note="Parquet has id and var; logical Delta schema exposes var only. Reader verification pending.",
                        status="generated from pinned independent inputs; native/browser verification pending")
        (root / "fixture-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        oracle = dict(sql="SELECT var FROM shredded_variant", ordering="unordered multiset", rows=expected_rows,
                      comparison="semantic Variant equality using independent Apache expected binaries; SQL NULL is distinct from Variant null",
                      expected_binary_encoding="concatenated Variant metadata then value; metadata header gives its length")
        (root / "independent-oracle.json").write_text(json.dumps(oracle, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("input_manifest", type=Path)
    parser.add_argument("new_output", type=Path)
    args = parser.parse_args()
    generate(args.source, args.input_manifest, args.new_output)
