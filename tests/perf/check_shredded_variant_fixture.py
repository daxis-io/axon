"""Check reproducibility, independent null expectations, and corrupt-input refusal.

Usage: python3 check_shredded_variant_fixture.py <source> <manifest> <new-output>
All generated evidence is retained. No engine is used to create expected values.
"""
import json
import shutil
from pathlib import Path
import sys
from generate_shredded_variant_fixture import generate, sha256


def check(source, manifest, output):
    output.mkdir(exist_ok=False)
    first, second = output / "first", output / "second"
    generate(source, manifest, first)
    generate(source, manifest, second)
    def files(root):
        return {p.relative_to(root).as_posix(): sha256(p) for p in root.rglob("*") if p.is_file()}
    if files(first) != files(second):
        raise RuntimeError("fixture generation is not reproducible")
    for spelling in ("stable", "preview"):
        root = first / spelling
        oracle = json.loads((root / "independent-oracle.json").read_text())
        if len(oracle["rows"]) != 21 or sum(r["sql_null"] for r in oracle["rows"]) != 1:
            raise RuntimeError("pinned corpus must preserve 21 values including one SQL NULL")
        for case in (46, 83, 135):
            if not any(r["case_number"] == case and not r["sql_null"] for r in oracle["rows"]):
                raise RuntimeError("Variant null/object field null must not become SQL NULL")
        manifest_data = json.loads((root / "fixture-manifest.json").read_text())
        expected_features = ["variantType", "variantShredding" if spelling == "stable" else "variantShredding-preview"]
        if manifest_data["reader_features"] != expected_features:
            raise RuntimeError("feature dependency spelling differs from pinned Kernel")
        for obj in manifest_data["objects"]:
            path = root / "table" / obj["relative_path"]
            if sha256(path) != obj["sha256"] or path.stat().st_size != obj["size_bytes"]:
                raise RuntimeError("output object provenance differs")
    damaged_source = output / "corrupt-source"
    shutil.copytree(source, damaged_source)
    damaged_file = damaged_source / "shredded_variant/case-083.parquet"
    body = bytearray(damaged_file.read_bytes())
    body[len(body) // 2] ^= 1
    damaged_file.write_bytes(body)
    rejected = output / "rejected"
    try:
        generate(damaged_source, manifest, rejected)
    except ValueError as error:
        if "hash or size mismatch" not in str(error) or rejected.exists():
            raise RuntimeError("corrupt source did not fail before output creation") from error
    else:
        raise RuntimeError("corrupt source accepted")
    print("reproducibility, independent null expectations, output hashes and pre-output corruption refusal passed")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    check(*(Path(arg) for arg in sys.argv[1:]))
