"""Retained negative checks for the baseline-only native replay qualifier.

Usage: python3 check_native_replay_qualifier.py <binary> <fixture> <new-output>
Every case uses a separate copy. Source fixtures and failed receipts are retained.
"""
import json
from pathlib import Path
import shutil
import subprocess
import sys


def check(binary, fixture, output):
    output.mkdir(exist_ok=False)
    cases = {
        "wrong_revision": "expected declared 1024-commit replay fixture",
        "missing_version": "expected all six declared historical oracles in order",
        "wrong_size": "fixture object type or size mismatch",
        "wrong_hash": "fixture object SHA-256 mismatch",
        "traversal": "object path must be unique and relative without traversal",
        "symlink": "fixture paths cannot contain symlinks",
        "wrong_scalar": "independent oracle mismatch at version 0",
    }
    results = []
    for name, message in cases.items():
        root = output / name
        shutil.copytree(fixture, root)
        manifest_path = root / "fixture-manifest.json"
        manifest = json.loads(manifest_path.read_text())
        oracle_path = root / "arithmetic-oracle.json"
        oracle = json.loads(oracle_path.read_text())
        first = manifest["objects"][0]
        if name == "wrong_revision":
            manifest["fixture_revision"] = "unknown"
        elif name == "missing_version":
            oracle.pop()
        elif name == "wrong_size":
            first["size_bytes"] += 1
        elif name == "wrong_hash":
            first["sha256"] = "0" * 64
        elif name == "traversal":
            first["relative_path"] = "../outside"
        elif name == "symlink":
            path = root / "table" / first["relative_path"]
            retained = root / "retained-object"
            path.rename(retained)
            path.symlink_to(retained)
        elif name == "wrong_scalar":
            oracle[0]["rows"][0][0] = "-1"
        manifest_path.write_text(json.dumps(manifest))
        oracle_path.write_text(json.dumps(oracle))
        report = root / "result.json"
        command = [str(binary), str(root), str(report)]
        result = subprocess.run(command, capture_output=True, text=True)
        receipt = dict(case=name, command=command, exit_status=result.returncode,
                       stdout=result.stdout, stderr=result.stderr, report_exists=report.exists())
        (root / "command.json").write_text(json.dumps(receipt, indent=2) + "\n")
        if result.returncode == 0 or report.exists() or message not in result.stderr:
            raise RuntimeError(f"negative check did not fail closed: {name}: {receipt}")
        results.append(receipt)
    (output / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    print(f"{len(results)} negative checks passed; all fixture copies and receipts retained")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    check(*(Path(arg).resolve() for arg in sys.argv[1:]))
