"""Reduce a raw run into portable receipts, retaining each independent case and GET."""

import argparse
import gzip
import json
from pathlib import Path


def jsonl(records):
    return "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in records)


def reduce_run(run, destination):
    destination.mkdir(exist_ok=False)
    (destination / "inputs.json").write_bytes((run / "inputs.json").read_bytes())
    cases, requests = [], []
    for path in sorted(run.glob("*/receipt.json")):
        result = json.loads(path.read_text())
        trace = json.loads((path.parent / "traffic.json").read_text())
        for command in ("query", "followup", "retry"):
            outcome = result.get(command, {})
            if "response" in outcome:
                response = outcome.pop("response")
                outcome["executed_on"] = response["executed_on"]
                metrics = response["metrics"]
                outcome["metrics"] = {
                    key: metrics[key]
                    for key in (
                        "files_touched",
                        "files_skipped",
                        "bootstrap_footer_range_reads",
                        "row_groups_touched",
                        "row_groups_skipped",
                        "rows_emitted",
                    )
                    if key in metrics
                }
        result["loaded"] = [t for t in trace if "asset" in t]
        totals = {}
        for t in trace:
            if "path" not in t:
                continue
            requests.append({"trial": path.parent.name, **t})
            if t["method"] == "GET":
                kind = "log" if t["path"].startswith("_delta_log/") else "data"
                counts = totals.setdefault(t["phase"] + "-" + kind, [0, 0])
                counts[0] += 1
                counts[1] += t["bytes"]
        result["gets_bytes"] = totals
        cases.append(result)
    (destination / "cases.jsonl").write_text(jsonl(cases))
    (destination / "requests.jsonl.gz").write_bytes(
        gzip.compress(jsonl(requests).encode(), mtime=0)
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    reduce_run(args.run, args.destination)
