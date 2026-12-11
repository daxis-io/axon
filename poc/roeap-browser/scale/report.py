# /// script
# requires-python = ">=3.11"
# ///
"""Reduce campaign receipts to deterministic records, timing summaries and Markdown tables.

`--check deterministic.json` compares the deterministic fields of a rerun with the committed
record: outcome, decoded-result digest, request signature, bytes and requests per class, data
byte attribution and touched row groups. Timings, host load and browser versions are excluded.
"""

import argparse
import json
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path

TABLES = Path(__file__).resolve().parents[3] / ".proof/scale/tables"
FAMILIES = [
    "scan-s",
    "scan-l",
    "pidx-hist",
    "m-actions-",
    "m-tail-",
    "m-adds-tail-",
    "m-sidecars-",
    "actions-",
    "sidecars-",
    "tail-",
    "history-",
]


def table_order(name):
    family = next(i for i, prefix in enumerate(FAMILIES) if name.startswith(prefix))
    number = re.search(r"(\d+)$", name)
    return family, int(number[1]) if number else 0


OUTCOMES = [
    ("checkpoint manifest object count is invalid", "#148 staging cap: >64 objects"),
    ("checkpoint fixture exceeds its byte limit", "#148 staging cap: >7 MiB"),
    ("TaskStateBytes exhausted", "#148 Kernel admission: TaskStateBytes"),
    ("MetadataAllocatedBytes exhausted", "#148 Kernel admission: MetadataAllocatedBytes"),
    ("WorkUnits exhausted", "#148 Kernel admission: WorkUnits"),
    ("No data in memory found", "#148 reads every live add (no stats skipping)"),
    ("PrimeLimits::max_files", "#165 prime cap: >512 log files"),
    ("PrimeLimits::max_bytes", "#165 prime cap: >256 MiB log"),
    ("worker timeout", "timeout"),
]
DETERMINISTIC = [
    "outcome",
    "version",
    "ipc_sha256",
    "rows",
    "manifest_objects",
    "manifest_bytes",
    "staged_bytes",
    "signature",
    "classes",
    "data_regions",
    "data_ranged_gets",
    "data_whole_gets",
    "data_files_touched",
    "row_groups_touched",
    "column_chunks_touched",
    "error",
]


def outcome(run):
    if run["verdict"] == "pass":
        return "pass"
    if run["verdict"] == "mismatch":
        return "MISMATCH: " + run.get("reason", "")
    for pattern, label in OUTCOMES:
        if pattern in (run["error"] or ""):
            return label
    return "error"


def observed(error):
    match = re.search(r"limit (\d+), observed (\d+)", error or "")
    return f"{int(match[2]):,} > {int(match[1]):,}" if match else ""


def group_key(run):
    rep_class = "query-only" if run["rep"] == "warm-query" else "open"
    return f"{run['engine']}|{run['table']}|{run['query']}|{run['variant']}|{rep_class}"


def deterministic(run):
    net = run["network"]
    record = {
        "outcome": outcome(run),
        "version": run["version"],
        "ipc_sha256": run["ipc_sha256"],
        "rows": run.get("rows"),
        "manifest_objects": run["manifest_objects"],
        "manifest_bytes": run["manifest_bytes"],
        "staged_bytes": run["staged_bytes"],
        "error": re.sub(r"127\.0\.0\.1:\d+", "ORIGIN", run["error"] or ""),
        **{k: net[k] for k in DETERMINISTIC if k in net},
    }
    return {k: record[k] for k in DETERMINISTIC}


def load(dirs):
    runs, metas = [], []
    for d in dirs:
        metas.append(json.loads((d / "meta.json").read_text()))
        with (d / "runs.jsonl").open() as f:
            runs += [json.loads(line) for line in f]
    return runs, metas


def reduce(runs):
    groups, problems = {}, []
    for run in runs:
        key = group_key(run)
        record = deterministic(run)
        if key not in groups:
            groups[key] = record
        elif groups[key] != record:
            diff = {k: (groups[key][k], record[k]) for k in record if groups[key][k] != record[k]}
            problems.append(f"{key} {run['run']}: {json.dumps(diff)[:400]}")
    return dict(sorted(groups.items())), problems


def median(values):
    values = [v for v in values if v is not None]
    return round(statistics.median(values), 1) if values else None


def timing_summary(runs):
    out = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    for run in runs:
        if not run["ok"]:
            continue
        kind = {"warm-reopen": "warm", "module-cold": "module-cold"}.get(run["rep"], run["rep"])
        cell = out[group_key(run).rsplit("|", 1)[0]][run["browser"]]
        for metric, value in run["timing"].items():
            cell[f"{kind}:{metric}"].append(value)
        cell[f"{kind}:foreign_cpu"].append(run["host_before"]["foreign_cpu"])
        if run.get("wasm_memory_bytes"):
            cell[f"{kind}:wasm_mib"].append(run["wasm_memory_bytes"] / 1048576)
        cell[f"{kind}:load1"].append(run["host_before"]["load"][0])
    return {
        g: {b: {m: median(v) for m, v in sorted(c.items())} for b, c in bs.items()}
        for g, bs in sorted(out.items())
    }


def host_summary(runs, metas):
    out = {}
    for meta in metas:
        for b in meta["browsers"]:
            sample = [r["host_before"] for r in runs if r["browser"] == b["browser"]]
            foreign = sorted(s["foreign_cpu"] for s in sample)
            out[b["browser"]] = {
                "browser_version": b["version"],
                "lock_wait_s": b["lock_wait_s"],
                "compile_ms": {e: round(c["ms"], 1) for e, c in b["compile"].items()},
                "reps": len(sample),
                "load1_min_median_max": [
                    min(s["load"][0] for s in sample),
                    median([s["load"][0] for s in sample]),
                    max(s["load"][0] for s in sample),
                ],
                "foreign_cpu_pct_median_p90_max": [
                    median(foreign),
                    foreign[int(0.9 * (len(foreign) - 1))],
                    foreign[-1],
                ],
                "reps_with_foreign_cpu_over_200pct": sum(f > 200 for f in foreign),
                "started": meta["started"],
                "finished": meta.get("finished"),
            }
    return out


def kb(n):
    return f"{n / 1024:,.1f}" if n is not None else ""


def cls(record, name, field="bytes"):
    return record["classes"].get(name, {}).get(field, 0)


def log_bytes(r):
    return sum(cls(r, c) for c in ("hint", "commit", "checkpoint", "sidecar"))


def log_requests(r):
    return sum(cls(r, c, "requests") for c in ("hint", "commit", "checkpoint", "sidecar"))


def markdown(groups, timings, browsers):
    lines = []
    t = lambda key, b, m: (timings.get(key, {}).get(b, {}) or {}).get(m)  # noqa: E731

    def fmt(v):
        return "" if v is None else f"{v:,.1f}"

    lines.append("## Per-case deterministic bytes and Chromium timings\n")
    lines.append(
        "| Engine | Table | Query | Manifest | Outcome | Log req / KiB | Data req / KiB "
        "| Footer / page-index / chunk KiB | RG touched | Staged KiB | Cold open / first / "
        "done ms | Warm open / first / done ms |"
    )
    lines.append("|" + "---|" * 12)
    for key, r in groups.items():
        engine, table, query, variant, rep_class = key.split("|")
        if rep_class != "open":
            continue
        g = key.rsplit("|", 1)[0]
        open_metric = "open_ms" if engine == "p148" else "open_plan_proxy_ms"
        cold = " / ".join(
            fmt(t(g, browsers[0], f"cold:{m}"))
            for m in (open_metric, "first_result_ms", "complete_ms")
        )
        warm = " / ".join(
            fmt(t(g, browsers[0], f"warm:{m}"))
            for m in (open_metric, "first_result_ms", "complete_ms")
        )
        regions = r["data_regions"] or {}
        lines.append(
            f"| {engine} | {table} | {query} | {variant} | {r['outcome']} "
            f"{observed(r['error'])} | {log_requests(r)} / {kb(log_bytes(r))} "
            f"| {cls(r, 'data', 'requests')} / {kb(cls(r, 'data'))} "
            f"| {kb(regions.get('footer', 0))} / {kb(regions.get('page_index', 0))} / "
            f"{kb(regions.get('column_chunks', 0))} | {r['row_groups_touched']} "
            f"| {kb(r['staged_bytes'])} | {cold} | {warm} |"
        )
    return "\n".join(lines) + "\n"


def transferred(r):
    return sum(c["bytes"] for c in r["classes"].values()), sum(
        c["requests"] for c in r["classes"].values()
    )


def focused(groups, timings, hosts, tables):
    """Markdown tables for the README; Chromium timings are medians per rep kind."""
    b = "chromium"
    t = lambda g, m: (timings.get(g, {}).get(b, {}) or {}).get(m)  # noqa: E731

    def f(v, digits=1):
        return "–" if v is None else f"{v:,.{digits}f}"

    def g(engine, table, query="sel", variant="full", rep="open"):
        return groups.get(f"{engine}|{table}|{query}|{variant}|{rep}")

    out = [
        "## Data scale: exact version, selective vs full (#165 head)\n",
        "| Table | Query | Rows out | Live data KiB | Data GETs | Data KiB fetched | % of live "
        "| Footer + page index KiB | Row groups read / live | Cold done ms | Warm done ms |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for table in ("scan-s", "scan-l", "pidx-hist"):
        spec = tables[table]["spec"]
        for query, q in tables[table]["queries"].items():
            r = g("r165", table, query)
            if not r:
                continue
            live = sum(
                o["size_bytes"]
                for o in tables[table]["objects"]
                if o["relative_path"] in q["live_real_files"]
            )
            rgs = len(q["live_real_files"]) * spec.get("row_groups", 1)
            reg = r["data_regions"]
            key = f"r165|{table}|{query}|full"
            out.append(
                f"| {table} | {query} | {r['rows']:,} | {kb(live)} | {cls(r, 'data', 'requests')} "
                f"| {kb(cls(r, 'data'))} | {100 * cls(r, 'data') / live:.2f} "
                f"| {kb(reg.get('footer', 0) + reg.get('page_index', 0))} "
                f"| {r['row_groups_touched']} / {rgs} | {f(t(key, 'cold:complete_ms'))} "
                f"| {f(t(key, 'warm:complete_ms'))} |"
            )

    out += [
        "\n## Checkpoint scaling (#165 head; phantom adds, one materialized target)\n",
        "| Table | Outcome | Log GETs | Log KiB | Data GETs / KiB | Warm prime ms "
        "| Warm open+plan proxy ms | Cold done ms | Warm done ms | Peak WASM MiB |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for table in tables:
        if not table.startswith(("actions-", "sidecars-", "tail-", "history-")):
            continue
        r = g("r165", table)
        key = f"r165|{table}|sel|full"
        out.append(
            f"| {table} | {r['outcome']} | {log_requests(r)} | {kb(log_bytes(r))} "
            f"| {cls(r, 'data', 'requests')} / {kb(cls(r, 'data'))} "
            f"| {f(t(key, 'warm:log_prime_ms'))} | {f(t(key, 'warm:open_plan_proxy_ms'))} "
            f"| {f(t(key, 'cold:complete_ms'))} | {f(t(key, 'warm:complete_ms'))} "
            f"| {f(t(key, 'warm:wasm_mib'))} |"
        )

    out += [
        "\n## Matched #148 vs #165 (every add materialized)\n",
        "Transfers count every table object request: #148 fetches its manifest and stages "
        "every listed object; #165 primes listed log objects and range-reads data.\n",
        "| Table | #148 outcome | #148 GETs / KiB | #165 GETs / KiB "
        "| #148 cold stage / open / done ms | #165 cold open+plan / done ms "
        "| #148 warm reopen done ms | #148 query-only ms "
        "| #165 warm done ms |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for table in tables:
        if not (table.startswith("m-") or table in ("scan-s", "pidx-hist", "scan-l", "actions-4")):
            continue
        for query in tables[table]["queries"]:
            p, r = g("p148", table, query), g("r165", table, query)
            if not p or not r:
                continue
            pk, rk = f"p148|{table}|{query}|full", f"r165|{table}|{query}|full"
            pb, pn = transferred(p)
            rb, rn = transferred(r)
            label = f"{table} {query}" if len(tables[table]["queries"]) > 1 else table
            detail = observed(p["error"])
            out.append(
                f"| {label} | {p['outcome']}{' (' + detail + ')' if detail else ''} "
                f"| {pn} / {kb(pb)} | {rn} / {kb(rb)} "
                f"| {f(t(pk, 'cold:stage_ms'))} / {f(t(pk, 'cold:open_ms'))} / "
                f"{f(t(pk, 'cold:complete_ms'))} "
                f"| {f(t(rk, 'cold:open_plan_proxy_ms'))} / {f(t(rk, 'cold:complete_ms'))} "
                f"| {f(t(pk, 'warm:complete_ms'))} | {f(t(pk, 'warm-query:complete_ms'))} "
                f"| {f(t(rk, 'warm:complete_ms'))} |"
            )

    out += [
        "\n## Kernel placement change: c16c13b null-mask build vs 77dedbd head\n",
        "| Table | Query | Variant | Same bytes, requests and IPC | Null-mask warm done ms "
        "| Head warm done ms | Head / null-mask |",
        "|---|---|---|---|---:|---:|---:|",
    ]
    ratios = defaultdict(list)
    for key, r in groups.items():
        engine, table, query, variant, rep = key.split("|")
        if engine != "r165" or rep != "open":
            continue
        n = groups.get(key.replace("r165|", "r165-nullmask|", 1))
        if not n:
            continue
        same = all(r[k] == n[k] for k in DETERMINISTIC if k != "error")
        hk, nk = f"r165|{table}|{query}|{variant}", f"r165-nullmask|{table}|{query}|{variant}"
        hv, nv = t(hk, "warm:complete_ms"), t(nk, "warm:complete_ms")
        ratio = hv / nv if hv and nv else None
        if ratio:
            v2 = table.startswith(("sidecars-", "m-sidecars-"))
            ratios["V2 checkpoint" if v2 else "classic checkpoint"].append(ratio)
        out.append(
            f"| {table} | {query} | {variant} | {'yes' if same else 'NO'} | {f(nv)} "
            f"| {f(hv)} | {f(ratio, 2)} |"
        )
    for family, values in sorted(ratios.items()):
        geo = statistics.geometric_mean(values)
        out.append(
            f"\nGeometric mean head / null-mask warm completion over {len(values)} "
            f"{family} cases: {geo:.3f} (min {min(values):.2f}, max {max(values):.2f})."
        )

    out += [
        "\n## Host-selected log segment vs full manifest (#165 head; #148 where it fits)\n",
        "| Table | Query | Engine | Manifest objects full → segment | Log GETs | Log KiB "
        "| Warm prime ms | Warm done ms | Same IPC |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for key, seg in groups.items():
        engine, table, query, variant, rep = key.split("|")
        if variant != "segment" or rep != "open" or engine == "r165-nullmask":
            continue
        full = groups[key.replace("|segment|", "|full|")]
        fk, sk = f"{engine}|{table}|{query}|full", f"{engine}|{table}|{query}|segment"
        prime = "warm:log_prime_ms" if engine != "p148" else "warm:stage_ms"
        if full["outcome"] == seg["outcome"] == "pass":
            same = "yes" if full["ipc_sha256"] == seg["ipc_sha256"] else "NO"
        else:
            same = f"{full['outcome']} → {seg['outcome']}"
        out.append(
            f"| {table} | {query} | {engine} | {full['manifest_objects']} → "
            f"{seg['manifest_objects']} | {log_requests(full)} → {log_requests(seg)} "
            f"| {kb(log_bytes(full))} → {kb(log_bytes(seg))} "
            f"| {f(t(fk, prime))} → {f(t(sk, prime))} "
            f"| {f(t(fk, 'warm:complete_ms'))} → {f(t(sk, 'warm:complete_ms'))} "
            f"| {same} |"
        )

    out += [
        "\n## Host load during timing slots\n",
        "| Browser | Version | Lock wait s | Module compile ms | Reps | Load1 min / median / max "
        "| Foreign CPU % median / p90 / max | Reps with >200% foreign CPU |",
        "|---|---|---:|---|---:|---|---|---:|",
    ]
    for browser, h in hosts.items():
        compile_ms = ", ".join(f"{e} {v:,.0f}" for e, v in h["compile_ms"].items())
        out.append(
            f"| {browser} | {h['browser_version']} | {h['lock_wait_s']} | {compile_ms} "
            f"| {h['reps']} "
            f"| {' / '.join(map(str, h['load1_min_median_max']))} "
            f"| {' / '.join(map(str, h['foreign_cpu_pct_median_p90_max']))} "
            f"| {h['reps_with_foreign_cpu_over_200pct']} |"
        )
    return "\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", type=Path)
    parser.add_argument("--check", type=Path, help="committed deterministic.json")
    parser.add_argument("--write", type=Path, help="directory for deterministic.json etc.")
    args = parser.parse_args()
    runs, metas = load(args.runs)
    groups, problems = reduce(runs)
    for p in problems:
        print("INCONSISTENT", p)
    failures = [k for k, r in groups.items() if r["outcome"].startswith("MISMATCH")]
    for k in failures:
        print("MISMATCH", k, groups[k]["outcome"])
    if args.check:
        pinned = json.loads(args.check.read_text())["groups"]
        drift = []
        for key, record in groups.items():
            if key not in pinned:
                drift.append(f"{key}: not in committed record")
            elif pinned[key] != record:
                diff = {
                    k: (pinned[key][k], record[k]) for k in record if pinned[key][k] != record[k]
                }
                drift.append(f"{key}: {json.dumps(diff)[:400]}")
        for d in drift:
            print("DRIFT", d)
        print(
            f"{len(groups)} groups checked against {args.check}: {len(drift)} drifted, "
            f"{len(problems)} inconsistent, {len(failures)} mismatched"
        )
        return int(bool(drift or problems or failures))
    if args.write:
        args.write.mkdir(parents=True, exist_ok=True)
        engines = {e: s for m in metas for e, s in m["engines"].items()}
        (args.write / "deterministic.json").write_text(
            json.dumps({"engines": engines, "groups": groups}, indent=1, sort_keys=True) + "\n"
        )
        timings = timing_summary(runs)
        hosts = host_summary(runs, metas)
        (args.write / "timings.json").write_text(
            json.dumps({"host": hosts, "groups": timings}, indent=1, sort_keys=True) + "\n"
        )
        browsers = [b["browser"] for m in metas for b in m["browsers"]]
        names = sorted({k.split("|")[1] for k in groups}, key=table_order)
        tables = {n: json.loads((TABLES / n / "fixture-manifest.json").read_text()) for n in names}
        (args.write / "summary.md").write_text(
            focused(groups, timings, hosts, tables) + "\n" + markdown(groups, timings, browsers)
        )
    print(
        f"{len(runs)} runs, {len(groups)} groups, {len(problems)} inconsistent, "
        f"{len(failures)} mismatched"
    )
    return int(bool(problems or failures))


if __name__ == "__main__":
    sys.exit(main())
