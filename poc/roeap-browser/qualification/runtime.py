# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.57.0", "pyarrow==22.0.0"]
# ///
"""Run the retained #165 facade on real workers. Write one JSON receipt per trial."""

import argparse
import base64
import json
import re
import subprocess
import sys
import threading
from collections import Counter
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import pyarrow as pa
from playwright.sync_api import sync_playwright

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import qualify

BASE = "77dedbd3dc46262b7b842535c1c6735cc9542e1d"
WASM = "a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf"
ROOT = HERE.parents[2]
SIDE = "v2-json-multi-sidecar-tail-latest-7"
OTHER = "partitioned-latest-3"
PAYLOADS = {name: 16 + 4 * i for i, name in enumerate("abcdefgh")}
WIDE = (
    "SELECT n, "
    + ", ".join(
        f"rpad(value, {width}, '{name}') AS {name}" for name, width in PAYLOADS.items()
    )
    + " FROM fixture CROSS JOIN generate_series(1, 20000) AS s(n) WHERE id = 1 ORDER BY n"
)
SMALL = "SELECT COUNT(*) AS n FROM fixture"
require = qualify.require


def handler(http, routes, worker, control):
    original = http.RequestHandlerClass
    assets = {"/worker.js": worker, "/observe.js": (HERE / "observe.js").read_bytes()}

    class Handler(original):
        def end_headers(self):
            if unquote(urlsplit(self.path).path) in routes:
                self.send_header("ETag", getattr(self, "tag", '"v1"'))
            super().end_headers()

        def do_GET(self):
            path = unquote(urlsplit(self.path).path)
            if path in assets:
                self.reply(200, assets[path], {"Content-Type": "text/javascript"})
                return
            mode = control.get("fault")
            if path in routes and path.startswith(control.get("prefix", "//")):
                side = "/_sidecars/" in path
                requested = self.headers.get("Range")
                data = "/_delta_log/" not in path and requested
                footer = (
                    data
                    and requested
                    == f"bytes={len(routes[path]) - 8}-{len(routes[path]) - 1}"
                )
                if (mode == "cancel-sidecar" and side) or (
                    mode in ("cancel-data", "error", "unhandledrejection") and footer
                ):
                    events, condition = control["events"], control["condition"]
                    connection = self.client_address[1]
                    with condition:
                        events.append(
                            {"held": path, "range": requested, "connection": connection}
                        )
                        condition.notify_all()
                    self.connection.settimeout(12)
                    try:
                        closure = (
                            "eof"
                            if self.connection.recv(1) == b""
                            else "unexpected-data"
                        )
                    except ConnectionResetError:
                        closure = "reset"
                    except TimeoutError:
                        closure = "timed-out"
                    with condition:
                        events.append({"closure": closure, "connection": connection})
                        condition.notify_all()
                    return
                if data:
                    body = routes[path]
                    if mode == "changed-etag":
                        control["counts"][path] += 1
                        self.tag = '"v2"' if control["counts"][path] > 1 else '"v1"'
                        control["events"].append(
                            {
                                "path": path,
                                "etag": self.tag,
                                "range": requested,
                                "if_match": self.headers.get("If-Match"),
                                "if_range": self.headers.get("If-Range"),
                            }
                        )
                    elif mode in ("short-range", "ignored-range", "expired-grant"):
                        if mode == "expired-grant":
                            require(
                                parse_qs(urlsplit(self.path).query)
                                == {"grant": ["simulated"]},
                                "missing simulated grant",
                            )
                            status, payload, headers = (
                                403,
                                b"expired simulated grant",
                                {},
                            )
                        elif mode == "ignored-range":
                            status, payload, headers = 200, body, {}
                        else:
                            lo, hi = re.fullmatch(
                                r"bytes=(\d+)-(\d+)", requested
                            ).groups()
                            status, payload = 206, body[int(lo) : int(hi)]
                            headers = {"Content-Range": f"bytes {lo}-{hi}/{len(body)}"}
                        control["events"].append(
                            {
                                "path": path,
                                "range": requested,
                                "status": status,
                                "bytes": len(payload),
                                "object_size": len(body),
                                **headers,
                            }
                        )
                        self.reply(status, payload, headers)
                        return
            super().do_GET()

        def reply(self, status, body, headers):
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

    return Handler


def check_http_fault(fault, events):
    require(events, "no fault injected")
    if fault == "changed-etag":
        require(
            any(
                {e["etag"] for e in events if e["path"] == path} == {'"v1"', '"v2"'}
                for path in {e["path"] for e in events}
            ),
            "no same-URL validator change",
        )
    else:
        e = events[0]
        lo, hi = map(int, re.fullmatch(r"bytes=(\d+)-(\d+)", e["range"]).groups())
        if fault == "short-range":
            require(
                e["status"] == 206
                and e["bytes"] == hi - lo
                and e["Content-Range"] == f"bytes {lo}-{hi}/{e['object_size']}",
                "short 206 missing",
            )
        elif fault == "ignored-range":
            require(
                e["status"] == 200 and e["bytes"] == e["object_size"] > hi - lo + 1,
                "full-object 200 missing",
            )
        else:
            require(e["status"] == 403, "grant denial missing")


def decode(result):
    ipc = base64.b64decode(result.pop("output", ""))
    result["ipc_bytes"] = len(ipc)
    if not ipc:
        return None
    reader = pa.ipc.open_stream(ipc)
    batches = list(reader)
    table = pa.Table.from_batches(batches, reader.schema)
    result.update(
        ipc_sha256=qualify.sha256(ipc), batches=len(batches), rows=table.num_rows
    )
    return table


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pkg", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--expected-wasm-sha256", default=WASM, help="pin the browser-loaded module"
    )
    parser.add_argument("--expected-worker-sha256", help="pin the served worker source")
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument(
        "--hosted", action="store_true", help="also read the public pinned S3 fixture"
    )
    parser.add_argument(
        "--browser", nargs="+", default=["chromium", "firefox", "webkit"]
    )
    args = parser.parse_args()
    worker_path = "poc/roeap-browser/worker.js"
    worker = (
        subprocess.check_output(["git", "show", f"{BASE}:{worker_path}"], cwd=ROOT)
        if args.baseline
        else (ROOT / worker_path).read_bytes()
    )
    worker_sha = qualify.sha256(worker)
    if args.expected_worker_sha256:
        require(worker_sha == args.expected_worker_sha256, "unexpected worker source")
    routes, cases = qualify.load_inputs()
    by_id = {case.get("id"): (case, prefix, logs) for case, prefix, logs, _, _ in cases}
    traffic, control = [], {}
    http = qualify.server(routes, traffic, args.pkg)
    http.RequestHandlerClass = handler(http, routes, worker, control)
    threading.Thread(target=http.serve_forever, daemon=True).start()
    origin = f"http://127.0.0.1:{http.server_port}"
    with sync_playwright() as pw, args.out.open("x") as out:
        for name in args.browser:
            browser = getattr(pw, name).launch()
            page = browser.new_page()
            page.goto(origin)
            digest = page.evaluate((HERE / "driver.js").read_text())
            require(digest == args.expected_wasm_sha256, "unexpected browser-loaded WASM")
            identity = {
                "browser": name,
                "browser_version": browser.version,
                "wasm": digest,
                "worker": worker_sha,
                "glue": qualify.sha256((args.pkg / "proof.js").read_bytes()),
                "fixture_rev": qualify.FIXTURE_REV,
            }

            def trial(
                label,
                fixture,
                sql=None,
                fault=None,
                hosted=None,
                page=page,
                identity=identity,
            ):
                case, prefix, logs = by_id[fixture]
                url = origin + prefix
                if fault == "expired-grant":
                    url += "?grant=simulated"
                if hosted:
                    url, logs = hosted
                control.update(
                    fault=fault,
                    prefix=prefix,
                    events=[],
                    counts=Counter(),
                    condition=threading.Condition(),
                )
                traffic.clear()
                page.evaluate(
                    "args => begin(args)",
                    {
                        "mode": "registered",
                        "url": url,
                        "manifest": logs,
                        "version": 10 if hosted else case["version"],
                        "sql": sql or case["sql"],
                        "id": label,
                    },
                )
                fatal = fault in ("error", "unhandledrejection")
                parked = fatal or fault in ("cancel-sidecar", "cancel-data")
                if parked:
                    expected = 2 if fault == "cancel-sidecar" else 1
                    events, condition = control["events"], control["condition"]
                    with condition:
                        require(
                            condition.wait_for(lambda: len(events) >= expected, 10)
                            and all("held" in e for e in events),
                            f"missing parked {fault}",
                        )
                    message = (
                        {"inject": fault} if fatal else {"mode": "cancel", "id": label}
                    )
                    page.evaluate("msg => worker.postMessage(msg)", message)
                result = page.evaluate("() => result")
                table = decode(result)
                if parked:
                    with condition:
                        condition.wait_for(lambda: len(events) >= 2 * expected, 4)
                # Keep the observed failure even if an assertion below fails.
                record = dict(
                    **identity,
                    case=label,
                    url=url,
                    sql=sql or case["sql"],
                    result=result,
                    fault_events=control["events"],
                    loopback_requests=list(traffic),
                )
                out.write(json.dumps(record, separators=(",", ":")) + "\n")
                out.flush()
                print(name, label, result.get("error", result["ipc_bytes"]), flush=True)
                require("worker_ms" in result, "missing worker reply")
                if not args.baseline:
                    require(result.get("id") == label, "uncorrelated terminal")
                if fault and not parked:
                    check_http_fault(fault, control["events"])
                if fault and not args.baseline:
                    require(
                        control["events"]
                        and "error" in result
                        and table is None
                        and not result["transferred_bytes"]
                        and result["boxed_elements"] == 0,
                        "fault missing or partial IPC returned",
                    )
                if parked:
                    held = [e["connection"] for e in events if "held" in e]
                    closed = [
                        e["connection"]
                        for e in events
                        if e.get("closure") in ("eof", "reset")
                    ]
                    require(
                        len(set(held)) == expected == len(held)
                        and Counter(held) == Counter(closed),
                        "each parked connection must close exactly once",
                    )
                    require(
                        result["fetch_restored"] and result["fetch_aborted"],
                        "fetch cleanup missing",
                    )
                    if fatal:
                        require(
                            result.get("unusable") and "synthetic" in result["error"],
                            "missing fatal terminal",
                        )
                    else:
                        require(
                            result["cancelled"] and not result["unusable"],
                            "wrong cancellation terminal",
                        )
                elif not args.baseline and fault:
                    reason = {
                        "changed-etag": "Object ETag changed",
                        "short-range": "Incomplete byte range",
                        "ignored-range": "Expected a byte range",
                        "expired-grant": "HTTP 403",
                    }[fault]
                    require(
                        reason in result["error"] and not result["cancelled"],
                        "wrong terminal reason",
                    )
                else:
                    require(table is not None, str(result))
                    require(
                        result["version"] == (10 if hosted else case["version"])
                        and result["provider"].endswith("::next::DeltaScan"),
                        "wrong table/provider",
                    )
                    if sql == WIDE:
                        require(
                            result["batches"] > 1
                            and table["n"].to_pylist() == list(range(1, 20001))
                            and all(
                                set(table[name].to_pylist())
                                == {"value_1".ljust(width, name)}
                                for name, width in PAYLOADS.items()
                            ),
                            "wide output mismatch",
                        )
                    elif sql == SMALL:
                        require(
                            table.to_pylist() == [{"n": 1048576 if hosted else 5}],
                            "count mismatch",
                        )
                    elif hosted:
                        require(
                            table.to_pylist() == [{"event_id": 20000000001}],
                            "S3 row mismatch",
                        )
                    else:
                        rows = [
                            [str(v) for v in row.values()] for row in table.to_pylist()
                        ]
                        require(
                            rows == case["expected_rows"], "independent oracle mismatch"
                        )
                    if not args.baseline:
                        sizes = result["transferred_bytes"]
                        require(
                            sum(sizes) == result["ipc_bytes"]
                            and all(sizes)
                            and result["sender_bytes_after_post"] == [0] * len(sizes),
                            "transfer mismatch",
                        )
                return result

            trial("aggregate-before", SIDE, SMALL)
            for i in range(3):
                trial(f"wide-{i + 1}", SIDE, WIDE)
            trial("aggregate-after", SIDE, SMALL)
            if args.baseline:
                for fault in ("changed-etag", "ignored-range"):
                    trial(fault, SIDE, fault=fault)
            else:
                for fault in (
                    "cancel-sidecar",
                    "cancel-data",
                    "changed-etag",
                    "short-range",
                    "ignored-range",
                    "expired-grant",
                ):
                    rejected = trial(fault, SIDE, fault=fault)
                    reopened = trial(f"reopen-after-{fault}", OTHER)
                    require(
                        reopened["worker_generation"] == rejected["worker_generation"],
                        "worker replaced on recoverable fault",
                    )
                for signal in ("error", "unhandledrejection"):
                    rejected = trial(signal, SIDE, fault=signal)
                    reopened = trial(f"replace-after-{signal}", OTHER)
                    require(
                        reopened["worker_generation"]
                        == rejected["worker_generation"] + 1,
                        "unusable worker was not replaced",
                    )
                if args.hosted:
                    from shipping import FIXTURE, LOOKUP, s3_discovery

                    url, logs, discovery = s3_discovery(page)
                    out.write(
                        json.dumps(dict(**identity, case="s3-discovery", **discovery))
                        + "\n"
                    )
                    checksums = {
                        path.removeprefix("table/"): sha
                        for sha, path in (
                            line.split()
                            for line in (FIXTURE / "s3-perf-object-sha256.txt")
                            .read_text()
                            .splitlines()
                        )
                    }
                    lookup = trial(
                        "anonymous-s3-lookup", SIDE, LOOKUP, hosted=(url, logs)
                    )
                    fetched = {
                        r["url"].removeprefix(url): r["sha256"]
                        for r in lookup["remote"]
                        if "sha256" in r
                    }
                    require(
                        fetched
                        == {
                            k: v
                            for k, v in checksums.items()
                            if k.startswith("_delta_log/")
                        },
                        "fetched S3 logs differ from pinned inventory",
                    )
                    data = [
                        r
                        for r in lookup["remote"]
                        if r["method"] == "GET" and "/_delta_log/" not in r["url"]
                    ]
                    require(
                        data
                        and all(
                            r["status"] == 206 and r["range"] and r["etag"]
                            for r in data
                        ),
                        "no verified CORS data ranges",
                    )
            browser.close()
    http.shutdown()


if __name__ == "__main__":
    main()
