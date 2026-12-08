# /// script
# requires-python = ">=3.11"
# dependencies = ["numpy==2.2.6", "pyarrow==22.0.0", "playwright==1.57.0", "aiohttp==3.13.2"]
# ///
"""Run the installed client against the pinned #173 scan-l corpus on local HTTPS."""

import argparse
import asyncio
import hashlib
import json
import runpy
import ssl
import subprocess
import tarfile
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from aiohttp import web
from playwright.async_api import async_playwright

HERE = Path(__file__).resolve().parent
TARBALL = "e9e853847891f69d50ffbc128eb449a7920af29adc956406b01692f6261bbe37"
PACKAGE_COMMIT = "1a48a19fe25a09236d1c79864ad0b7370b837e61"
SCALE = "9169a48e73da664399395e80203146db5543fba2"
DEADLINE = 5


def sha(data):
    return hashlib.sha256(data).hexdigest()


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def prepare(tarball, out):
    if not __debug__:
        raise RuntimeError("qualification requires Python assertions")
    assert sha(tarball.read_bytes()) == TARBALL, "incorrect tarball"
    out.mkdir(parents=True, exist_ok=False)
    (out / "package.json").write_text('{"private":true}')
    subprocess.run(
        [
            "npm",
            "install",
            "--offline",
            "--ignore-scripts",
            "--no-audit",
            "--no-fund",
            str(tarball),
        ],
        cwd=out,
        check=True,
    )
    sdk = out / "node_modules/@axon/browser-engine"
    with tarfile.open(tarball) as archive:
        for member in archive.getmembers():
            if member.isfile():
                assert (
                    sdk / Path(member.name).relative_to("package")
                ).read_bytes() == archive.extractfile(member).read()
    manifest = json.loads((sdk / "asset-manifest.json").read_text())
    assert manifest["source"]["commit"] == PACKAGE_COMMIT
    files = {"index.js": "sdk", "asset-manifest.json": "manifest"}
    for role, asset in manifest["assets"].items():
        assert sha((sdk / asset["path"]).read_bytes()) == asset["sha256"]
        files[asset["path"]] = role
    scale_dir = out / "poc/roeap-browser/scale"
    scale_dir.mkdir(parents=True)
    for file in ["generate.py", "fixtures.lock.json", "evidence/deterministic.json"]:
        data = subprocess.check_output(
            ["git", "show", f"{SCALE}:poc/roeap-browser/scale/{file}"], cwd=HERE
        )
        (scale_dir / Path(file).name).write_bytes(data)
    generator = runpy.run_path(str(scale_dir / "generate.py"))
    lock = json.loads((scale_dir / "fixtures.lock.json").read_text())
    assert (
        generator["build"]("scan-l", generator["TABLES"]["scan-l"], out) == lock["tables"]["scan-l"]
    )
    fixture = json.loads((out / "scan-l/fixture-manifest.json").read_text())
    table = out / "scan-l/table"
    for obj in fixture["objects"]:
        assert sha((table / obj["relative_path"]).read_bytes()) == obj["sha256"]
    assert (
        sha((out / "scan-l/fixture-manifest.json").read_bytes())
        == lock["tables"]["scan-l"]["manifest_sha256"]
    )
    live = generator["replay"](table, 2)
    descriptor = dict(
        table_uri="s3://scale/scan-l",
        snapshot_version=2,
        active_files=[
            dict(
                path=p,
                size_bytes=(table / p).stat().st_size,
                stats=json.dumps(s),
                partition_values={},
            )
            for p, s in sorted(live.items())
        ],
    )
    deterministic = json.loads((scale_dir / "deterministic.json").read_text())
    save(
        out / "inputs.json",
        dict(
            tarball_sha256=TARBALL,
            source=PACKAGE_COMMIT,
            scale=SCALE,
            recovery_control="f3c45829c5226b747fdc35c9144d3eb69a40a275",
            runner_sha256=sha(Path(__file__).read_bytes()),
            client_sha256=sha((HERE / "client.js").read_bytes()),
            parameters=[],
            parameter_field="omitted",
            object_url_template="{origin}/table/{path}",
            host_replay_files=[
                "_delta_log/00000000000000000001.checkpoint.parquet",
                "_delta_log/00000000000000000002.json",
            ],
            objects=fixture["objects"],
            fixture_manifest_sha256=lock["tables"]["scan-l"]["manifest_sha256"],
            descriptor=descriptor,
            assets={
                role: dict(path=f, sha256=sha((sdk / f).read_bytes())) for f, role in files.items()
            },
            queries={k: fixture["queries"][k] for k in ("sel", "full")},
            candidate=deterministic["engines"]["r165"],
            candidate_groups={
                k: deterministic["groups"][f"r165|scan-l|{k}|full|open"] for k in ("sel", "full")
            },
        ),
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-keyout",
            str(out / "key.pem"),
            "-out",
            str(out / "cert.pem"),
        ],
        check=True,
        stderr=subprocess.DEVNULL,
    )
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(out / "cert.pem", out / "key.pem")
    return sdk, files, fixture, descriptor, tls


async def trial(browser_type, case, out, sdk, files, fixture, descriptor, tls):
    directory = out / f"{browser_type.name}-{case}"
    directory.mkdir()
    trace, worker_events, errors = [], [], []
    held, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
    phase = "setup"
    receipt = {
        "browser": browser_type.name,
        "case": case,
        "failures": [],
        "utc": datetime.now(timezone.utc).isoformat(),
    }

    timeline = []
    started = time.monotonic()

    def mark(event):
        timeline.append([event, round((time.monotonic() - started) * 1000, 2)])

    def check(condition, reason):
        if not condition:
            receipt["failures"].append(reason)

    objects = {o["relative_path"]: o for o in fixture["objects"]}

    async def serve(req):
        path = req.path
        if path == "/":
            return web.Response(
                text='<script type="module" src="/client.js"></script>',
                content_type="text/html",
            )
        if path == "/favicon.ico":
            return web.Response(status=204)
        if path == "/client.js":
            return web.Response(
                body=(HERE / "client.js").read_bytes(), content_type="text/javascript"
            )
        if path.startswith("/sdk/") and path[5:] in files:
            file = sdk / path[5:]
            body = file.read_bytes()
            trace.append(
                dict(
                    phase=phase,
                    asset=files[path[5:]],
                    sha256=sha(body),
                    bytes=len(body),
                )
            )
            mime = {
                ".js": "text/javascript",
                ".wasm": "application/wasm",
                ".json": "application/json",
            }
            return web.Response(
                body=body,
                content_type=mime[file.suffix],
                headers={"Cache-Control": "no-store"},
            )
        relative = path.removeprefix("/table/")
        row = dict(
            phase=phase,
            method=req.method,
            path=relative,
            range=req.headers.get("Range"),
            status=None,
            bytes=0,
        )
        trace.append(row)
        if relative not in objects:
            row["status"] = 404
            return web.Response(status=404, body=b"")
        size = objects[relative]["size_bytes"]
        start, end = 0, size - 1
        headers = {
            "Cache-Control": "no-store",
            "Accept-Ranges": "bytes",
            "ETag": '"' + objects[relative]["sha256"] + '"',
        }
        status = 200
        if row["range"]:
            start, end = map(int, row["range"].removeprefix("bytes=").split("-"))
            assert 0 <= start <= end < size, row
            headers["Content-Range"] = f"bytes {start}-{end}/{size}"
            status = 206
        # Match one specific GET in the successful cold full-scan trace.
        footer = start == size - 8 and end == size - 1
        column = row["range"] == "bytes=328120-1438057"  # Row group 0, payload column.
        parked = (
            case.startswith("cancel-")
            and phase == "query"
            and req.method == "GET"
            and relative == "data/part-00001.parquet"
            and not held.is_set()
            and (footer if "footer" in case else column)
        )
        with (out / "scan-l/table" / relative).open("rb") as source:
            source.seek(start)
            payload = source.read(end - start + 1) if req.method == "GET" else b""
        response = web.StreamResponse(status=status, headers=headers)
        response.content_length = end - start + 1
        try:
            if parked:
                if case == "cancel-column-body":
                    await response.prepare(req)
                    await response.write(payload[:1])
                    row.update(status=status, bytes=1, contentRange=headers["Content-Range"])
                    payload = payload[1:]
                row["held"] = True
                row["bytesAtHold"] = row["bytes"]
                row["statusAtHold"] = row["status"]
                mark("held")
                held.set()
                while not release.is_set() and req.transport and not req.transport.is_closing():
                    await asyncio.sleep(0.005)
                if not req.transport or req.transport.is_closing():
                    mark("held-peer-closed")
                    row["peerClosed"] = True
                    return response
            if not response.prepared:
                await response.prepare(req)
                row["status"] = status
                row["contentRange"] = headers.get("Content-Range")
            await response.write(payload)
            row["bytes"] += len(payload)
            await response.write_eof()
        except ConnectionResetError:
            row["peerClosed"] = True
        finally:
            if parked:
                mark("held-handler-finished")
                finished.set()
        return response

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", serve)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0, ssl_context=tls).start()
    origin = f"https://127.0.0.1:{runner.addresses[0][1]}"
    browser = None
    try:
        browser = await browser_type.launch()
        receipt["version"] = browser.version
        receipt["origin"] = origin
        page = await browser.new_page(ignore_https_errors=True)

        def worker_started(worker):
            entry = {
                "url": worker.url.removeprefix(origin),
                "phase": phase,
                "id": len(worker_events) + 1,
            }
            mark("worker-started:" + entry["url"])
            worker_events.append(entry)

            def closed(_):
                entry.update(closedDuring=phase)
                mark("worker-closed:" + str(entry["id"]))

            worker.on("close", closed)

        def request_seen(request):
            if not request.url.startswith(origin + "/"):
                errors.append("external request " + request.url)

        page.context.on("request", request_seen)
        page.on("worker", worker_started)
        page.on("pageerror", lambda error: errors.append(str(error)))
        await page.goto(origin)
        await page.wait_for_function("!!window.proof")
        snapshot = {
            **descriptor,
            "active_files": [
                {**f, "url": origin + "/table/" + f["path"]} for f in descriptor["active_files"]
            ],
        }
        phase = "open"
        receipt["opened"] = await asyncio.wait_for(
            page.evaluate("d => proof.open(d)", snapshot), 30
        )
        check(
            receipt["opened"] == {"request_id": "open", "name": "fixture"},
            "open acknowledgement",
        )

        async def query(key, id):
            q = fixture["queries"][key]
            request = dict(
                sql=q["sql"],
                table_uri=snapshot["table_uri"],
                snapshot_version=q["version"],
                preferred_target="browser_wasm",
            )
            result = await page.evaluate(
                "args => proof.query(args)", {"request": request, "id": id}
            )
            if "ipc" in result:
                ipc = result["ipc"]
                body = bytes(ipc.pop("bytes"))
                ipc["sha256"] = sha(body)
                (directory / f"{id}.arrow").write_bytes(body)
                table = pa.ipc.open_stream(body).read_all()
                ipc.update(
                    columns=table.column_names,
                    schema=str(table.schema),
                    rows=[list(r.values()) for r in table.to_pylist()],
                )
                check(
                    result["request_id"] == id
                    and result["response"]["executed_on"] == "browser_wasm"
                    and result["fallbackReason"] is None,
                    f"{id} local execution",
                )
                check(
                    ipc["format"] == "stream"
                    and ipc["byteLength"] == len(body)
                    and result["rowLimit"]["complete"],
                    f"{id} complete Arrow stream",
                )
                check(
                    ipc["schema"]
                    == "n: int64 not null\nsid: int64\nsb: int64\nsv: int64\nsp: int64",
                    f"{id} Arrow schema",
                )
                check(
                    ipc["columns"] == q["expected_columns"] and ipc["rows"] == q["expected_rows"],
                    f"{id} pyarrow oracle",
                )
            return result

        phase = "query"
        if case in ("sel", "full"):
            receipt["query"] = await asyncio.wait_for(query(case, "scan"), 30)
            check("ipc" in receipt["query"], "query returned no IPC")
        else:
            task = asyncio.create_task(query("full", "scan"))
            try:
                await asyncio.wait_for(held.wait(), 10)
                mark("cancel-called")
                start = time.monotonic()
                async with asyncio.timeout(DEADLINE):
                    await page.evaluate("proof.cancel()")
                    receipt["query"] = await asyncio.shield(task)
                mark("query-settled")
                receipt["cancelMs"] = round(1000 * (time.monotonic() - start), 1)
                check(
                    receipt["cancelMs"] < DEADLINE * 1000,
                    "settlement exceeded deadline",
                )
                # #171 allowed four seconds after settlement to observe the parked connection closing.
                try:
                    await asyncio.wait_for(finished.wait(), 4)
                except TimeoutError:
                    pass
                receipt["peerClosedWithin4s"] = any(
                    t.get("held") and t.get("peerClosed") for t in trace
                )
                check(
                    receipt["peerClosedWithin4s"],
                    "parked GET still connected four seconds after cancellation",
                )
                mark("closure-check")
                if case == "cancel-footer-watchdog":
                    await asyncio.sleep(max(0, 7 - (time.monotonic() - start)))
                err = receipt["query"].get("error", {})
                check(
                    err.get("requestId") == "scan"
                    and err.get("name") == "AxonWorkerError"
                    and err.get("queryError", {}).get("code") == "execution_failed"
                    and err.get("queryError", {}).get("target") == "browser_wasm"
                    and not err.get("queryError", {}).get("fallback_reason")
                    and "cancel" in err["message"].lower()
                    and "ipc" not in receipt["query"],
                    "correlated cancellation with zero IPC",
                )
            except TimeoutError:
                check(False, "query GET or cancellation settlement timed out")
            finally:
                receipt["peerClosedBeforeRelease"] = any(
                    t.get("held") and t.get("peerClosed") for t in trace
                )
                mark("barrier-released")
                phase = "release"
                release.set()
            if held.is_set():
                await asyncio.wait_for(finished.wait(), 5)
            if "query" not in receipt:
                receipt["query"] = await asyncio.wait_for(task, 30)
            receipt["released"] = release.is_set()
            mark("followup-called")
            phase = "followup"
            receipt["followup"] = await asyncio.wait_for(query("sel", "after-cancel"), 30)
            mark("followup-settled")
            check("ipc" in receipt["followup"], "same-table follow-up returned no IPC")
            if "error" in receipt["followup"]:
                phase = "retry"
                receipt["retry"] = await asyncio.wait_for(query("sel", "after-invalidation"), 30)
        events = await page.evaluate("proof.observe()")
        save(directory / "events.json", events)
        receipt["coordinators"] = events["coordinators"]
        receipt["signals"] = [
            e
            for e in events["events"]
            if "fallback" in e
            or "cancellation" in e
            or "terminal_error" in e
            or ("progress" in e and e["progress"]["context"]["phase"] == "instantiate")
        ]
        check(
            [
                e["progress"]["context"]["request_id"]
                for e in receipt["signals"]
                if "progress" in e and e["progress"]["stage"] == "started"
            ]
            == ["open"],
            "unexpected instantiation",
        )
        receipt["cancelledIpcChunks"] = (
            sum(e.get("arrow_ipc_chunk", {}).get("request_id") == "scan" for e in events["events"])
            if case.startswith("cancel-")
            else None
        )
        check(not any("fallback" in e for e in events["events"]), "fallback")
        if case.startswith("cancel-"):
            check(
                any(
                    e.get("cancellation", {}).get("context", {}).get("request_id") == "scan"
                    for e in events["events"]
                ),
                "cancellation event",
            )
            check(
                receipt["cancelledIpcChunks"] == 0,
                "cancelled IPC chunk",
            )
        roles = [t["asset"] for t in trace if "asset" in t]
        check(
            all(role in roles for role in ("manifest", "sdk", "coordinator", "child", "wasm")),
            "missing loaded runtime",
        )
        check(
            roles.count("coordinator")
            == roles.count("child")
            == roles.count("wasm")
            == events["coordinators"]
            == 1,
            "worker reload or restart",
        )
        for t in trace:
            if "asset" in t:
                asset_path = next(p for p, r in files.items() if r == t["asset"])
                check(
                    t["sha256"] == sha((sdk / asset_path).read_bytes()),
                    "served asset hash mismatch",
                )
        data = [t for t in trace if t.get("path", "").startswith("data/")]
        check(
            all(t["path"] in {f["path"] for f in snapshot["active_files"]} for t in data),
            "read outside pinned snapshot",
        )
        check(
            any(t["phase"] == "query" and t["method"] == "GET" for t in data),
            "no query-phase data GET",
        )
    except Exception as exc:
        receipt["failures"].append(repr(exc))
    finally:
        release.set()
        receipt.update(workers=worker_events, pageErrors=errors, timeline=timeline)
        check(not errors, "page errors")
        phase = "teardown"
        if browser:
            await browser.close()
        await runner.cleanup()
        save(directory / "traffic.json", trace)
        save(directory / "receipt.json", receipt)
    print(browser_type.name, case, receipt["failures"] or "pass", flush=True)
    return not receipt["failures"]


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tarball", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument(
        "--browser",
        nargs="+",
        choices=["chromium", "firefox", "webkit"],
        default=["chromium", "firefox", "webkit"],
    )
    args = parser.parse_args()
    out = args.out.resolve()
    inputs = prepare(args.tarball.resolve(), out)
    async with async_playwright() as pw:
        verdicts = [
            await trial(getattr(pw, name), case, out, *inputs)
            for name in args.browser
            for case in (
                "sel",
                "full",
                "cancel-footer",
                "cancel-column",
                "cancel-column-body",
                "cancel-footer-watchdog",
            )
        ]
    return int(not all(verdicts))


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
