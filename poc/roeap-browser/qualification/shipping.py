# /// script
# requires-python = ">=3.11"
# dependencies = ["playwright==1.57.0"]
# ///
"""Read the deployed Axon sample and connect to its public S3 fixture in a fresh browser profile."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import expect, sync_playwright

ROOT = Path(__file__).resolve().parents[3]
FIXTURE = ROOT / "apps/axon-web/public/fixtures/s3-perf"
ORIGIN = "https://axon.daxistech.io"
BUCKET = "axon-public-s3-fixture-452456948477"
S3 = f"https://{BUCKET}.s3.us-east-2.amazonaws.com/"
PREFIX = "fixtures/s3-browser-perf/table/"
SAMPLE = (
    "SELECT category, COUNT(*) AS rows, SUM(value) AS total_value FROM events "
    "GROUP BY category ORDER BY category"
)
LOOKUP = "SELECT event_id FROM fixture WHERE event_id = 20000000001"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def s3_discovery(page):
    manifest = (FIXTURE / "s3-perf-fixture-manifest.json").read_bytes()
    expected = {
        obj["relative_path"]: obj["size_bytes"]
        for obj in json.loads(manifest)["objects"]
    }
    url = S3 + "?list-type=2&prefix=" + PREFIX + "_delta_log/"
    listing = page.evaluate(
        """async url => {
      const response = await fetch(url, {credentials:"omit"});
      if (!response.ok) throw Error("S3 LIST " + response.status);
      const xml = new DOMParser().parseFromString(await response.text(), "application/xml");
      if (xml.querySelector("IsTruncated")?.textContent !== "false") throw Error("incomplete LIST");
      return [...xml.querySelectorAll("Contents")].map(obj => {
        const text = key => obj.querySelector(key).textContent;
        return {key:text("Key"), size:Number(text("Size")), etag:text("ETag")};
      });
    }""",
        url,
    )
    actual = {row["key"].removeprefix(PREFIX): row["size"] for row in listing}
    if actual != expected:
        raise ValueError("S3 listing differs from pinned fixture")
    return (
        S3 + PREFIX,
        [{"path": k, "size": v} for k, v in actual.items()],
        {
            "origin": page.url,
            "list_url": url,
            "listed": listing,
            "fixture_manifest_sha256": digest(manifest),
        },
    )


def run_query(page, sql):
    page.locator(".code-input").fill(sql)
    page.locator(".btn.primary", has_text="Run").click()
    meta = page.locator(".res-meta")
    expect(meta).to_contain_text(
        re.compile("browser · wasm|failed", re.IGNORECASE), timeout=90000
    )
    if "failed" in meta.inner_text().lower():
        raise ValueError("production query failed")
    return page.locator("table.grid tbody tr").all_inner_texts()


def connect_s3(page):
    page.get_by_role("button", name="Connect", exact=True).click()
    dialog = page.get_by_role("dialog", name="Connect a Delta source")
    dialog.locator(".cc-source-row", has_text="Object storage").click()
    dialog.get_by_role("button", name=re.compile("Continue")).click()
    dialog = page.get_by_role("dialog", name="Connect to object storage")
    dialog.get_by_role("button", name=re.compile("AWS S3")).click()
    dialog.locator(".cc-input.mono.has-prefix").fill(BUCKET + "/" + PREFIX.rstrip("/"))
    dialog.locator("select.cc-select").select_option("us-east-2")
    dialog.get_by_role("button", name="Test connection").click()
    expect(dialog).to_contain_text(
        re.compile("source check passed", re.IGNORECASE), timeout=60000
    )
    dialog.get_by_role("button", name=re.compile("Discover tables")).click()
    review = page.get_by_role("dialog", name="Review & name catalog")
    review.get_by_label("Use recommended organization").uncheck()
    review.get_by_label("Catalog alias").fill("public-s3-proof")
    review.get_by_role("button", name=re.compile("Connect catalog")).click()
    pill = page.locator(".conn-pill")
    expect(pill).to_contain_text("public-s3-proof")
    if "table" not in page.locator(".queryref-bar").inner_text():
        pill.click()
        panel = page.get_by_role("dialog", name="Connected catalogs")
        activate = panel.get_by_role(
            "button", name="Activate public-s3-proof default table"
        )
        if not activate.is_visible():
            panel.get_by_role("button", name="Expand public-s3-proof").click()
        activate.click()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument(
        "--browser",
        nargs="+",
        choices=["chromium", "firefox", "webkit", "webkit-ephemeral"],
        default=["chromium", "firefox", "webkit"],
    )
    args = parser.parse_args()
    failed = False
    with sync_playwright() as pw, args.out.open("x") as out:
        for name in args.browser:
            if name == "webkit":
                context = pw.webkit.launch_persistent_context("")
                page = context.new_page()
            else:
                engine = "webkit" if name == "webkit-ephemeral" else name
                context = getattr(pw, engine).launch().new_context()
                page = context.new_page()
            seen = []
            page.context.on(
                "response", lambda response, seen=seen: seen.append(response)
            )
            record = {
                "browser": name,
                "browser_version": context.browser.version if context.browser else None,
                "profile": "fresh persistent"
                if name == "webkit"
                else "fresh ephemeral",
                "origin": ORIGIN,
            }
            record["user_agent"] = page.evaluate("() => navigator.userAgent")
            try:
                page.goto(ORIGIN, wait_until="domcontentloaded")
                record["sample_sql"] = SAMPLE
                rows = run_query(page, SAMPLE)
                record["sample_rows"] = rows
                if [row.split()[-3:] for row in rows] != [
                    ["B", "2", "150"],
                    ["D", "2", "190"],
                ]:
                    raise ValueError(f"wrong sample rows {rows}")
                connect_s3(page)
                record["s3_sql"] = LOOKUP.replace("fixture", '"table"')
                rows = run_query(page, record["s3_sql"])
                record["s3_rows"] = rows
                if (
                    len(rows) != 1
                    or rows[0].split()[-1].replace(",", "") != "20000000001"
                ):
                    raise ValueError(f"wrong S3 rows {rows}")
            except (PlaywrightError, ValueError, AssertionError) as exc:
                record["error"] = str(exc)[:1800]
                record["page_text"] = page.locator("body").inner_text()[-2000:]
                failed = True
            # Some browsers omit dedicated worker requests from Playwright events.
            assets, data = {}, []
            for response in seen:
                url = response.url
                if url.startswith(S3):
                    data.append(
                        {
                            "url": url,
                            "status": response.status,
                            "method": response.request.method,
                            "range": response.headers.get("content-range"),
                        }
                    )
                if url in assets or not url.startswith(ORIGIN + "/assets/"):
                    continue
                if not url.endswith((".js", ".wasm")):
                    continue
                try:
                    body = response.body()
                    assets[url] = {
                        "bytes": len(body),
                        "sha256": digest(body),
                        "source": "observed response",
                    }
                except PlaywrightError:
                    fetched = page.request.get(url)
                    if not fetched.ok or fetched.url != url:
                        raise ValueError(f"could not refetch observed asset {url}")
                    body = fetched.body()
                    assets[url] = {
                        "bytes": len(body),
                        "sha256": digest(body),
                        "source": "refetched observed URL",
                        "observed_etag": response.headers.get("etag"),
                        "refetched_etag": fetched.headers.get("etag"),
                    }
                    fetched.dispose()
            record.update(
                assets=assets,
                s3_network=data,
                build_manifest=page.request.get(
                    ORIGIN + "/axon-runtime-build.json"
                ).json(),
            )
            out.write(json.dumps(record, separators=(",", ":")) + "\n")
            out.flush()
            print(name, record.get("error", "passed"), flush=True)
            browser = context.browser
            context.close()
            if browser:
                browser.close()
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
