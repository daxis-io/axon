import assert from "node:assert/strict";
import { test } from "node:test";
import { fixture } from "./harness.js";

const R2 = "https://developers.cloudflare.com/r2/pricing/";
const WORKERS = "https://developers.cloudflare.com/workers/platform/pricing/";
const DO = "https://developers.cloudflare.com/durable-objects/platform/pricing/";
const CONTAINERS = "https://developers.cloudflare.com/containers/platform/pricing/";
const CHECKED = "2026-12-23"; // UTC verification date.

test("priced job envelope fits the fixed reservation", async (t) => {
  const f = await fixture(t);
  const { ceiling, duration, tail, debits, MAX_PART_BYTES, MAX_PARTS, SCAN_BYTES } =
    await f.call("control", "priceLimits");
  const { scan, metadata, upload } = debits;
  const lifetime = (duration + tail) / 1000;
  const stopChecks = scan * (256 + 4);
  const gateRequests = scan + metadata + upload;
  const controlRequests = 32;
  const workers = gateRequests + scan + stopChecks + controlRequests;
  const authority = gateRequests + 2 * upload + stopChecks + controlRequests;

  // Charge every unit at the public marginal rate, before any included usage.
  const prices = [
    ["R2 reads", scan * 256 + upload, 0.36 / 1e6, R2, CHECKED],
    ["R2 writes and metadata lists", upload + metadata, 4.50 / 1e6, R2, CHECKED],
    ["R2 retention GB-month", MAX_PARTS * MAX_PART_BYTES / 1e9, 0.0185, R2, CHECKED],
    ["Worker requests", workers, 0.30 / 1e6, WORKERS, CHECKED],
    ["Worker CPU milliseconds", workers * 30_000, 0.02 / 1e6, WORKERS, CHECKED],
    ["Authority requests", authority, 0.15 / 1e6, DO, CHECKED],
    ["Authority and Runner GB-seconds", lifetime * 0.128 * 2, 12.50 / 1e6, DO, CHECKED],
    ["Authority SQLite rows read", authority * 16, 0.001 / 1e6, DO, CHECKED],
    ["Authority SQLite rows written", (gateRequests + upload + controlRequests) * 4, 1.00 / 1e6, DO, CHECKED],
    ["Authority SQLite GB-month", 1024 ** 2 / 1e9, 0.20, DO, CHECKED],
    ["Container vCPU-seconds", lifetime * 0.5, 0.000020, CONTAINERS, CHECKED],
    ["Container GiB-seconds", lifetime * 4, 0.0000025, CONTAINERS, CHECKED],
    ["Container disk GB-seconds", lifetime * 8, 0.00000007, CONTAINERS, CHECKED],
    ["Container egress GB", (scan * SCAN_BYTES + upload * MAX_PART_BYTES + 2 * 1024 ** 2) / 1e9, 0.05, CONTAINERS, CHECKED],
  ];
  assert.deepEqual(prices.map(([name]) => name), [
    "R2 reads", "R2 writes and metadata lists", "R2 retention GB-month", "Worker requests", "Worker CPU milliseconds",
    "Authority requests", "Authority and Runner GB-seconds", "Authority SQLite rows read", "Authority SQLite rows written",
    "Authority SQLite GB-month", "Container vCPU-seconds", "Container GiB-seconds", "Container disk GB-seconds",
    "Container egress GB",
  ]);
  let dollars = 0;
  for (const [name, units, rate, source, date] of prices) {
    assert.ok(Number.isFinite(rate) && rate > 0, `missing unit price for ${name}`);
    assert.match(source, /^https:\/\/developers\.cloudflare\.com\//);
    assert.match(date, /^\d{4}-\d{2}-\d{2}$/);
    dollars += units * rate;
    t.diagnostic(`${name}: ${units} × ${rate} = $${(units * rate).toFixed(9)} (${source}, ${date})`);
  }
  const required = Math.ceil(dollars * 1e6);
  t.diagnostic(`required: ${required} micro-dollars, reserved: ${ceiling}`);
  assert.ok(required <= ceiling, `raise the ${ceiling} micro-dollar ceiling to at least ${required}`);
});
