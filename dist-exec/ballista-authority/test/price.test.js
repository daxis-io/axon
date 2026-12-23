import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { fixture } from "./harness.js";

const R2 = "https://developers.cloudflare.com/r2/pricing/";
const WORKERS = "https://developers.cloudflare.com/workers/platform/pricing/";
const DO = "https://developers.cloudflare.com/durable-objects/platform/pricing/";
const CONTAINERS = "https://developers.cloudflare.com/containers/platform/pricing/";
const CHECKED = "2026-12-23"; // UTC verification date.

test("priced job envelope fits the fixed reservation", async (t) => {
  const profile = async (name) => JSON.parse(await readFile(new URL(`../config/wrangler.${name}.example.json`, import.meta.url), "utf8"));
  const [gateProfile, scanProfile] = await Promise.all([profile("gate"), profile("scan")]);
  const gateCpu = gateProfile.limits.cpu_ms;
  const scanCpu = scanProfile.limits.cpu_ms;
  const gets = Number(scanProfile.vars.MAX_TABLE_GETS_PER_SCAN);
  const checks = Number(scanProfile.vars.MAX_STOP_CHECKS_PER_SCAN);
  assert.deepEqual([gateCpu, scanCpu, gets, checks, Number(scanProfile.vars.STOP_CHECK_INTERVAL_MS)],
    [1000, 30_000, 256, 16, 10_000]);
  assert.ok(gateProfile.compatibility_date >= "2026-11-17");
  const f = await fixture(t);
  const { ceiling, duration, tail, debits, MAX_PART_BYTES, MAX_PARTS, SCAN_BYTES, HARD_STOP_MS, POLL_MS, RUNNER_INSTANCE } =
    await f.call("control", "priceLimits");
  assert.equal(RUNNER_INSTANCE, "standard-1");
  const { scan, metadata, upload } = debits;
  const lifetime = (duration + tail) / 1000;
  const stopChecks = scan * checks;
  const gateRequests = scan + metadata + upload;
  const controlRequests = 32;
  const gateCalls = gateRequests + stopChecks + controlRequests;
  const workers = gateCalls + scan;
  const runnerTicks = Math.ceil((duration + HARD_STOP_MS) / POLL_MS);
  const reconcileTicks = Math.ceil((duration + tail) / POLL_MS);
  const authority = gateRequests + 2 * upload + stopChecks + controlRequests + 2 * runnerTicks + 4 * reconcileTicks;

  // Charge every unit at the public marginal rate, before any included usage.
  const prices = [
    ["R2 reads", scan * gets + upload, 0.36 / 1e6, R2, CHECKED],
    ["R2 writes and metadata lists", upload + metadata, 4.50 / 1e6, R2, CHECKED],
    ["R2 retention GB-month", MAX_PARTS * MAX_PART_BYTES / 1e9, 0.0185, R2, CHECKED],
    ["Worker requests", workers, 0.30 / 1e6, WORKERS, CHECKED],
    ["Scan CPU milliseconds", scan * scanCpu, 0.02 / 1e6, WORKERS, CHECKED],
    ["Gate CPU milliseconds", gateCalls * gateCpu, 0.02 / 1e6, WORKERS, CHECKED],
    ["Authority requests", authority, 0.15 / 1e6, DO, CHECKED],
    ["Authority, Runner and reconciler GB-seconds", lifetime * 0.128 * 3, 12.50 / 1e6, DO, CHECKED],
    ["Authority SQLite rows read", authority * 16, 0.001 / 1e6, DO, CHECKED],
    ["Authority SQLite rows written", (gateRequests + upload + controlRequests + runnerTicks + reconcileTicks) * 4, 1.00 / 1e6, DO, CHECKED],
    ["Authority SQLite GB-month", 1024 ** 2 / 1e9, 0.20, DO, CHECKED],
    ["Container vCPU-seconds", lifetime * 0.5, 0.000020, CONTAINERS, CHECKED],
    ["Container GiB-seconds", lifetime * 4, 0.0000025, CONTAINERS, CHECKED],
    ["Container disk GB-seconds", lifetime * 8, 0.00000007, CONTAINERS, CHECKED],
    ["Container egress GB", (scan * SCAN_BYTES + upload * MAX_PART_BYTES + 2 * 1024 ** 2) / 1e9, 0.05, CONTAINERS, CHECKED],
  ];
  assert.deepEqual(prices.map(([name]) => name), [
    "R2 reads", "R2 writes and metadata lists", "R2 retention GB-month", "Worker requests", "Scan CPU milliseconds", "Gate CPU milliseconds",
    "Authority requests", "Authority, Runner and reconciler GB-seconds", "Authority SQLite rows read", "Authority SQLite rows written",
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
  assert.equal(ceiling, 500_000);
  assert.ok(required <= ceiling, `raise the ${ceiling} micro-dollar ceiling to at least ${required}`);
});
