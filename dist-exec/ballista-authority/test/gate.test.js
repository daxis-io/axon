import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import { test } from "node:test";
import { NOW, OWNER, START, STOP, bind, deny, fixture, open, submit } from "./harness.js";

const scanPath = "/v1/scan-stream";
const root = "r2://fake/scan-output";
const stopUrl = "https://stop.internal/v1/status";
const folder = "tiny/fact/_delta_log/";
const key = folder + "0001.json";
const payload = Buffer.from('{"number":18446744073709551615}\n');
const part = Uint8Array.of(1, 2, 3);
const sha256 = createHash("sha256").update(part).digest("hex");
const objectRoute = (key) => "/v1/metadata/object?key=" + encodeURIComponent(key);
const listRoute = (prefix) => "/v1/metadata/list?prefix=" + encodeURIComponent(prefix);
const message = (reply) => JSON.parse(Buffer.from(reply.body, "base64").toString());

async function setup(t, { start = true, bound = true, limits } = {}) {
  const f = await fixture(t);
  let a;
  if (start) {
    await open(f);
    a = await submit(f, limits ? { limits } : {});
    if (bound) await bind(f, a);
  }
  const ctl = (...args) => f.call("control", ...args);
  const headers = a ? { "x-axon-job": a.job, "x-axon-attempt": a.token, "x-axon-boot": a.boot } : {};
  const gate = (path, method, body, extra = {}) => f.call("gate", path, method, { ...headers, ...extra }, body);
  const calls = () => ctl("calls");
  let previousScans = 0;
  return {
    f, a, ctl, gate, calls,
    scan: (bytes = payload, extra) => gate(scanPath, "POST", bytes, extra),
    metadata: (path = objectRoute(key), extra) => gate(path, "GET", undefined, extra),
    upload: (n = 0, bytes = part) => gate("/v1/parts/" + n, "PUT", bytes, { "x-axon-sha256": sha256 }),
    stopStatus: (url = stopUrl, method = "GET") => f.call("stopStatus", url, method),
    async waitFor(predicate) {
      for (let i = 0; i < 300; i++) {
        if (await predicate(await calls())) return;
        await delay(10);
      }
      assert.fail("fake service did not reach the expected phase");
    },
    async restart() {
      previousScans += (await calls()).scans.length;
      await f.kill();
      await f.start();
    },
    async account(expected = {}) {
      const { scans, puts, metadata } = await calls();
      const { jobs } = await f.snapshot();
      const counts = jobs.reduce((sum, job) => {
        const count = JSON.parse(job.counts);
        for (const kind of ["scan", "upload", "metadata"]) sum[kind] += count[kind] ?? 0;
        return sum;
      }, { scan: 0, upload: 0, metadata: 0 });
      const sends = { scan: scans.length + previousScans, upload: puts.length, metadata: metadata.length };
      assert.deepEqual(counts, { ...sends, ...expected });
    },
  };
}

test("gate and scan examples agree on the metadata bucket and prefix", () => {
  const gate = JSON.parse(readFileSync(new URL("../config/wrangler.gate.example.json", import.meta.url)));
  const scan = JSON.parse(readFileSync(new URL("../config/wrangler.scan.example.json", import.meta.url)));
  assert.equal(gate.vars.TABLE_URI_PREFIX, scan.vars.TABLE_URI_PREFIX);
  const metadata = gate.r2_buckets.find(({ binding }) => binding === "METADATA");
  assert.equal(metadata.bucket_name, new URL(gate.vars.TABLE_URI_PREFIX).host);
});

test("bind returns job limits and roots and refreshes only the authority time on retry", async (t) => {
  const limits = { metadata: 0, scan: 3, upload: 2 };
  const g = await setup(t, { bound: false, limits });
  const expected = {
    ok: true, now: NOW, deadline: NOW + START.duration, limits,
    roots: { fact: "s3://bench/tiny/fact/", dim: "s3://bench/tiny/dim/" },
  };
  const bindGuest = (extra) => g.gate("/v1/bind", "POST", undefined, extra);
  assert.deepEqual(message(await bindGuest()), expected);
  await g.f.call("loseNext", "bind");
  assert.equal((await bindGuest()).status, 502);
  await g.f.clock(NOW + 31_000);
  assert.deepEqual(message(await bindGuest()), { ...expected, now: NOW + 31_000 });
  const refused = await bindGuest({ "x-axon-boot": "other" });
  assert.equal(refused.status, 409);
  assert.deepEqual(message(refused), { error: "boot_conflict" });
  await g.f.clock(expected.deadline);
  assert.deepEqual(message(await bindGuest()), { error: "not_active" });
});

test("invalid table config prevents binding and spending", async (t) => {
  const g = await setup(t, { bound: false });
  const fact = "s3://bench/tiny/fact/";
  const eight = Object.fromEntries(Array.from({ length: 8 }, (_, i) => ["t" + i, "s3://bench/tiny/t" + i + "/"]));
  const invalid = [
    null, {}, [fact], { "": fact }, { ...eight, fact }, { fact, dim: 1 },
    { fact, alias: fact }, { fact, alias: "s3://bench/tiny/%66act/" },
    { fact, dim: fact + "dim/" }, { dim: fact + "dim/", fact },
    ...["s3://bench/tiny/", "s3://bench/tiny2/dim/", "s3://other/tiny/dim/", "r2://bench/tiny/dim/",
      "s3://user@bench/tiny/dim/", "s3://bench:80/tiny/dim/", "s3://bench/tiny/dim",
      "s3://bench/tiny//dim/", "s3://bench/tiny/../dim/", "s3://bench/tiny/%2e/",
      "s3://bench/tiny/a%2Fb/", "s3://bench/tiny/%5c/", "s3://bench/tiny/%3f/",
      "s3://bench/tiny/a#b/", "s3://bench/tiny/%FF/", "s3://bench/tiny/%/"].map((dim) => ({ fact, dim })),
  ];
  for (const TABLE_ROOTS of invalid) {
    await g.ctl("configureTables", { TABLE_ROOTS });
    const reply = await g.gate("/v1/bind", "POST");
    assert.equal(reply.status, 503, JSON.stringify(TABLE_ROOTS));
    assert.deepEqual(message(reply), { error: "invalid_config" });
  }
  assert.equal((await g.f.snapshot()).jobs[0].boot, null);
  await g.ctl("configureTables", { TABLE_ROOTS: eight });
  assert.equal((await g.gate("/v1/bind", "POST")).status, 200);
  await g.ctl("configureTables", { TABLE_ROOTS: { fact, nested: fact + "dim/" } });
  for (const reply of [await g.metadata(), await g.metadata(listRoute(folder)), await g.scan(), await g.upload()]) {
    assert.equal(reply.status, 503);
    assert.deepEqual(message(reply), { error: "invalid_config" });
  }
  await g.account({ scan: 0, metadata: 0, upload: 0 });
});

test("object reads stay under listed table roots", async (t) => {
  const g = await setup(t);
  for (const prefix of ["tiny/other/", "tiny/fact2/"]) {
    assert.equal((await g.metadata(objectRoute(prefix + "data"), { range: "bytes=0-1" })).status, 400);
  }
  assert.deepEqual((await g.calls()).metadata, []);
  await g.account({ metadata: 0 });
  for (const prefix of ["tiny/fact/", "tiny/dim/"]) {
    const file = prefix + "_delta_log/0001.json";
    await g.f.call("seedMetadata", file, prefix);
    const reply = await g.metadata(objectRoute(file));
    assert.equal(Buffer.from(reply.body, "base64").toString(), prefix);
  }
  await g.account({ metadata: 2 });
});

test("lists require the exact log folder of a listed table", async (t) => {
  const g = await setup(t);
  for (const prefix of ["tiny/other/_delta_log/", "tiny/fact2/_delta_log/", "tiny/dim/",
    folder + "nested/", "tiny/dim/sub/_delta_log/"]) {
    assert.equal((await g.metadata(listRoute(prefix))).status, 400);
  }
  assert.deepEqual((await g.calls()).metadata, []);
  await g.account({ metadata: 0 });
  for (const prefix of ["tiny/fact/", "tiny/dim/"]) {
    const log = prefix + "_delta_log/";
    const file = log + "0001.json";
    await g.f.call("seedMetadata", file, prefix);
    const page = message(await g.metadata(listRoute(log)));
    assert.deepEqual(page.objects.map(({ key }) => key), [file]);
  }
  await g.account({ metadata: 2 });
});

test("R2 root paths decode once into metadata keys", async (t) => {
  const g = await setup(t, { bound: false });
  const roots = { dim: "r2://bench/tiny/dim%20%C3%A9%2520/" };
  await g.ctl("configureTables", { TABLE_URI_PREFIX: "r2://bench/tiny/", TABLE_ROOTS: roots });
  assert.deepEqual(message(await g.gate("/v1/bind", "POST")).roots, roots);
  const file = "tiny/dim é%20/_delta_log/0001.json";
  await g.f.call("seedMetadata", file, "data");
  assert.equal((await g.metadata(objectRoute(file))).status, 200);
  await g.account({ metadata: 1 });
});

test("scan bytes, status and type survive without forwarding guest credentials", async (t) => {
  const g = await setup(t, { bound: false });
  assert.equal((await g.gate("/v1/bind", "POST")).status, 200);
  const raw = await g.scan(payload, { "x-leaf-shared-secret": "spoof", authorization: "ignored" });
  assert.equal(raw.status, 207);
  assert.equal(raw.headers["content-type"], "application/x-test-scan");
  assert.deepEqual(Buffer.from(raw.body, "base64"), payload);
  const { scans } = await g.calls();
  assert.deepEqual(Buffer.from(scans[0].bytes, "base64"), payload);
  assert.equal(scans[0].headers["x-leaf-shared-secret"], "synthetic-scan-credential");
  for (const header of ["authorization", "x-axon-attempt", "x-axon-job", "x-axon-boot"]) {
    assert.equal(scans[0].headers[header], undefined);
  }
  for (const secret of ["spoof", g.a.token, "synthetic-scan-credential", "METADATA", "RESULTS"]) {
    assert.equal(JSON.stringify(raw).includes(secret), false);
    assert.equal(Buffer.from(raw.body, "base64").includes(secret), false);
  }
  await g.account();
});

test("scan loss spends the unit and upstream busy stays marked as debited", async (t) => {
  const g = await setup(t);
  await g.ctl("scanMode", "lost");
  const lost = await g.scan();
  assert.equal(lost.status, 502);
  assert.deepEqual(message(lost), { error: "upstream_unavailable" });
  await g.account();
  await g.ctl("scanMode", "busy");
  const busy = await g.scan();
  assert.equal(busy.status, 503);
  assert.equal(busy.headers["x-axon-debited"], "1");
  await g.account();
  assert.equal((await g.calls()).scans.length, 2);
});

test("guest disconnect cancels the upstream scan stream", async (t) => {
  const g = await setup(t);
  await g.ctl("scanMode", "stream");
  const reply = message(await g.gate("disconnect", "POST", payload));
  assert.equal(reply.status, 200);
  assert.deepEqual(Buffer.from(reply.first, "base64"), payload);
  await g.waitFor(({ cancelled }) => cancelled === 1);
  await g.account();
});

test("metadata scopes and ranges are checked before one charged R2 operation", async (t) => {
  const g = await setup(t);
  await g.f.call("seedMetadata", key, "abcd");
  await g.f.call("seedMetadata", "tiny/other/_delta_log/secret", "secret");
  await g.f.call("seedMetadata", folder + "_sidecars/data", "sidecar");
  const refused = [
    objectRoute("tiny/other/_delta_log/secret"), objectRoute("tiny/fact/data.parquet"),
    objectRoute("tiny/fact2/_delta_log/secret"), objectRoute(folder + "../escape"),
    listRoute("tiny/fact"),
    objectRoute(key) + "&key=" + encodeURIComponent(key),
  ];
  for (const path of refused) {
    const reply = await g.metadata(path);
    assert.equal(reply.status, 400);
    assert.deepEqual(message(reply), { error: "invalid_request" });
  }
  for (const range of ["bytes=0-", "bytes=0-8388608", "bytes=0-1,4-5", "bytes=9007199254740992-9007199254740993"]) {
    assert.equal((await g.metadata(objectRoute(key), { range })).status, 400);
  }
  assert.deepEqual((await g.calls()).metadata, []);
  const whole = await g.metadata();
  assert.equal(Buffer.from(whole.body, "base64").toString(), "abcd");
  const partial = await g.metadata(objectRoute(key), { range: "bytes=1-2" });
  assert.equal(partial.status, 206);
  assert.equal(partial.headers["content-range"], "bytes 1-2/4");
  assert.equal(Buffer.from(partial.body, "base64").toString(), "bc");
  const { objects } = message(await g.metadata(listRoute(folder)));
  assert.equal(objects.length, 1);
  assert.deepEqual({ ...objects[0], uploaded: Boolean(Date.parse(objects[0].uploaded)) },
    { key, size: 4, uploaded: true });
  await g.f.call("seedMetadata", folder + "wide", new Uint8Array(8 * 1024 * 1024 + 1));
  assert.equal((await g.metadata(objectRoute(folder + "wide"))).status, 400);
  const last = await g.metadata(objectRoute(folder + "wide"), { range: "bytes=8388608-8388608" });
  assert.equal(last.status, 206);
  assert.equal(Buffer.from(last.body, "base64").length, 1);
  assert.deepEqual((await g.calls()).metadata, ["get", "get", "list", "get", "get"]);
  await g.account();
});

test("Parquet footer ranges stay inside the exact table root", async (t) => {
  const g = await setup(t);
  const name = "tiny/fact/part-été.parquet";
  await g.f.call("seedMetadata", name, "abcd");
  await g.f.call("seedMetadata", "tiny/fact2/hidden.parquet", "private");
  for (const path of [
    objectRoute("tiny/fact2/hidden.parquet"),
    objectRoute("tiny/fact/../fact2/hidden.parquet"),
    objectRoute("tiny/fact/%2e%2e/fact2/hidden.parquet"),
    objectRoute("tiny/fact/%252e%252e/fact2/hidden.parquet"),
    objectRoute("tiny/fact/．．/fact2/hidden.parquet"),
    objectRoute("tiny/fact/part／hidden.parquet"),
    objectRoute("tiny/fact/part%2fhidden.parquet"),
    objectRoute("tiny/fact/part\\hidden.parquet"),
    "/v1/metadata/object?key=tiny%2Ffact%2F%FF.parquet",
  ]) {
    assert.equal((await g.metadata(path, { range: "bytes=0-1" })).status, 400);
  }
  assert.equal((await g.metadata(objectRoute(name))).status, 400);
  assert.equal((await g.metadata(objectRoute(name), { range: "bytes=0-1048576" })).status, 400);
  assert.deepEqual((await g.calls()).metadata, []);
  const footer = await g.metadata(objectRoute(name), { range: "bytes=2-3" });
  assert.equal(footer.status, 206);
  assert.equal(Buffer.from(footer.body, "base64").toString(), "cd");
  assert.equal((await g.metadata(objectRoute(name), { range: "bytes=10-11" })).status, 400);
  await g.account({ metadata: 2 });
});

test("timed STOP checks serve 256 reads within the 16-call budget", async (t) => {
  const g = await setup(t);
  await g.ctl("scanMode", "timed");
  assert.equal((await g.scan()).status, 207);
  const full = await g.calls();
  assert.equal(full.tableReads, 256);
  assert.equal(full.scans[0].checks, 15);
  await g.ctl("scanMode", "checkLimit");
  assert.equal((await g.scan()).status, 503);
  assert.equal((await g.calls()).scans[1].checks, 16);
  await g.account({ scan: 2 });
});

test("metadata lists one page of at most one thousand names", async (t) => {
  const g = await setup(t);
  await g.f.call("seedMetadataPage", folder);
  const first = message(await g.metadata(listRoute(folder)));
  assert.equal(first.objects.length, 1000);
  assert.equal(typeof first.cursor, "string");
  assert.equal((await g.calls()).metadata.length, 1);
  const next = message(await g.metadata(listRoute(folder) + "&cursor=" + encodeURIComponent(first.cursor)));
  assert.deepEqual(next.objects.map(({ key, size }) => ({ key, size })), [{ key: folder + "1000.json", size: 4 }]);
  assert.ok(Date.parse(next.objects[0].uploaded));
  assert.deepEqual((await g.calls()).metadata, ["list", "list"]);
  await g.account({ metadata: 2 });
});

test("unknown routes and invalid guest inputs send nothing", async (t) => {
  const g = await setup(t);
  for (const [path, method] of [["/x", "POST"], [scanPath, "GET"], ["/v1/parts/01", "PUT"]]) {
    assert.equal((await g.gate(path, method)).status, 404);
  }
  for (const credentials of [{ "x-axon-attempt": "old" }, { "x-axon-boot": "wrong" }]) {
    for (const reply of [await g.scan(payload, credentials), await g.metadata(objectRoute(key), credentials)]) {
      assert.equal(reply.status, 409);
      assert.ok(["stale_attempt", "not_active"].includes(message(reply).error));
    }
  }
  const scanLimit = await g.scan(new Uint8Array(1024 * 1024 + 1));
  assert.equal(scanLimit.status, 400);
  assert.equal((await g.scan(new Uint8Array())).status, 400);
  assert.equal((await g.upload(0, new Uint8Array(8 * 1024 * 1024 + 1))).status, 400);
  assert.equal((await g.upload(128)).status, 400);
  assert.equal((await g.gate("/v1/publish", "POST", Buffer.from('{"op":"open","count":1,"totalBytes":3}'))).status, 400);
  assert.equal((await g.gate("/v1/fail", "POST", Buffer.from('{"reason":"bad"}'))).status, 409);
  assert.deepEqual((await g.calls()).scans, []);
  assert.deepEqual((await g.calls()).metadata, []);
  assert.deepEqual((await g.calls()).puts, []);
  await g.account();
});

for (const [kind, cap] of [["scan", 256], ["metadata", 512], ["upload", 160]]) {
  test(`guest ${kind} cap permits the last send and refuses the next`, async (t) => {
    const g = await setup(t);
    if (kind === "metadata") await g.f.call("seedMetadata", key, "abc");
    const send = kind === "scan" ? g.scan : kind === "metadata" ? g.metadata : g.upload;
    const status = kind === "scan" ? 207 : 200;
    for (let i = 0; i < cap - 1; i++) assert.equal((await send()).status, status);
    assert.equal((await g.calls())[{ scan: "scans", metadata: "metadata", upload: "puts" }[kind]].length, cap - 1);
    await g.account({ [kind]: cap - 1 });
    assert.equal((await send()).status, status);
    const last = await g.calls();
    assert.equal(last[{ scan: "scans", metadata: "metadata", upload: "puts" }[kind]].length, cap);
    await g.account({ [kind]: cap });
    const refused = await send();
    assert.equal(refused.status, 409);
    assert.deepEqual(message(refused), { error: "limit_reached" });
    assert.deepEqual(await g.calls(), last);
    await g.account({ [kind]: cap });
  });
}

test("STOP status covers idle, unbound, active, stopped and expired without caching", async (t) => {
  const g = await setup(t, { start: false });
  const closed = { status: 423, root, cache: "no-store" };
  const ready = { status: 204, root, cache: "no-store" };
  const unavailable = { status: 503, root: null, cache: "no-store" };
  assert.deepEqual(await g.stopStatus(), closed);
  await open(g.f);
  assert.deepEqual(await g.stopStatus(), closed);
  const a = await submit(g.f);
  assert.deepEqual(await g.stopStatus(), closed);
  await bind(g.f, a);
  assert.deepEqual(await g.stopStatus(), ready);
  for (const [url, verb] of [["https://stop.internal/wrong", "GET"], [stopUrl, "POST"], [stopUrl + "?x=1", "GET"]]) {
    assert.deepEqual(await g.stopStatus(url, verb), { status: 404, root: null, cache: "no-store" });
  }
  await g.f.call("hold", "scanStatus", "before");
  assert.deepEqual(await g.stopStatus(), unavailable);
  await g.f.call("release");
  assert.deepEqual(await g.stopStatus(), ready);
  await g.f.request("stop", STOP);
  assert.deepEqual(await g.stopStatus(), closed);
  await g.f.call("schemaVersion", 1);
  assert.deepEqual(await g.stopStatus(), unavailable);
  await g.account();
});

for (const cause of ["STOP", "cancel", "deadline", "fail", "publish"]) {
  for (const phase of (["fail", "publish"].includes(cause) ? ["during scan"] : ["before debit", "during scan"])) {
    test(`${cause} fences guest ${phase}`, async (t) => {
      const g = await setup(t);
      if (cause === "publish") assert.equal((await g.upload()).status, 200);
      const during = phase === "during scan";
      if (during) await g.ctl("hold", "scan");
      else await g.f.call("hold", "debit", "before");
      const pending = g.scan();
      if (during) await g.waitFor(({ scans, tableReads }) => scans.length === 1 && tableReads === 1);
      else await g.f.paused("before");
      if (cause === "STOP") await g.f.request("stop", STOP);
      if (cause === "cancel") await g.f.request("cancel", { ...OWNER, job: g.a.job });
      if (cause === "deadline") await g.f.clock(NOW + START.duration);
      if (cause === "fail") assert.equal((await g.gate("/v1/fail", "POST", Buffer.from('{"reason":"job_failed"}'))).status, 200);
      if (cause === "publish") {
        assert.equal((await g.gate("/v1/publish", "POST", Buffer.from('{"count":1,"totalBytes":3}'))).status, 200);
      }
      assert.deepEqual(await g.stopStatus(), { status: 423, root, cache: "no-store" });
      if (during) await g.ctl("release");
      else await g.f.call("release");
      assert.equal((await pending).status, during ? 423 : 409);
      const { scans, tableReads } = await g.calls();
      assert.equal(scans.length, during ? 1 : 0);
      assert.equal(tableReads, during ? 1 : 0);
      await g.account();
    });
  }
}

for (const phase of ["after debit", "during send", "before reply"]) {
  test(`scan SIGKILL ${phase} holds its debit and retry spends another`, async (t) => {
    const g = await setup(t);
    if (phase === "after debit") await g.f.call("hold", "debit", "after");
    else await g.ctl("hold", phase === "during send" ? "scan" : "gateReply");
    const lost = assert.rejects(g.scan(), /runtime exited/);
    if (phase === "after debit") await g.f.paused("after");
    else if (phase === "during send") await g.waitFor(({ tableReads }) => tableReads === 1);
    else {
      for (let i = 0; i <= 300; i++) {
        if (await g.ctl("phase") === "gateReply") break;
        assert.ok(i < 300, "gate did not reach the reply pause");
        await delay(10);
      }
    }
    await g.account({ scan: 1 });
    assert.equal((await g.calls()).scans.length, phase === "after debit" ? 0 : 1);
    await g.restart();
    await lost;
    assert.equal((await g.scan()).status, 207);
    await g.account({ scan: 2 });
    assert.equal((await g.calls()).scans.length, 1);
  });
}

test("STOP fences upload read-back after a lost write reply", async (t) => {
  const g = await setup(t);
  await g.ctl("faults", "lost");
  await g.ctl("hold", "afterWrite");
  const pending = g.upload();
  await g.waitFor(({ puts }) => puts.length === 1);
  await g.f.request("stop", STOP);
  await g.ctl("release");
  const reply = await pending;
  assert.equal(reply.status, 409);
  assert.deepEqual(message(reply), { error: "not_active" });
  assert.deepEqual((await g.calls()).gets, []);
  assert.deepEqual((await g.f.snapshot()).parts, []);
  await g.account({ upload: 1 });
});

test("third simultaneous upload is busy before debit or write", async (t) => {
  const g = await setup(t);
  await g.ctl("hold", "firstTwoUploads");
  const pending = [g.upload(0), g.upload(1)];
  await g.waitFor(({ puts }) => puts.length === 2);
  const refused = await g.upload(2);
  await g.ctl("release");
  for (const reply of await Promise.all(pending)) assert.equal(reply.status, 200);
  assert.equal(refused.status, 503);
  assert.deepEqual(message(refused), { error: "busy" });
  assert.equal((await g.calls()).puts.length, 2);
  await g.account({ upload: 2 });
  assert.equal((await g.upload(2)).status, 200);
  await g.account({ upload: 3 });
});

test("upload slots stay occupied during both read-backs", async (t) => {
  const g = await setup(t);
  for (const number of [0, 1]) {
    await g.f.call("corrupt", `results/${g.a.job}/${String(number).padStart(6, "0")}`, Uint8Array.of(9));
  }
  await g.ctl("hold", "resultRead");
  const pending = [g.upload(0), g.upload(1)];
  await g.waitFor(({ gets }) => gets.length === 2);
  const refused = await g.upload(2);
  await g.ctl("release");
  for (const reply of await Promise.all(pending)) assert.deepEqual(message(reply), { error: "part_conflict" });
  assert.equal(refused.status, 503);
  assert.deepEqual(message(refused), { error: "busy" });
  assert.equal((await g.calls()).puts.length, 2);
  await g.account({ upload: 2 });
});

test("two hung PUTs release their leases and a later upload succeeds", { timeout: 90_000 }, async (t) => {
  const g = await setup(t);
  await g.ctl("faults", "hung");
  const started = Date.now();
  const expired = await Promise.all([g.upload(0), g.upload(1)]);
  assert.deepEqual(expired.map(({ status }) => status), [502, 502]);
  assert.equal((await g.upload(2)).status, 503);
  await g.account({ upload: 2 });
  await delay(Math.max(0, started + 61_000 - Date.now()));
  await g.ctl("faults", null);
  assert.equal((await g.upload(2)).status, 200);
  assert.deepEqual((await g.f.snapshot()).parts.map(({ number }) => number), [2]);
  await g.account({ upload: 3 });
});

test("third simultaneous result read is busy before accessing R2", async (t) => {
  const g = await setup(t);
  assert.equal((await g.upload()).status, 200);
  assert.equal((await g.gate("/v1/publish", "POST", Buffer.from('{"count":1,"totalBytes":3}'))).status, 200);
  const read = () => g.f.call("read", OWNER.tenant, OWNER.principal, g.a.job, 0);
  await g.ctl("hold", "resultRead");
  const pending = Array.from({ length: 2 }, read);
  await g.waitFor(({ gets }) => gets.length === 2);
  assert.deepEqual(await read(), deny("busy"));
  assert.equal((await g.calls()).gets.length, 2);
  await g.ctl("release");
  for (const reply of await Promise.all(pending)) assert.deepEqual(reply, { ok: true, bytes: part });
  await g.account({ upload: 1 });
});

test("private role entrypoints reject every other role operation", async (t) => {
  const g = await setup(t);
  const role = (name, op, ...args) => g.f.call("role", name, op, ...args);
  const methods = {
    GATE: ["fetch"], OPERATOR: ["open", "stop", "overview"],
    RUNNER: ["submit", "launch", "status", "cancel", "fail", "overview"],
    READER: ["describe", "read"], STOP_STATUS: ["fetch"],
  };
  const all = new Set([...Object.values(methods).flat(), "confirmStopped", "request", "debit", "publish", "put", "recordPart", "scanStatus", "runnerStatus", "runnerSubmit", "runnerOverview", "reconcile", "wake"]);
  for (const [name, allowed] of Object.entries(methods)) {
    for (const property of ["env", "ctx", "AUTHORITY", "RESULTS"]) {
      assert.deepEqual(await g.f.call("roleProperty", name, property), { denied: true }, `${name}.${property}`);
    }
    for (const op of all) {
      if (!allowed.includes(op)) assert.deepEqual(await role(name, op), { denied: true }, `${name}.${op}`);
    }
  }
  assert.equal((await role("OPERATOR", "overview")).result.ok, true);
  assert.equal((await role("RUNNER", "status", OWNER.tenant, OWNER.principal, g.a.job)).result.job.state, "Active");
  assert.deepEqual((await role("RUNNER", "submit", { ...START, op: "open" })).result, deny("invalid_request"));
  assert.deepEqual((await role("READER", "describe", OWNER.tenant, OWNER.principal, g.a.job)).result, deny("not_published"));
  const wrongFetch = await g.stopStatus("https://stop.internal/v1/scan-stream", "POST");
  assert.equal(wrongFetch.status, 404);
  assert.equal((await g.gate("/v1/status", "GET")).status, 404);
  await g.account();
});

test("recordPart refuses conflicting metadata directly", async (t) => {
  const g = await setup(t);
  assert.equal((await g.upload()).status, 200);
  const args = { ...g.a, number: 0, sha256, size: part.length };
  assert.deepEqual(await g.f.request("recordPart", args), { ok: true });
  const before = await g.f.snapshot();
  assert.deepEqual(await g.f.request("recordPart", { ...args, size: 4 }), deny("part_conflict"));
  assert.deepEqual(await g.f.request("recordPart", { ...args, sha256: "0".repeat(64) }), deny("part_conflict"));
  assert.deepEqual(await g.f.snapshot(), before);
  await g.account();
});
