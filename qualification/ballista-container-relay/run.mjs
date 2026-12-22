import assert from "node:assert/strict";
import { readFile, statfs } from "node:fs/promises";
import { setTimeout as sleep } from "node:timers/promises";

const start = performance.now();
const log = process.argv[2];
const endpoint = "http://127.0.0.1:18787";
const MiB = 1024 * 1024;
const mandatory = new Set([
  "a-health",
  "b-health",
  "a-stub-probe",
  "b-stub-probe",
  "a-port-probe",
  "b-port-probe",
  "disabled",
  "a-b-64",
  "b-a-64",
  "concurrent",
  "cancel",
  "kill",
]);
function receipt(test, detail = {}) {
  mandatory.delete(test);
  console.log(JSON.stringify({ test, ...detail }));
}
async function request(path, ms = 5000) {
  const response = await fetch(endpoint + path, {
    signal: AbortSignal.timeout(ms),
  });
  const text = await response.text();
  assert(response.ok, `${path} HTTP ${response.status}: ${text.slice(0, 350)}`);
  return JSON.parse(text);
}
async function waitFor(check, label, ms = 10000) {
  const end = performance.now() + ms;
  let last;
  do {
    try {
      const value = await check();
      if (value) return value;
    } catch (error) {
      last = error;
    }
    await sleep(100);
  } while (performance.now() < end);
  throw new Error(`Timed out: ${label}${last ? ` (${last.message})` : ""}`);
}

// Attach a rejection handler immediately while the control request is in flight.
function pending(path, timeout) {
  return request(path, timeout).then(
    (value) => ({ value }),
    (error) => ({ error }),
  );
}
async function result(promise) {
  const { error, value } = await promise;
  if (error) throw error;
  return value;
}

const stats = (node) => request(`/${node}/stats`);
const state = (node) => request(`/${node}/state`);
function checkStream(stream, peer, bytes, code = 0) {
  assert.equal(stream.code, code);
  assert.equal(stream.size, bytes);
  assert.equal(stream.peer, peer);
  assert.match(stream.sha256, /^[0-9a-f]{64}$/);
}

async function checkHops(test, from, to) {
  const stages = [
    [from, "origin_container_open"],
    [from, "do_stub_open"],
    [to, "peer_container_open"],
    [to, "destination_closed"],
    [from, "origin_closed"],
  ];
  await waitFor(async () => {
    const output = await readFile(log, "utf8");
    return stages.every(([node, stage]) =>
      output.includes(`"node":"${node}","test":"${test}","stage":"${stage}"`),
    );
  }, `five hop receipts for ${test}`);
  return stages;
}

async function circuit(from, to, mode, test, deadline = 120000) {
  const beforeOrigin = await stats(from);
  const beforePeer = await stats(to);
  const tunnel = pending(`/${from}/relay/${test}`, deadline + 15000);
  await waitFor(
    async () => (await stats(from)).ready,
    `${test} reverse socket armed`,
  );
  const traffic = pending(
    `/${from}/run?mode=${mode}&deadline=${deadline}`,
    deadline + 10000,
  );
  let stoppedAt;
  if (mode === "kill") {
    await waitFor(
      async () => (await stats(from)).clientChunks > beforeOrigin.clientChunks,
      "client received first chunk before kill",
      5000,
    );
    stoppedAt = performance.now();
    assert.deepEqual(await request(`/${to}/kill`), {
      wasRunning: true,
      running: false,
    });
  }
  const { node, results, localPort } = await result(traffic);
  assert.equal(node, from);
  if (results.some(({ code }) => code !== 0)) {
    console.log(
      JSON.stringify({
        test,
        event: "rpc_status",
        results: results.filter(({ code }) => code !== 0),
      }),
    );
  }
  assert.equal(localPort, 50053);
  const endedAt = performance.now();
  const tunnelOutcome = await tunnel;
  if (mode !== "kill")
    assert.deepEqual(await result(Promise.resolve(tunnelOutcome)), {
      ok: true,
    });
  const origin = await waitFor(async () => {
    const s = await stats(from);
    return (
      s.local === 0 &&
      s.reverse === 0 &&
      !s.ready &&
      (await state(from)).active === 0 &&
      s
    );
  }, `${test} origin drained`);
  assert.equal(origin.paired, beforeOrigin.paired + 1);
  const destination = await waitFor(async () => {
    if ((await state(to)).active !== 0) return false;
    if (mode === "kill") return !(await state(to)).running;
    const s = await stats(to);
    return s.active === 0 && s;
  }, `${test} destination drained`);
  const hops = await checkHops(test, from, to);
  assert(origin.maxRssKiB < 512 * 1024);
  if (destination !== true) assert(destination.maxRssKiB < 512 * 1024);

  if (mode === "kill") {
    assert.equal(results.length, 1);
    checkStream(results[0], to, 64 * 1024, 14);
    assert(
      endedAt - stoppedAt < 5000,
      "Peer loss did not propagate within five seconds",
    );
    receipt(test, {
      hops,
      result: results[0],
      peerStopped: true,
      errorWithinMs: Math.round(endedAt - stoppedAt),
      originDrained: true,
      destinationDrained: true,
    });
    return;
  }
  const width = ["concurrent", "cancel"].includes(mode) ? 16 : 1;
  const cancelled = mode === "cancel" ? 1 : 0;
  assert.equal(results.length, width);
  const bytes = width === 16 ? 8 * MiB : Number(mode) * MiB;
  for (const [index, stream] of results.entries()) {
    if (cancelled && index === 0) checkStream(stream, to, 64 * 1024, 1);
    else checkStream(stream, to, bytes);
  }
  assert.equal(destination.started - beforePeer.started, width);
  assert.equal(destination.completed - beforePeer.completed, width - cancelled);
  assert.equal(destination.cancelled - beforePeer.cancelled, cancelled);
  assert(destination.peak >= width);
  receipt(test, {
    hops,
    results,
    expectedBytesPerCompletedStream: bytes,
    peakPeerStreams: destination.peak,
    peerCancelled: cancelled,
    originDrained: true,
    destinationDrained: true,
    originMaxRssKiB: origin.maxRssKiB,
    peerMaxRssKiB: destination.maxRssKiB,
    ...(width === 1 && {
      emulatedCiMiBPerSecond: Number(
        (((bytes / MiB) * 1000) / Math.max(results[0].ms, 1)).toFixed(2),
      ),
    }),
  });
  return results[0].ms;
}

await waitFor(
  async () => (await fetch(endpoint, { signal: AbortSignal.timeout(3000) })).ok,
  "Wrangler dev ready",
  180000,
);
const identities = [];
for (const node of ["a", "b"]) {
  assert.equal((await request(`/${node}/start`)).running, true);
  const identity = await waitFor(
    () => request(`/${node}/ready`),
    `container ${node} HTTP control`,
    45000,
  );
  assert.equal(identity.node, node);
  assert(identity.host);
  identities.push(identity.host);
  receipt(`${node}-health`, { node, host: identity.host });
}
assert.notEqual(...identities, "Both nodes used the same container hostname");

const probeResults = await Promise.allSettled(
  ["a", "b"].flatMap((node) =>
    ["stub-probe", "port-probe"].map(async (probe) => {
      assert.deepEqual(await request(`/${node}/${probe}`), { ok: true });
      receipt(`${node}-${probe}`, { status: "passed" });
    }),
  ),
);
for (const probe of probeResults)
  if (probe.status === "rejected") console.error(probe.reason.message);
assert(
  probeResults.every(({ status }) => status === "fulfilled"),
  "Independent TCP hop probe failed",
);
await waitFor(
  async () =>
    (await stats("a")).reverse === 0 && (await stats("b")).reverse === 0,
  "probe sockets drained",
);
const disabled = await request("/a/run?mode=disabled", 20000);
assert.equal(disabled.results.length, 1);
checkStream(disabled.results[0], undefined, 0, 14);
assert.equal((await stats("b")).started, 0);
assert.equal((await stats("a")).paired, 0);
receipt("disabled", { result: disabled.results[0], peerInvocations: 0 });

const ab64 = await circuit("a", "b", "64", "a-b-64");
const ba64 = await circuit("b", "a", "64", "b-a-64");
await circuit("a", "b", "concurrent", "concurrent");
await circuit("a", "b", "cancel", "cancel");
await circuit("a", "b", "kill", "kill");

const disk = await statfs("/");
const freeBytes = disk.bavail * disk.bsize;
const elapsedMs = Math.round(performance.now() - start);
// Allow 50 percent above the measured 64 MiB rate, plus setup time.
const deadlines = [ab64, ba64].map((ms) => Math.max(120000, ms * 24 + 15000));
if (
  freeBytes >= 12 * 1024 ** 3 &&
  Math.max(...deadlines) <= 240000 &&
  elapsedMs + deadlines[0] + deadlines[1] + 60000 < 18 * 60 * 1000
) {
  await request("/b/start");
  await waitFor(() => request("/b/ready"), "peer restart after kill", 45000);
  await circuit("a", "b", "1024", "a-b-1024", deadlines[0]);
  await circuit("b", "a", "1024", "b-a-1024", deadlines[1]);
} else {
  receipt("1024", {
    status: "resource-gated",
    freeBytes,
    elapsedMs,
    projectedDeadlinesMs: deadlines,
  });
}
assert.equal(
  mandatory.size,
  0,
  `Missing mandatory checks: ${[...mandatory].join(", ")}`,
);
receipt("suite", { status: "passed" });
