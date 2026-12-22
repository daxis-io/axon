import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFile, statfs } from "node:fs/promises";
import { isIPv4 } from "node:net";
import { pathToFileURL } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";

const start = performance.now();
const log = process.argv[2];
const endpoint = "http://127.0.0.1:18787";
const MiB = 1024 * 1024;
export const mandatory = Object.freeze([
  "a-health",
  "b-health",
  "a-stub-probe",
  "b-stub-probe",
  "a-port-probe",
  "b-port-probe",
  "disabled",
  "direct",
  "a-b-64",
  "b-a-64",
  "concurrent",
  "cancel",
  "kill",
  "a-b-1024",
  "b-a-1024",
  "a-b-counted-2",
  "a-b-native-1",
  "a-b-native-2",
  "ab",
]);
export function assertComplete(receipts) {
  const missing = mandatory.filter(
    (test) =>
      !receipts.has(test) || receipts.get(test).status === "resource-gated",
  );
  assert.equal(
    missing.length,
    0,
    `Missing mandatory checks: ${missing.join(", ")}`,
  );
}

const receipts = new Map();
function receipt(test, detail = {}) {
  receipts.set(test, detail);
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
  assert.equal(stream.sha256, stream.expectedSha256);
  if (code === 0) assert.equal(stream.senderSha256, stream.expectedSha256);
}

async function hopEntries(test) {
  const output = await readFile(log, "utf8");
  const marker = "relay-hop ";
  return output.split("\n").flatMap((line) => {
    const offset = line.indexOf(marker);
    if (offset < 0) return [];
    const entry = JSON.parse(line.slice(offset + marker.length));
    return entry.test === test ? [entry] : [];
  });
}

async function checkHops(test, from, to, payloadBytes) {
  const stages = [
    [from, "origin_container_open"],
    [from, "do_stub_open"],
    [to, "peer_container_open"],
    [to, "destination_closed"],
    [from, "origin_closed"],
  ];
  const { hops, errors } = await waitFor(async () => {
    const entries = await hopEntries(test);
    const hops = stages.map(([node, stage]) =>
      entries.find((entry) => entry.node === node && entry.stage === stage),
    );
    return (
      hops.every(Boolean) && {
        hops,
        errors: entries.filter((entry) => entry.error),
      }
    );
  }, `five hop receipts for ${test}`);
  for (const { node, bytes } of hops.slice(-2)) {
    if (test.startsWith("a-b-native-")) {
      assert.equal(bytes, undefined, `${test}: DO ${node} used counting`);
    } else {
      assert(
        bytes?.towardClient >= payloadBytes,
        `${test}: short response byte count at DO ${node}`,
      );
      assert(
        bytes?.towardServer >= 24,
        `${test}: missing HTTP/2 client preface at DO ${node}`,
      );
    }
  }
  for (const { node, stage, error } of errors) {
    // The suite still requires the expected RPC result and drained DOs in this case.
    assert(
      node === to &&
        stage === "peer_pipe" &&
        error ===
          "TypeError: Can't read from request stream because client disconnected.",
      `${test}: unexpected socket error at DO ${node}/${stage}: ${error}`,
    );
  }
  return { hops, destinationDisconnects: errors.length };
}

async function circuit(from, to, mode, test, deadline = 120000) {
  const beforeOrigin = await stats(from);
  const beforePeer = await stats(to);
  const tunnel = pending(`/${from}/relay/${test}`, deadline + 15000);
  await waitFor(
    async () =>
      (await stats(from)).ready &&
      (await hopEntries(test)).some(
        ({ node, stage }) => node === to && stage === "peer_container_open",
      ),
    `${test} reverse socket armed`,
  );
  const traffic = pending(
    `/${from}/run?mode=${mode}&deadline=${deadline}`,
    deadline + 10000,
  );
  let stoppedAt;
  let midCancel;
  if (mode === "cancel") {
    midCancel = await waitFor(async () => {
      const { active, paused, cancelled, completed } = await stats(to);
      const cancelledDelta = cancelled - beforePeer.cancelled;
      const completedDelta = completed - beforePeer.completed;
      return (
        active === 15 &&
        paused === 15 &&
        cancelledDelta === 1 &&
        completedDelta === 0 && {
          active,
          paused,
          cancelled: cancelledDelta,
          completed: completedDelta,
        }
      );
    }, "cancelled RPC released while 15 peer streams are in flight");
    assert.deepEqual(await request(`/${to}/release-cancel`), {
      released: true,
    });
  }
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
  const payloadBytes = results.reduce((sum, stream) => sum + stream.size, 0);
  const hopReceipt = await checkHops(test, from, to, payloadBytes);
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
      ...hopReceipt,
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
    ...hopReceipt,
    results,
    expectedBytesPerCompletedStream: bytes,
    peakPeerStreams: destination.peak,
    peerCancelled: cancelled,
    ...(midCancel && { midCancel }),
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

function bridgeAddress(container) {
  assert.match(container, /^[a-f0-9]{12,64}$/);
  const inspect = (id) =>
    JSON.parse(
      execFileSync(
        "docker",
        [
          "inspect",
          "--type",
          "container",
          "--format",
          '{"mode":{{json .HostConfig.NetworkMode}},"networks":{{json .NetworkSettings.Networks}}}',
          id,
        ],
        { encoding: "utf8", timeout: 5000 },
      ),
    );
  let { mode, networks } = inspect(container);
  if (mode.startsWith("container:")) {
    ({ networks } = inspect(mode.slice("container:".length)));
  }
  const bridge = Object.entries(networks ?? {}).find(
    ([network, { IPAddress }]) =>
      isIPv4(IPAddress) &&
      execFileSync(
        "docker",
        ["network", "inspect", "--format", "{{.Driver}}", network],
        { encoding: "utf8", timeout: 5000 },
      ).trim() === "bridge",
  );
  assert(bridge, "B has no inspectable Docker bridge IPv4 address");
  return bridge[1].IPAddress;
}

async function run() {
  await waitFor(
    async () =>
      (await fetch(endpoint, { signal: AbortSignal.timeout(3000) })).ok,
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

  const ip = bridgeAddress(identities[1]);
  const direct = await request(`/a/direct?ip=${ip}`);
  const unused = await request(`/a/direct?ip=${ip}&unused=1`);
  assert.equal(direct.node, "a");
  assert.equal(direct.target, ip);
  assert.equal(direct.port, 50051);
  assert.equal(unused.node, "a");
  assert.equal(unused.target, ip);
  assert.equal(unused.port, 50054);
  assert([4, 14].includes(unused.result.code));
  checkStream(unused.result, undefined, 0, unused.result.code);
  const reachedB = direct.result.code === 0;
  if (reachedB) checkStream(direct.result, "b", 64 * 1024);
  else {
    assert([4, 14].includes(direct.result.code));
    checkStream(direct.result, undefined, 0, direct.result.code);
  }
  assert.equal((await stats("b")).completed, Number(reachedB));
  assert.equal((await stats("a")).paired, 0);
  receipt("direct", { reachedB, service: direct, unused });

  const ab64 = await circuit("a", "b", "64", "a-b-64");
  const ba64 = await circuit("b", "a", "64", "b-a-64");
  await circuit("a", "b", "concurrent", "concurrent");
  await circuit("a", "b", "cancel", "cancel");
  const disk = await statfs("/");
  const freeBytes = disk.bavail * disk.bsize;
  const elapsedMs = Math.round(performance.now() - start);
  // Allow 50 percent above the measured 64 MiB rate, plus setup time.
  const deadlines = [ab64, ba64].map((ms) => Math.max(120000, ms * 24 + 15000));
  const abOrder = ["a-b-1024", "a-b-native-1", "a-b-counted-2", "a-b-native-2"];
  if (
    freeBytes >= 12 * 1024 ** 3 &&
    Math.max(...deadlines) <= 240000 &&
    elapsedMs + abOrder.length * deadlines[0] + deadlines[1] + 60000 <
      18 * 60 * 1000
  ) {
    const samples = [];
    for (const test of abOrder) {
      await circuit("a", "b", "1024", test, deadlines[0]);
      samples.push({
        test,
        transport: test.startsWith("a-b-native-") ? "native" : "counted",
        emulatedCiMiBPerSecond: receipts.get(test).emulatedCiMiBPerSecond,
      });
    }
    receipt("ab", { samples });
    await circuit("b", "a", "1024", "b-a-1024", deadlines[1]);
  } else {
    for (const test of [...abOrder, "b-a-1024", "ab"])
      receipt(test, {
        status: "resource-gated",
        freeBytes,
        elapsedMs,
        projectedDeadlinesMs: deadlines,
      });
  }
  await circuit("a", "b", "kill", "kill");
  assertComplete(receipts);
  receipt("suite", { status: "passed" });
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) await run();
