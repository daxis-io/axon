// Launcher ordering, ownership, cutoff and identity, exercised directly with a simulated handle and owner. No Workerd and
// no receiver binary is needed, so these run everywhere. The provider holds (start, inspection, readiness) are explicit
// promises that the test releases. Nothing here claims that a held provider call can be cancelled.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { test } from "node:test";
import { createCountReceiverLauncher } from "../src/count-receiver-startup.js";

const IMAGE = `registry.invalid/axon-count-receiver@sha256:${"a".repeat(64)}`;
const OTHER_IMAGE = `registry.invalid/other@sha256:${"b".repeat(64)}`;
const PROFILE = "9".repeat(64);
const BEARER = "d".repeat(64);
const COORDINATOR = "coordinator-authority";
const EXECUTOR = "executor-authority";

const sleep = ms => new Promise(ok => setTimeout(ok, ms));
async function waitFor(condition, budgetMs = 3_000) {
  const deadline = performance.now() + budgetMs;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error("condition not met");
    await sleep(5);
  }
}

// The service bindings are stable objects, as the Durable Object provides them: holds() compares their identity.
const DISPATCH = { fetch() { return new Response("refused", { status: 503 }); } };
const STORE = { binding() { return null; } };
const pins = () => ({
  COUNT_STAGING_ENABLED: "1",
  COUNT_RECEIVER_STARTUP_ENABLED: "1",
  COUNT_RECEIVER_IMAGE: IMAGE,
  COUNT_COORDINATOR_CONTAINER_AUTHORITY: COORDINATOR,
  COUNT_EXECUTOR_CONTAINER_AUTHORITY: EXECUTOR,
  COUNT_DISPATCH: DISPATCH,
  COUNT_COORDINATOR_STORE: STORE,
});

const launchFor = (overrides = {}) => ({
  launchId: randomUUID(),
  profileSha256: PROFILE,
  readinessBearer: BEARER,
  port: 8443,
  receiverEnv: { LEAF_ENDPOINTS: "http://127.0.0.1:9/leaf" },
  ...overrides,
});

// A simulated Container handle. Holds are explicit: `gate` holds the start reply, `holdInspectAt` holds the inspection
// with that absolute index, and `readinessGate` holds readiness replies. Every provider call is counted at arrival.
function fakeHandle(options = {}) {
  const h = {
    running: false,
    labels: null,
    boot: randomUUID(),
    gate: null,
    holdInspectAt: null,
    readinessGate: null,
    interceptCalls: [],
    startCalls: [],
    inspectCalls: 0,
    readinessCalls: 0,
    images: { base: options.image ?? IMAGE },
    async interceptOutboundHttp(host) {
      h.interceptCalls.push(host);
    },
    start(opts) {
      h.startCalls.push(opts);
      h.running = true;
      h.labels = { ...opts.labels };
      return h.gate ?? undefined;
    },
    async inspect() {
      h.inspectCalls += 1;
      if (h.holdInspectAt === h.inspectCalls) await h.holdInspectReleased;
      return h.running ? { image: IMAGE, labels: { ...h.labels } } : null;
    },
    getTcpPort() {
      return {
        fetch: async (_url, init) => {
          h.readinessCalls += 1;
          if (h.readinessGate) await h.readinessGate;
          const launchId = JSON.parse(init.body).launch_id;
          return new Response(JSON.stringify({
            launch: { role: "coordinator", launch_id: launchId }, boot_id: h.boot, profile_sha256: PROFILE,
          }), { status: 200, headers: { "content-type": "application/json", "cache-control": "no-store" } });
        },
      };
    },
  };
  return h;
}

// Holds the inspection at absolute index `at`, until the returned release runs.
function holdInspection(h, at) {
  let open;
  h.holdInspectReleased = new Promise(ok => { open = ok; });
  h.holdInspectAt = at;
  return () => {
    h.holdInspectAt = null;
    open();
  };
}

const holdGate = h => {
  let open;
  h.gate = new Promise(ok => { open = ok; });
  return () => open();
};

const holdReadiness = h => {
  let open;
  h.readinessGate = new Promise(ok => { open = ok; });
  return () => {
    h.readinessGate = null;
    open();
  };
};

// The owner's context for one handle. The launcher does not trust it: ownership comes from `live`.
// One exports object for every context, as the Durable Object provides: the bootstrap compares handler identity.
const EXPORTS = { CountEgress: { fetch() {} }, CountCoordinatorStoreEgress: { fetch() {} } };
function ownerCtx(handle) {
  return {
    container: handle,
    exports: EXPORTS,
    id: { name: COORDINATOR },
    blockConcurrencyWhile: fn => fn(),
  };
}

function setup({ budgetMs = 2_000, probeBudgetMs = 2_000 } = {}) {
  const live = { handle: null };
  const launcher = createCountReceiverLauncher({ budgetMs, probeBudgetMs, liveHandle: () => live.handle });
  // The owner adopts a handle only when the launcher is idle, as the owner does in its own start path.
  const begin = async (handle, launch = launchFor(), env = pins()) => {
    if (!launcher.busy()) live.handle = handle;
    return launcher.start(ownerCtx(handle), env, launch).then(bootId => ({ ok: true, bootId }), () => ({ ok: false }));
  };
  const probe = (handle, env = pins()) => launcher.probe(ownerCtx(handle), env);
  return { launcher, live, begin, probe };
}

test("authority mode registers only CountEgress and requires the named coordinator before start", async () => {
  const settings = { ...pins(), COUNT_AUTHORITY_ADMISSION: "1", COUNT_COORDINATOR_STORE: undefined };
  const coordinator = { admit() {}, bindDispatch() {} };
  const launch = () => launchFor({ receiverEnv: { COUNT_LOOPBACK_LISTEN: "127.0.0.1:8443" } });
  for (const extra of [{}, { COUNT_ADMISSION_AUTHORITY: coordinator, CONTROL: {} },
    { COUNT_ADMISSION_AUTHORITY: coordinator, COUNT_COORDINATOR_STORE: STORE }]) {
    const h = fakeHandle();
    assert.deepEqual(await setup().begin(h, launch(), { ...settings, ...extra }), { ok: false });
    assert.deepEqual(h.interceptCalls, []);
    assert.deepEqual(h.startCalls, []);
  }
  for (const key of ["CONTROL_BUCKET", "CONTROL_LOCAL_STORE_ROOT", "CONTROL_AWS_SECRET_ACCESS_KEY",
    "CONTROL_ACCESS_KEY_ID", "CONTROL_READ_SECRET_ACCESS_KEY", "OUTPUT_AWS_ENDPOINT", "AWS_PROFILE"]) {
    const h = fakeHandle();
    const request = launch();
    request.receiverEnv[key] = "synthetic";
    assert.deepEqual(await setup().begin(h, request, { ...settings, COUNT_ADMISSION_AUTHORITY: coordinator }), { ok: false });
    assert.deepEqual(h.interceptCalls, []);
  }
  const h = fakeHandle();
  assert.deepEqual(await setup().begin(h, launch(), { ...settings, COUNT_ADMISSION_AUTHORITY: coordinator }),
    { ok: true, bootId: h.boot });
  assert.deepEqual(h.interceptCalls, ["axon-count-dispatch.invalid"]);
  assert.equal(h.startCalls[0].env.COUNT_AUTHORITY_ADMISSION, "1");
  assert.equal(h.startCalls[0].env.COUNT_LOOPBACK_LISTEN, "127.0.0.1:8443");
});

test("the image is read once: a getter that flips after validation starts only the pinned image, or refuses", async () => {
  const s = setup();
  const h = fakeHandle();
  let reads = 0;
  Object.defineProperty(h, "images", {
    get() {
      reads += 1;
      return { base: reads === 1 ? IMAGE : OTHER_IMAGE };
    },
  });
  const result = await s.begin(h);
  assert.equal(result.ok, false, "a flipped image must refuse");
  for (const call of h.startCalls) assert.equal(call.image, IMAGE, "a start used a later image read");
  assert.equal(h.startCalls.length, 0, "the flip must be observed before any start");
  assert.deepEqual(h.interceptCalls, [], "the flip must be observed before any intercept");
});

test("a start cut off while its provider start is held returns to the caller, keeps the fence, and runs nothing after",
  async () => {
    const s = setup({ budgetMs: 150 });
    const h = fakeHandle();
    const release = holdGate(h);
    const started = performance.now();
    const first = await s.begin(h);
    assert.equal(first.ok, false, "the cutoff must refuse to the caller");
    assert.ok(performance.now() - started < 1_500, "the caller waited for the held provider call");
    assert.equal(h.startCalls.length, 1);
    assert.equal(s.launcher.busy(), true, "the held attempt must keep its fence");

    const other = fakeHandle();
    const second = await s.begin(other);
    assert.equal(second.ok, false, "a second activation must be refused while the first is unsettled");
    assert.deepEqual(other.interceptCalls, [], "a second activation reached a provider");

    release();
    await waitFor(() => !s.launcher.busy());
    assert.equal(h.inspectCalls, 0, "an inspection ran after the cutoff");
    assert.equal(h.readinessCalls, 0, "readiness was contacted after the cutoff");
    assert.equal(await s.probe(h), null, "a cut-off launch published");

    const fresh = fakeHandle();
    const after = await s.begin(fresh);
    assert.equal(after.ok, true, "the fence must release once the held call settles");
  });

test("a readiness reply that arrives after the owner moved on is never published", async () => {
  const s = setup();
  const h = fakeHandle();
  const releaseReadiness = holdReadiness(h);
  const pending = s.begin(h);
  await waitFor(() => h.readinessCalls === 1);
  s.live.handle = fakeHandle(); // the owner now holds another handle
  releaseReadiness();
  const first = await pending;
  assert.equal(first.ok, false, "a swapped owner must not publish");
  assert.equal(h.inspectCalls, 1, "only the pre-readiness inspection may run");
  assert.equal(await s.probe(h), null);
});

test("an owner swap while the final inspection is held refuses the start, and readiness is not reopened", async () => {
  const s = setup();
  const h = fakeHandle();
  const releaseInspection = holdInspection(h, 2); // 1 = before readiness, 2 = after the boot is validated
  const pending = s.begin(h);
  await waitFor(() => h.inspectCalls === 2);
  s.live.handle = fakeHandle();
  releaseInspection();
  const first = await pending;
  assert.equal(first.ok, false, "a swap during the final inspection must refuse");
  assert.equal(await s.probe(h), null);
});

test("a published launch survives no owner swap: a probe held before readiness refuses, and no readiness follows", async () => {
  const s = setup();
  const h = fakeHandle();
  const started = await s.begin(h);
  assert.equal(started.ok, true, "startup refused");
  assert.equal(h.readinessCalls, 1);

  const releaseInspection = holdInspection(h, h.inspectCalls + 1);
  const pendingProbe = s.probe(h);
  await waitFor(() => h.inspectCalls === 3);
  assert.equal(await s.probe(h), null, "a probe during a held probe must be refused");
  s.live.handle = fakeHandle();
  releaseInspection();
  assert.equal(await pendingProbe, null, "a probe must refuse after the owner swapped");
  assert.equal(h.readinessCalls, 1, "readiness was invoked after the owner moved on");
  assert.equal(await s.probe(h), null, "the closed launch must stay closed");
});

test("a probe cut off while its inspection is held returns null at its cutoff, and nothing after it runs", async () => {
  const s = setup({ probeBudgetMs: 150 });
  const h = fakeHandle();
  assert.equal((await s.begin(h)).ok, true, "startup refused");
  const releaseInspection = holdInspection(h, h.inspectCalls + 1);
  const started = performance.now();
  assert.equal(await s.probe(h), null, "a held probe must return null at its cutoff");
  assert.ok(performance.now() - started < 1_500, "the caller waited for the held inspection");
  assert.equal(s.launcher.busy(), true, "the held probe must keep its fence");
  releaseInspection();
  await waitFor(() => !s.launcher.busy());
  assert.equal(h.readinessCalls, 1, "readiness was invoked after the probe's cutoff");
});

test("an owner that swapped handles is refused by a probe before any provider call", async () => {
  const s = setup();
  const h = fakeHandle();
  assert.equal((await s.begin(h)).ok, true, "startup refused");
  const inspections = h.inspectCalls;
  s.live.handle = fakeHandle();
  assert.equal(await s.probe(h), null);
  assert.equal(h.inspectCalls, inspections, "a probe for a handle the owner no longer holds reached the provider");
  assert.equal(h.readinessCalls, 1);
});

test("a missing handle or an unset owner refuses before any effect", async () => {
  const s = setup();
  const env = pins();
  await assert.rejects(s.launcher.start({}, env, launchFor()));
  const h = fakeHandle();
  await assert.rejects(s.launcher.start(ownerCtx(h), env, launchFor()), "an unset owner must refuse");
  assert.deepEqual(h.interceptCalls, []);
});

// The inspection helper returns refused at its own two-second deadline, while the provider call stays held. The fence
// must outlive that return. Real time is used here: the helper's deadline is not injectable from this test.
test("a held inspection that outlives its helper deadline keeps the fence: a fresh handle and launch are refused until it settles",
  async () => {
    const s = setup({ budgetMs: 10_000, probeBudgetMs: 10_000 });
    const h = fakeHandle();
    const releaseInspection = holdInspection(h, 1); // the inspection after the first start's provider start
    const started = performance.now();
    const first = await s.begin(h);
    assert.equal(first.ok, false, "the helper's own deadline must refuse the start");
    assert.ok(performance.now() - started >= 1_900, "the refusal must come from the helper's deadline");
    assert.equal(s.launcher.busy(), true, "the fence must outlive the helper's deadline");

    const fresh = fakeHandle();
    const second = await s.begin(fresh);
    assert.equal(second.ok, false, "a fresh handle and launch must not start behind a held inspection");
    assert.deepEqual(fresh.interceptCalls, [], "the fresh handle reached a provider");
    assert.equal(fresh.startCalls.length, 0, "the fresh handle was started");
    assert.equal(h.startCalls.length, 1, "the first launch started twice");
    assert.equal(h.inspectCalls, 1, "a follow-on inspection ran while held");
    assert.equal(h.readinessCalls, 0, "readiness ran while held");

    releaseInspection();
    await waitFor(() => !s.launcher.busy());
    assert.equal(h.readinessCalls, 0, "a settled late inspection reopened readiness");
    assert.equal(await s.probe(h), null, "the refused launch published");
    const after = await s.begin(fakeHandle());
    assert.equal(after.ok, true, "the fence must release once the held provider call settles");
  });

test("a probe inspection that outlives its helper deadline keeps the fence until the provider call settles", async () => {
  const s = setup({ budgetMs: 10_000, probeBudgetMs: 10_000 });
  const h = fakeHandle();
  assert.equal((await s.begin(h)).ok, true, "startup refused");
  const readinessBefore = h.readinessCalls;
  const releaseInspection = holdInspection(h, h.inspectCalls + 1);
  assert.equal(await s.probe(h), null, "the held probe must refuse at the helper's deadline");
  assert.equal(s.launcher.busy(), true, "the probe's fence must outlive its helper's deadline");

  const fresh = fakeHandle();
  assert.equal((await s.begin(fresh)).ok, false, "a fresh launch started behind a held probe inspection");
  assert.deepEqual(fresh.interceptCalls, [], "the fresh handle reached a provider");
  assert.equal(h.readinessCalls, readinessBefore, "readiness ran while the probe was held");

  releaseInspection();
  await waitFor(() => !s.launcher.busy());
  assert.equal(await s.begin(fakeHandle()).then(result => result.ok), true, "the fence must release after settlement");
});

// Synchronous reentry: a caller getter starts a nested activation while the outer start is reading its launch. The
// reservation is taken first, so the nested call refuses, the outer token is not overwritten, and nothing is released early.
test("a nested start from inside a caller getter is refused, and the outer activation keeps its token", async () => {
  const s = setup();
  const h = fakeHandle();
  const launchId = randomUUID();
  const launch = launchFor({ launchId });
  let reads = 0;
  let nested;
  let busyInsideGetter;
  Object.defineProperty(launch, "launchId", {
    enumerable: true,
    get() {
      reads += 1;
      if (reads === 1) {
        nested = s.begin(fakeHandle(), launchFor()); // synchronous overlap with a fresh handle and a fresh launch
        busyInsideGetter = s.launcher.busy();
      }
      return launchId;
    },
  });
  const outer = await s.begin(h, launch);
  assert.equal(busyInsideGetter, true, "the fence was not up during the caller's read");
  assert.equal((await nested).ok, false, "the nested start was admitted");
  assert.equal(outer.ok, true, "the outer activation lost its token");
  assert.equal(h.startCalls.length, 1, "the outer launch was activated twice");
  assert.equal(s.launcher.busy(), false, "the fence was released early or never released");
  assert.equal((await s.begin(fakeHandle())).ok, true, "a fresh launch after the outer one must start");
});

test("a nested start from inside the owner's live reader is refused, with no token overwrite", async () => {
  const h = fakeHandle();
  const fresh = fakeHandle();
  const live = { handle: null };
  let nested;
  let calls = 0;
  const launcher = createCountReceiverLauncher({
    liveHandle: () => {
      calls += 1;
      if (calls === 1) nested = launcher.start(ownerCtx(fresh), pins(), launchFor());
      return live.handle;
    },
  });
  live.handle = h;
  const outer = await launcher.start(ownerCtx(h), pins(), launchFor()).then(
    bootId => ({ ok: true, bootId }), () => ({ ok: false }));
  assert.equal(outer.ok, true, "the outer activation lost its token");
  await nested.then(() => assert.fail("the nested start was admitted"), () => {});
  assert.deepEqual(fresh.interceptCalls, [], "the nested handle reached a provider");
  assert.equal(h.startCalls.length, 1);
  assert.equal(launcher.busy(), false);
});

test("direct startup refuses profile bytes before any provider call", async () => {
  const s = setup();
  const handle = fakeHandle();
  const launch = launchFor();
  s.live.handle = handle;
  await assert.rejects(s.launcher.start(ownerCtx(handle), pins(), launch, new Blob(["synthetic"])));
  assert.deepEqual(handle.interceptCalls, []);
  assert.deepEqual(handle.startCalls, []);
  assert.equal((await s.begin(handle, launch)).ok, true, "refusing a profile leaves the direct launch usable");
});
