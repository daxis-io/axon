// Preparatory, default-off bootstrap for ONE private COUNT Container per role (coordinator or executor).
// Nothing in a deployed entry, route, binding or wrangler file references this module.
//
// Scope: registration and start, plus one unregistered launch-label inspection (below). There is deliberately NO
// readiness wrapper here (see the later runtime-assembly gate below).
//
// Per role, in ONE transaction under the owning Durable Object's start gate (ctx.blockConcurrencyWhile):
//   coordinator: the signed COUNT dispatch intercept (CountEgress), then its fixed binding intercept
//                (CountCoordinatorStoreEgress);
//   executor:    its fixed binding intercept (CountExecutorStoreEgress) only;
// then the one start with Internet disabled and a fresh launch label. Registration and start are never split across
// callbacks.
//
// Identity, not just validity. Before any effect the caller's Container handle, role, ctx.id.name, both pinned
// authorities, provider callbacks (interceptOutboundHttp, start), the egress handlers, the role's service
// bindings and the receiver startup inputs are snapshotted. They are re-verified (same objects, same values)
// after every asynchronous registration and immediately before start. The start uses the snapshot's handle and
// receiver inputs; a swapped handle, pin, callback, export, binding or mutated input refuses to start.
//
// Single use per handle. The first provider call on a handle marks it attempted. A handle is never registered
// or started twice: a retry after a successful, partially applied or ambiguous attempt (a registration that
// rejected after an effect, a failed start, a later stop) is refused, since reversibility cannot be proven. Only
// a failure before any provider call releases the handle. Recovery requires a genuinely fresh handle. The record
// is per isolate (a WeakMap): a handle shared across isolates or Durable Objects is NOT detected here.
//
// Trusted configuration pins distinct COUNT_COORDINATOR_CONTAINER_AUTHORITY / COUNT_EXECUTOR_CONTAINER_AUTHORITY
// values, and ctx.id.name must equal the role's pin (string-exact). A role's env must not bind the other role's
// services. A Container that is already running, or that starts externally during registration, is refused and
// never adopted or destroyed by this module.
//
// LATER RUNTIME-ASSEMBLY GATE (not in this module): a role-aware readiness consumer must have trustworthy launch
// identity, revalidate it at every admission (after each probe, before dispatch), and never retire a launch it did
// not verify it started. The generic readiness.js idle-phase "stop a Container this gate does not own" step does
// not meet that, so it is not used here.
//
// LIMIT: this separates handles and registrations only. Handle separation (including with mock handles) cannot
// prove the provider places the two roles' Containers in separate network namespaces; an approved integrator
// must prove that against the real provider (see roleIsolationReport()).
//
// LAUNCH LABEL AND INSPECTION (unregistered). The one start carries a fresh label (LAUNCH_LABEL_NAME), generated at the
// guarded launch and recorded only on that claim. inspectCountRoleLaunch() asks the provider for the handle's image and
// labels, one call at a time under a hard deadline, and resolves true only while the exact claim still holds before and
// after that call and the provider reports the snapshotted image and this claim's label. It is a provider-reported
// point-in-time observation only: it admits no traffic, probes no query endpoint, does not start, restart, signal or
// destroy a Container, mutates no storage, and is not readiness. Once an observation begins, any refusal is sticky.
//
import { snapshotAuthorityReceiverEnv } from "./count-authority-env.js";

// Exact hosts accepted by the existing egress handlers.
const COUNT_DISPATCH_HOST = "axon-count-dispatch.invalid";
const countStoreHost = (role) => `axon-count-store-${role}.invalid`;
// 11 bytes (the pinned limit is 16); values are 36-byte UUIDs (the pinned limit is 64) with no control characters.
const LAUNCH_LABEL_NAME = "axon-launch";
const INSPECT_DEADLINE_MS = 2_000;
const freshLaunchLabel = () => crypto.randomUUID();

const ROLES = {
  coordinator: {
    authority: "COUNT_COORDINATOR_CONTAINER_AUTHORITY",
    other: "COUNT_EXECUTOR_CONTAINER_AUTHORITY",
    intercepts: [[COUNT_DISPATCH_HOST, "CountEgress"], [countStoreHost("coordinator"), "CountCoordinatorStoreEgress"]],
    requires: [["COUNT_DISPATCH", "fetch"], ["COUNT_COORDINATOR_STORE", "binding"]],
    forbids: ["COUNT_EXECUTOR_STORE"],
  },
  executor: {
    authority: "COUNT_EXECUTOR_CONTAINER_AUTHORITY",
    other: "COUNT_COORDINATOR_CONTAINER_AUTHORITY",
    intercepts: [[countStoreHost("executor"), "CountExecutorStoreEgress"]],
    requires: [["COUNT_EXECUTOR_STORE", "binding"]],
    forbids: ["COUNT_DISPATCH", "COUNT_COORDINATOR_STORE", "COUNT_ADMISSION_AUTHORITY"],
  },
};

const AUTHORITY_COORDINATOR = {
  ...ROLES.coordinator,
  intercepts: [[COUNT_DISPATCH_HOST, "CountEgress"]],
  requires: [
    ["COUNT_DISPATCH", "fetch"],
    ["COUNT_ADMISSION_AUTHORITY", "admit"],
    ["COUNT_ADMISSION_AUTHORITY", "bindDispatch"],
  ],
  forbids: ["CONTROL", "COUNT_COORDINATOR_STORE", "COUNT_EXECUTOR_STORE"],
};

// Container handle -> { phase, effects, snap, label, observing, inspectable }. phase: "idle", "attempting", "started",
// "failed". The record is removed again only when no provider call was made. label is this claim's launch label;
// observing is the single inspection slot, held as the owning call's token (see inspectCountRoleLaunch); inspectable turns false
// on the first refusal after an inspection begins, and never returns.
const attempts = new WeakMap();

const unavailable = () => new Error("COUNT role Container is unavailable");
const pin = (value) => (typeof value === "string" && value.length > 0 && value.length <= 128 ? value : null);

export const roleIsolationReport = () => ({
  handleSeparation: "checked",
  providerNetworkNamespaceIsolation: "unproven",
});

// Each caller value is read exactly once, then validated and copied into a dense, plain snapshot. A sparse array hole,
// a getter that answers differently on a second read, or a non-string segment refuses here, before any effect.
function denseArgv(argv) {
  if (!Array.isArray(argv) || argv.length < 1 || argv.length > 16) throw unavailable();
  const out = [];
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (typeof arg !== "string" || arg.length === 0 || arg.length > 512 || arg.includes("\0")) throw unavailable();
    out.push(arg);
  }
  return Object.freeze(out);
}

function denseEnv(receiverEnv, authority) {
  if (authority) {
    return Object.freeze({ ...snapshotAuthorityReceiverEnv(receiverEnv), COUNT_STAGING_ENABLED: "1",
      COUNT_AUTHORITY_ADMISSION: "1" });
  }
  if (receiverEnv === null || typeof receiverEnv !== "object") throw unavailable();
  const out = {};
  for (const key of Object.keys(receiverEnv)) {
    const value = receiverEnv[key];
    if (key === "COUNT_AUTHORITY_ADMISSION" || typeof value !== "string") throw unavailable();
    out[key] = value;
  }
  return Object.freeze({ ...out, COUNT_STAGING_ENABLED: "1" });
}

// Optional options: { entrypoint: [argv...] } pins an exact start command (absent keeps the image's own), and
// { admit: () => boolean } is asked before every provider operation (each intercept and the start). A false answer
// stops the transaction there, so no later provider effect runs. Both are read once.
// { expectedImage } pins the one image value the snapshot takes from container.images.base. A mismatch refuses before any
// effect, and the start then uses that same snapshot value, never a later read.
function startOptions(options) {
  if (options === undefined) return Object.freeze({ entrypoint: undefined, admit: undefined, expectedImage: undefined });
  if (options === null || typeof options !== "object") throw unavailable();
  const keys = Object.keys(options);
  if (keys.some((key) => key !== "entrypoint" && key !== "admit" && key !== "expectedImage")) throw unavailable();
  const entrypoint = keys.includes("entrypoint") ? denseArgv(options.entrypoint) : undefined;
  const admit = keys.includes("admit") ? options.admit : undefined;
  const expectedImage = keys.includes("expectedImage") ? options.expectedImage : undefined;
  if (admit !== undefined && typeof admit !== "function") throw unavailable();
  if (expectedImage !== undefined && (typeof expectedImage !== "string" || expectedImage.length === 0 ||
      expectedImage.length > 255)) throw unavailable();
  return Object.freeze({ entrypoint, admit, expectedImage });
}

// Synchronous. Returns the immutable snapshot, or throws; has no side effect.
function snapshot(ctx, env, role, receiverEnv, options) {
  const mode = env?.COUNT_AUTHORITY_ADMISSION;
  if (mode !== undefined && mode !== "0" && mode !== "1") throw unavailable();
  const authority = mode === "1";
  const spec = authority
    ? (role === "coordinator" ? AUTHORITY_COORDINATOR : null)
    : (typeof role === "string" && Object.hasOwn(ROLES, role) ? ROLES[role] : null);
  const container = ctx?.container;
  if (!spec || env?.COUNT_STAGING_ENABLED !== "1" || !container || container.running !== false) throw unavailable();
  const intercept = container.interceptOutboundHttp;
  const start = container.start;
  const inspect = container.inspect;
  const image = container.images?.base; // the single read: the start uses this value, and holds() compares against it
  const startOpts = startOptions(options);
  if (startOpts.expectedImage !== undefined && image !== startOpts.expectedImage) throw unavailable();
  const mine = pin(env[spec.authority]);
  const other = pin(env[spec.other]);
  if (typeof intercept !== "function" || typeof start !== "function" || !image) throw unavailable();
  if (!mine || !other || mine === other || ctx.id?.name !== mine) throw unavailable();
  if (!spec.requires.every(([name, method]) => typeof env[name]?.[method] === "function")) throw unavailable();
  if (spec.forbids.some((name) => env[name] !== undefined && env[name] !== null)) throw unavailable();
  const handlers = spec.intercepts.map(([, entrypoint]) => ctx.exports?.[entrypoint]);
  if (!handlers.every((handler) => typeof handler?.fetch === "function")) throw unavailable();
  const snapEnv = denseEnv(receiverEnv, authority);
  const { entrypoint, admit } = startOpts;
  return Object.freeze({
    role, spec, container, name: mine, mine, other, image, intercept, start, inspect, handlers,
    services: spec.requires.map(([name]) => env[name]),
    receiverEnv: snapEnv, mode,
    entrypoint,
    admit,
  });
}

// Synchronous. True only while the live ctx/env still carry exactly the snapshotted identity.
function holds(snap, ctx, env, running) {
  const { spec, container } = snap;
  return env?.COUNT_STAGING_ENABLED === "1" && env.COUNT_AUTHORITY_ADMISSION === snap.mode && ctx?.container === container &&
    (running === undefined || container.running === running) && ctx.id?.name === snap.name &&
    pin(env[spec.authority]) === snap.mine && pin(env[spec.other]) === snap.other &&
    container.interceptOutboundHttp === snap.intercept && container.start === snap.start &&
    container.inspect === snap.inspect &&
    container.images?.base === snap.image &&
    spec.intercepts.every(([, entrypoint], i) => ctx.exports?.[entrypoint] === snap.handlers[i]) &&
    spec.requires.every(([name, method], i) => env[name] === snap.services[i] && typeof env[name]?.[method] === "function") &&
    spec.forbids.every((name) => env[name] === undefined || env[name] === null);
}

// Synchronous. Throws unless the live ctx/env still carry exactly the snapshotted identity.
function verify(snap, ctx, env, running) {
  if (!holds(snap, ctx, env, running)) throw unavailable();
}

// The one transaction. Caller holds the DO start gate. Resolves true only when every registration resolved and
// the Container was started; never throws (a throw inside the gate would reset the object).
async function transact(snap, ctx, env, record) {
  try {
    verify(snap, ctx, env, false);
    // A refused admission before a provider call leaves the handle unused; after an earlier effect it is spent.
    const admitted = () => snap.admit === undefined || snap.admit() === true;
    for (const [i, [host]] of snap.spec.intercepts.entries()) {
      if (!admitted()) throw unavailable();
      record.effects = true; // from the first provider call on, the handle is never reused
      // Any rejection (including undefined, null or false) lands in the catch below; an explicit false
      // resolution is a refusal too.
      if ((await Reflect.apply(snap.intercept, snap.container, [host, snap.handlers[i]])) === false) throw unavailable();
      verify(snap, ctx, env, false);
    }
    if (!admitted()) throw unavailable();
    record.effects = true; // also true for a role with no registration: the start is a provider call
    record.phase = "attempting";
    // Fresh per launch, generated after the last identity check and recorded only on this claim. Never a request input.
    record.label = freshLaunchLabel();
    // `start` may be synchronous or return a thenable; an explicit false or a rejection is a failure. After any
    // start attempt the handle stays single use.
    const options = {
      image: snap.image, enableInternet: false, env: { ...snap.receiverEnv },
      labels: { [LAUNCH_LABEL_NAME]: record.label },
    };
    if (snap.entrypoint) options.entrypoint = [...snap.entrypoint];
    const result = Reflect.apply(snap.start, snap.container, [options]);
    if (result === false || ((typeof result === "object" || typeof result === "function") && result !== null &&
        typeof result.then === "function" && (await result) === false)) throw unavailable();
    verify(snap, ctx, env, undefined);
    record.phase = "started";
    return true;
  } catch {
    if (record.effects) record.phase = "failed";
    return false;
  }
}

// Registers and starts `role` once, under the DO start gate. Rejects (starting nothing further) on any refusal.
// `options` may be { entrypoint: [argv...], admit } (see startOptions); both are pinned in the snapshot like the env.
export async function startCountRoleContainer(ctx, env, role, receiverEnv, options) {
  if (typeof ctx?.blockConcurrencyWhile !== "function") throw unavailable();
  const snap = snapshot(ctx, env, role, receiverEnv, options);
  if (attempts.has(snap.container)) throw unavailable();
  const record = { phase: "idle", effects: false, snap, label: null, observing: false, inspectable: true };
  attempts.set(snap.container, record); // synchronous claim: a racing caller is refused
  let started = false;
  try {
    const returned = await ctx.blockConcurrencyWhile(() => transact(snap, ctx, env, record));
    // Success needs the guard's result AND this exact claim's own completed state: an adapter that returns
    // true without running the callback leaves the record unstarted.
    started = returned === true && record.phase === "started" && attempts.get(snap.container) === record;
  } catch {
    // The gate itself rejected (or the callback threw): treated as not started.
  }
  if (!started) {
    if (!record.effects && attempts.get(snap.container) === record) attempts.delete(snap.container); // never after a provider call
    throw unavailable();
  }
}

// UNREGISTERED. Point-in-time, validation-only observation of this exact present claim. Resolves true only when the
// provider reports the snapshotted image and this claim's launch label (both nonempty) while the claim's identity holds
// before and after the one provider call. Throws otherwise and never returns provider data.
// - The observation slot is one token, acquired synchronously after the stored checks and before any live getter is
//   read. A nested, concurrent or wrong-role call is refused with no effects: it neither invalidates the claim nor
//   releases another call's slot. A nested call made from inside a live getter is therefore busy.
// - The slot is released by its own token only. If no provider operation was invoked, the caller releases it on exit.
//   Once one was invoked, the slot is held until that operation settles, even after the caller's deadline has expired.
// - One absolute deadline (INSPECT_DEADLINE_MS after the capture), taken and its timer armed before the provider is
//   entered, and never extended. Workers clocks are coarsened: performance.now() and Date.now() are constant within a
//   tick and advance only on I/O and when a timer fires. A synchronous stretch is therefore not measured by the clock;
//   the timer callback is the expiry signal, and the clock is re-read as a second check at each decision point.
// - Only the provider call's own completion frees the slot after a timeout. A late or superseded completion cannot
//   change phase, effects, label or any other claim, and cannot bless a swapped handle: its answer is ignored once refused.
// - Once an observation begins, any refusal (mismatch, empty value, timeout, rejection, identity drift) is sticky for
//   this claim. Launch state is never changed here.
export async function inspectCountRoleLaunch(ctx, env, role, options) {
  // track receives the provider's settlement promise even if this helper returns on its deadline.
  // admit checks the live owner and its enclosing deadline before dispatch and before accepting the result.
  const { track, admit } = options ?? {};
  if (options !== undefined && (options === null || typeof options !== "object" ||
      Object.keys(options).some((key) => key !== "track" && key !== "admit") ||
      (track !== undefined && typeof track !== "function") || (admit !== undefined && typeof admit !== "function"))) {
    throw unavailable();
  }
  const record = attempts.get(ctx?.container);
  if (!record || record.phase !== "started" || record.snap.role !== role || !record.inspectable) throw unavailable();
  if (record.observing) throw unavailable(); // busy: no effects on this claim or on the slot's holder
  const token = { invoked: false, settled: false, callerDone: false };
  record.observing = token; // synchronous: nothing below can admit a second call first
  const maybeRelease = () => {
    if (token.callerDone && (!token.invoked || token.settled) && record.observing === token) record.observing = null;
  };
  const refuse = () => {
    record.inspectable = false;
    throw unavailable();
  };
  try {
    const snap = record.snap;
    // A throwing live getter (ctx, env, container) is a refusal of this claim, not a pass and not an unhandled error.
    const sound = () => {
      try {
        return holds(snap, ctx, env, true) && (admit === undefined || admit() === true);
      } catch {
        return false;
      }
    };
    if (typeof snap.inspect !== "function" || !sound()) refuse();

    // The one absolute deadline. It is captured, and its timer armed, before the provider is entered, so the provider's
    // synchronous work is inside the budget and is never granted a fresh one. Both the callback and the clock are checked.
    const deadlineAt = performance.now() + INSPECT_DEADLINE_MS;
    const inBudget = () => performance.now() < deadlineAt;
    let expired = false;
    let timer;
    const deadline = new Promise((resolve) => {
      timer = setTimeout(() => { expired = true; resolve(null); }, Math.max(0, deadlineAt - performance.now()));
    });

    token.invoked = true;
    const provider = (async () => {
      try {
        return { settled: true, info: await Reflect.apply(snap.inspect, snap.container, []) };
      } catch {
        return { settled: false };
      } finally {
        token.settled = true;
        maybeRelease(); // only this operation's own settlement can free a slot held past a timeout
      }
    })();
    if (track) track(provider);
    let outcome;
    try {
      outcome = await Promise.race([provider, deadline]);
    } finally {
      clearTimeout(timer);
    }
    // Expiry is decided before any success is considered: a valid answer that is already queued does not beat a deadline
    // that has passed. The provider may still settle later; its completion changes nothing but the slot.
    if (expired || !inBudget() || outcome?.settled !== true) refuse();

    // The identity and the answer are both rechecked after the await. A swapped, superseded or drifted claim is refused.
    let matches = false;
    try {
      const info = outcome.info;
      const labels = info?.labels;
      matches = attempts.get(snap.container) === record && record.inspectable && sound() &&
        info !== null && typeof info === "object" &&
        typeof info.image === "string" && info.image.length > 0 && info.image === snap.image &&
        labels !== null && typeof labels === "object" && Object.hasOwn(labels, LAUNCH_LABEL_NAME) &&
        typeof labels[LAUNCH_LABEL_NAME] === "string" && record.label.length > 0 &&
        labels[LAUNCH_LABEL_NAME] === record.label;
    } catch {
      matches = false;
    }
    // Immediately before returning: the same deadline, checked again.
    if (!matches || expired || !inBudget()) refuse();
    return true;
  } finally {
    token.callerDone = true;
    maybeRelease();
  }
}
