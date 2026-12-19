// Preparatory, default-off bootstrap for ONE private COUNT Container per role (coordinator or executor).
// Nothing in a deployed entry, route, binding or wrangler file references this module.
//
// Scope: registration and start only. There is deliberately NO readiness wrapper here (see the later runtime-assembly gate below).
//
// Per role, in ONE transaction under the owning Durable Object's start gate (ctx.blockConcurrencyWhile):
//   coordinator: the signed COUNT dispatch intercept (CountEgress), then its fixed binding intercept
//                (CountCoordinatorStoreEgress);
//   executor:    its fixed binding intercept (CountExecutorStoreEgress) only;
// then the one start with Internet disabled. Registration and start are never split across callbacks.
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
// Literal copies of the hosts the existing handlers accept (count-egress.js, count-store-egress.js); those
// modules may export handler classes only, so the tests pin these literals against the real handlers.
const COUNT_DISPATCH_HOST = "axon-count-dispatch.invalid";
const countStoreHost = (role) => `axon-count-store-${role}.invalid`;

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
    forbids: ["COUNT_DISPATCH", "COUNT_COORDINATOR_STORE"],
  },
};

// Container handle -> { phase, effects }. phase: "idle", "attempting", "started", "failed". The record is removed
// again only when no provider call was made.
const attempts = new WeakMap();

const unavailable = () => new Error("COUNT role Container is unavailable");
const pin = (value) => (typeof value === "string" && value.length > 0 && value.length <= 128 ? value : null);

export const roleIsolationReport = () => ({
  handleSeparation: "checked",
  providerNetworkNamespaceIsolation: "unproven",
});

// Synchronous. Returns the immutable snapshot, or throws; has no side effect.
function snapshot(ctx, env, role, receiverEnv) {
  const spec = typeof role === "string" && Object.hasOwn(ROLES, role) ? ROLES[role] : null;
  const container = ctx?.container;
  if (!spec || env?.COUNT_STAGING_ENABLED !== "1" || !container || container.running !== false) throw unavailable();
  const intercept = container.interceptOutboundHttp;
  const start = container.start;
  const image = container.images?.base;
  const mine = pin(env[spec.authority]);
  const other = pin(env[spec.other]);
  if (typeof intercept !== "function" || typeof start !== "function" || !image) throw unavailable();
  if (!mine || !other || mine === other || ctx.id?.name !== mine) throw unavailable();
  if (!spec.requires.every(([name, method]) => typeof env[name]?.[method] === "function")) throw unavailable();
  if (spec.forbids.some((name) => env[name] !== undefined && env[name] !== null)) throw unavailable();
  const handlers = spec.intercepts.map(([, entrypoint]) => ctx.exports?.[entrypoint]);
  if (!handlers.every((handler) => typeof handler?.fetch === "function")) throw unavailable();
  if (receiverEnv === null || typeof receiverEnv !== "object" ||
      !Object.values(receiverEnv).every((value) => typeof value === "string")) throw unavailable();
  return Object.freeze({
    role, spec, container, name: mine, mine, other, image, intercept, start, handlers,
    services: spec.requires.map(([name]) => env[name]),
    receiverEnv: Object.freeze({ ...receiverEnv, COUNT_STAGING_ENABLED: "1" }),
  });
}

// Synchronous. Throws unless the live ctx/env still carry exactly the snapshotted identity.
function verify(snap, ctx, env, running) {
  const { spec, container } = snap;
  const same = env?.COUNT_STAGING_ENABLED === "1" && ctx?.container === container &&
    (running === undefined || container.running === running) && ctx.id?.name === snap.name &&
    pin(env[spec.authority]) === snap.mine && pin(env[spec.other]) === snap.other &&
    container.interceptOutboundHttp === snap.intercept && container.start === snap.start &&
    container.images?.base === snap.image &&
    spec.intercepts.every(([, entrypoint], i) => ctx.exports?.[entrypoint] === snap.handlers[i]) &&
    spec.requires.every(([name, method], i) => env[name] === snap.services[i] && typeof env[name]?.[method] === "function") &&
    spec.forbids.every((name) => env[name] === undefined || env[name] === null);
  if (!same) throw unavailable();
}

// The one transaction. Caller holds the DO start gate. Resolves true only when every registration resolved and
// the Container was started; never throws (a throw inside the gate would reset the object).
async function transact(snap, ctx, env, record) {
  try {
    verify(snap, ctx, env, false);
    for (const [i, [host]] of snap.spec.intercepts.entries()) {
      record.effects = true; // from the first provider call on, the handle is never reused
      // Any rejection (including undefined, null or false) lands in the catch below; an explicit false
      // resolution is a refusal too.
      if ((await Reflect.apply(snap.intercept, snap.container, [host, snap.handlers[i]])) === false) throw unavailable();
      verify(snap, ctx, env, false);
    }
    record.effects = true; // also true for a role with no registration: the start is a provider call
    record.phase = "attempting";
    // `start` may be synchronous or return a thenable; an explicit false or a rejection is a failure. After any
    // start attempt the handle stays single use.
    const result = Reflect.apply(snap.start, snap.container, [{
      image: snap.image, enableInternet: false, env: { ...snap.receiverEnv },
    }]);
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
export async function startCountRoleContainer(ctx, env, role, receiverEnv) {
  if (typeof ctx?.blockConcurrencyWhile !== "function") throw unavailable();
  const snap = snapshot(ctx, env, role, receiverEnv);
  if (attempts.has(snap.container)) throw unavailable();
  const record = { phase: "idle", effects: false };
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
