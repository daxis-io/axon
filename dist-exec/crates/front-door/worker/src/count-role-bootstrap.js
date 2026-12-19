// Preparatory, default-off bootstrap for ONE private COUNT Container per role (coordinator or executor).
// Nothing in a deployed entry, route, binding or wrangler file references this module.
//
// Per role, under the owning Durable Object's start gate (ctx.blockConcurrencyWhile), in this order:
//   coordinator: the signed COUNT dispatch intercept (CountEgress), then its fixed binding intercept
//                (CountCoordinatorStoreEgress);
//   executor:    its fixed binding intercept (CountExecutorStoreEgress) only.
// Only after every registration succeeds (and the config and running state are re-checked) is the Container
// started with Internet disabled. Any refusal or failure starts nothing.
//
// Trusted configuration pins a distinct authority per role: COUNT_COORDINATOR_CONTAINER_AUTHORITY and
// COUNT_EXECUTOR_CONTAINER_AUTHORITY must be distinct non-empty strings, and the owning Durable Object's own
// name (ctx.id.name) must equal the pin of the role it is bootstrapping. A role's environment must not carry
// the other role's service bindings. A Container handle already bootstrapped for another role in this isolate
// is refused.
//
// LIMIT: this separates handles and registrations only. Handle separation (including with mock handles) cannot
// prove that the provider places the two roles' Containers in separate network namespaces; an approved
// integrator must prove that against the real provider (see roleIsolationReport()).
import { createReadinessGate } from "./readiness.js";

// Literal copies of the hosts the existing handlers accept (count-egress.js, count-store-egress.js); those
// modules may export handler classes only, so the tests pin these literals against the real handlers.
const COUNT_DISPATCH_HOST = "axon-count-dispatch.invalid";
const countStoreHost = (role) => `axon-count-store-${role}.invalid`;

const ROLES = {
  coordinator: {
    authority: "COUNT_COORDINATOR_CONTAINER_AUTHORITY",
    intercepts: [[COUNT_DISPATCH_HOST, "CountEgress"], [countStoreHost("coordinator"), "CountCoordinatorStoreEgress"]],
    requires: [["COUNT_DISPATCH", "fetch"], ["COUNT_COORDINATOR_STORE", "binding"]],
    forbids: ["COUNT_EXECUTOR_STORE"],
  },
  executor: {
    authority: "COUNT_EXECUTOR_CONTAINER_AUTHORITY",
    intercepts: [[countStoreHost("executor"), "CountExecutorStoreEgress"]],
    requires: [["COUNT_EXECUTOR_STORE", "binding"]],
    forbids: ["COUNT_DISPATCH", "COUNT_COORDINATOR_STORE"],
  },
};

// Container handle -> role it was bootstrapped for (this isolate only).
const claimed = new WeakMap();

export const roleIsolationReport = () => ({
  handleSeparation: "checked",
  providerNetworkNamespaceIsolation: "unproven",
});

const pin = (value) => (typeof value === "string" && value.length > 0 && value.length <= 128 ? value : null);

// Returns the role's descriptor when the role, trusted config and Container state allow a start; else null.
// Synchronous and side-effect free, so it can be repeated after every await.
function check(ctx, env, role) {
  const spec = Object.hasOwn(ROLES, role) ? ROLES[role] : null;
  const container = ctx?.container;
  if (!spec || env?.COUNT_STAGING_ENABLED !== "1" || !container || container.running !== false) return null;
  if (typeof container.interceptOutboundHttp !== "function" || typeof container.start !== "function" ||
      !container.images?.base) return null;
  const mine = pin(env[spec.authority]);
  const other = pin(env[ROLES[role === "coordinator" ? "executor" : "coordinator"].authority]);
  if (!mine || !other || mine === other || ctx.id?.name !== mine) return null;
  if (claimed.has(container) && claimed.get(container) !== role) return null;
  if (!spec.requires.every(([name, method]) => typeof env[name]?.[method] === "function")) return null;
  if (spec.forbids.some((name) => env[name] !== undefined && env[name] !== null)) return null;
  if (!spec.intercepts.every(([, entrypoint]) => typeof ctx.exports?.[entrypoint]?.fetch === "function")) return null;
  return { spec, container };
}

// Registers this role's intercepts in order. Callers hold the DO start gate. Throws on any refusal.
async function register(ctx, env, role) {
  const ready = check(ctx, env, role);
  if (!ready) throw new Error("COUNT role Container is unavailable");
  const { spec, container } = ready;
  claimed.set(container, role);
  for (const [host, entrypoint] of spec.intercepts) {
    await container.interceptOutboundHttp(host, ctx.exports[entrypoint]);
    if (!check(ctx, env, role)) throw new Error("COUNT role Container is unavailable");
  }
}

function start(ctx, env, role, receiverEnv) {
  const ready = check(ctx, env, role);
  if (!ready) throw new Error("COUNT role Container is unavailable");
  ready.container.start({
    image: ready.container.images.base,
    enableInternet: false,
    env: { ...receiverEnv, COUNT_STAGING_ENABLED: "1" },
  });
}

// Register every intercept for `role`, then start, all under the DO start gate. Rejects (starting nothing, or
// nothing further) on any refusal; a second racing or later call is refused once the Container is running.
export async function startCountRoleContainer(ctx, env, role, receiverEnv) {
  if (typeof ctx?.blockConcurrencyWhile !== "function") throw new Error("COUNT role Container is unavailable");
  const started = await ctx.blockConcurrencyWhile(async () => {
    try {
      await register(ctx, env, role);
      start(ctx, env, role, receiverEnv);
      return true;
    } catch {
      return false; // reported outside the gate so a rejected registration cannot reset the object
    }
  });
  if (!started) throw new Error("COUNT role Container is unavailable");
}

// The same bootstrap behind the real-port readiness contract: no traffic is admitted until the exact private
// `port` answers the gate's health path. `settings` is the readiness.js settings object. The gate's serial
// setup queue runs the registrations (under the DO start gate) before its one start, and a failed
// registration, wrong role or refused start leaves the generation not ready.
export function createCountRoleReadiness(ctx, env, role, { port, settings, receiverEnv, idleTimeoutMs }) {
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error("COUNT role port is invalid");
  return createReadinessGate({
    container: ctx.container,
    port,
    path: settings.path,
    settings,
    idleTimeoutMs,
    prepare: async () => {
      if (typeof ctx.blockConcurrencyWhile !== "function") throw new Error("COUNT role Container is unavailable");
      let failure = null;
      await ctx.blockConcurrencyWhile(async () => {
        try { await register(ctx, env, role); } catch (error) { failure = error; }
      });
      if (failure) throw failure;
      return null;
    },
    startContainer: () => start(ctx, env, role, receiverEnv),
  });
}
