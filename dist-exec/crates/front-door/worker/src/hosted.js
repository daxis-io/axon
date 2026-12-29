import { hostedRefusal, refuse } from "./lib.js";
import { makeFrontDoor } from "./shared.js";

// Multi-coordinator deployments use one distinct, operator-provisioned scan
// Worker origin per container. Preserve the legacy endpoint list for a singleton.
function coordinatorOrigins(env, count) {
  if (typeof env.LEAF_ENDPOINTS !== "string") return null;
  const origins = env.LEAF_ENDPOINTS.split(",");
  if (origins.length !== count || new Set(origins).size !== count) return null;
  try {
    return origins.every(s => s.startsWith("https://") && new URL(s).origin === s) ? origins : null;
  } catch {
    return null;
  }
}

// A live singleton could retain all four slots after a width change. Refuse
// that generation until it drains and sleeps. No secret is stored in the DO.
async function pinCoordinator(ctx, env, index) {
  const multi = Number(env.COORDINATOR_INSTANCES) > 1;
  let target = null;
  if (multi) {
    const config = JSON.stringify([1, index, env.COORDINATOR_INSTANCES, env.LEAF_ENDPOINTS, env.NATIVE_ENDPOINTS,
      env.TABLES_CATALOG, env.CONTROL_BUCKET, env.OUTPUT_URI_PREFIX, env.SPEND_CAP_USD, env.STOP_OWNER]);
    const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(config));
    target = Array.from(new Uint8Array(bytes)).join(".");
  }
  const key = "coordinator_pool";
  const current = (await ctx.storage.get(key)) ?? null;
  if (current !== target) {
    if (ctx.container.running) return refuse(503, "coordinator_drain_required");
    await ctx.storage.put(key, target);
  }
  return null;
}

export const hosted = makeFrontDoor({
  gate: hostedRefusal,
  local: false,
  coordinatorOrigins,
  pinCoordinator,
});
