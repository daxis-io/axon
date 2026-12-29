// The LOCAL entry of the coordinator front door Worker: `wrangler dev --local` only (the dry
// run's bench-local.sh and e2e-fanout.sh), never deployed (the hosted config's `main` is
// src/index.js, which never imports this module). It needs no hosted authorization, but it
// refuses outright when anything hosted is present: LOCAL_CONTAINER_STUBS must be "1", the hosted
// settings (ALLOW_HOSTED, CLOUDFLARE_ACCOUNT_ID, SPEND_CAP_USD, BUCKET_ALLOWLIST) must be absent,
// a real container is never driven, and the container stand-ins forward to loopback only
// (COORDINATOR_URL, NATIVE_EXECUTOR_URL).
import { refuse } from "./lib.js";
import { makeFrontDoor } from "./shared.js";

// Loopback only (never in the hosted bundle).
function isLoopback(url) {
  try {
    const host = new URL(url).hostname;
    return host === "localhost" || host === "[::1]" || /^127\.\d+\.\d+\.\d+$/.test(host);
  } catch {
    return false;
  }
}

const HOSTED_SETTINGS = ["ALLOW_HOSTED", "CLOUDFLARE_ACCOUNT_ID", "SPEND_CAP_USD", "BUCKET_ALLOWLIST"];

function localGate(env) {
  if (env.LOCAL_CONTAINER_STUBS !== "1") return refuse(503, "not_a_local_deployment");
  if (HOSTED_SETTINGS.some((name) => env[name] !== undefined)) {
    return refuse(503, "hosted_settings_in_local_entry");
  }
  return null;
}

function coordinatorOrigins(env, count) {
  try {
    const origins = JSON.parse(env.COORDINATOR_URLS);
    if (Array.isArray(origins) && origins.length === count && new Set(origins).size === count
        && origins.every(s => typeof s === "string" && /^http:\/\/127\.0\.0\.1:[1-9][0-9]*$/.test(s)
          && new URL(s).origin === s)) return origins;
  } catch {
    // Malformed settings fail before any local dispatch.
  }
  return null;
}

async function standIn(role, env, path, init, index) {
  const target = role === "native" ? env.NATIVE_EXECUTOR_URL
    : env.COORDINATOR_URLS === undefined ? env.COORDINATOR_URL
    : coordinatorOrigins(env, Number(env.COORDINATOR_INSTANCES ?? "1"))?.[index];
  if (!target || !isLoopback(target)) return refuse(503, "container_unavailable");
  const response = await fetch(`${target.replace(/\/$/, "")}${path}`, { ...init, redirect: "manual" });
  return response.status >= 300 && response.status < 400 ? refuse(502, "container_redirect") : response;
}

const local = makeFrontDoor({ gate: localGate, local: true, coordinatorOrigins, standIn });

export class Execution extends local.Execution {}
export class CoordinatorContainer extends local.CoordinatorContainer {}
export class NativeExecutor extends local.NativeExecutor {}
export class PlacementHints extends local.PlacementHints {}
export default local.handler;
