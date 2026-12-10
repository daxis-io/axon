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

async function standIn(role, env, path, init) {
  const target = role === "coordinator" ? env.COORDINATOR_URL : env.NATIVE_EXECUTOR_URL;
  if (!target || !isLoopback(target)) return refuse(503, "container_unavailable");
  const response = await fetch(`${target.replace(/\/$/, "")}${path}`, { ...init, redirect: "manual" });
  return response.status >= 300 && response.status < 400 ? refuse(502, "container_redirect") : response;
}

const local = makeFrontDoor({ gate: localGate, local: true, standIn });

export class Execution extends local.Execution {}
export class CoordinatorContainer extends local.CoordinatorContainer {}
export class NativeExecutor extends local.NativeExecutor {}
export default local.handler;
