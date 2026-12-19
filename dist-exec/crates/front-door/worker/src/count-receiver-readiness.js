import { readLimitedBytes } from "./lib.js";

const TARGET = "http://container/private/v1/count-readiness";
const DEADLINE_MS = 2_000;
const MAX_REPLY_BYTES = 256;
const MAX_RETIRED_LAUNCHES = 16;

const uuid = value => typeof value === "string" && value.length === 36 &&
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(value);
const digest = value => typeof value === "string" && value.length === 64 && /^[0-9a-f]{64}$/.test(value);
const hasFields = (value, fields) => value !== null && typeof value === "object" &&
  Object.keys(value).length === fields.length && fields.every(key => Object.hasOwn(value, key));

// Unwired. Create one verifier for the trusted coordinator launch owner. currentClaim() synchronously returns
// the owner's frozen claim, pairing its private port with the launch ID, raw #262 profile digest, and separate
// readiness bearer. The owner must never restore a superseded claim. #258 supplies neither this live
// identity binding nor the startup inputs.
// A transition retires the previous launch UUID even if the new probe fails. A trusted current successor
// that would exceed the retirement cap permanently closes the verifier before I/O. The active launch's
// verified boot or pending trusted expectation must be supplied on subsequent calls, even with a replacement
// claim object. Success is a point-in-time observation.
export function createCountReceiverReadinessVerifier(currentClaim) {
  let busy = false;
  let closed = false;
  let active;
  const retired = new Set();

  return async (claim, expectedBootId) => {
    if (closed || busy || !claim || typeof claim !== "object") return null;
    busy = true;

    const deadlineAt = performance.now() + DEADLINE_MS;
    const controller = new AbortController();
    const inBudget = () => !controller.signal.aborted && performance.now() < deadlineAt;
    const current = () => {
      try {
        return inBudget() && currentClaim() === claim && inBudget();
      } catch {
        return false;
      }
    };
    let timer;
    let operation;
    try {
      if (!Object.isFrozen(claim) || (expectedBootId !== undefined && !uuid(expectedBootId))) return null;
      const { launchId, profileSha256, readinessBearer, port } = claim;
      const fetch = port?.fetch;
      if (!uuid(launchId) || !digest(profileSha256) || !digest(readinessBearer) || typeof fetch !== "function") return null;
      if (retired.has(launchId)) return null;

      const deadline = new Promise(resolve => {
        timer = setTimeout(() => {
          resolve(null);
          controller.abort();
        }, Math.max(0, deadlineAt - performance.now()));
      });
      if (!current()) return null;
      if (active?.launchId !== launchId) {
        if (active) {
          if (retired.size >= MAX_RETIRED_LAUNCHES) {
            closed = true;
            return null;
          }
          retired.add(active.launchId);
        }
        active = { launchId, expectedBootId: undefined, verifiedBootId: undefined };
      }
      const requiredBootId = active.verifiedBootId ?? active.expectedBootId;
      if (requiredBootId !== undefined && requiredBootId !== expectedBootId) return null;
      if (requiredBootId === undefined) active.expectedBootId = expectedBootId;
      operation = probe(port, fetch, launchId, profileSha256, readinessBearer, current, controller.signal);
      const bootId = await Promise.race([operation, deadline]);
      // Workerd clocks advance at I/O and timer boundaries. Recheck the cutoff even if the timer has not run yet.
      if (bootId === null || (expectedBootId !== undefined && bootId !== expectedBootId) || !current()) return null;
      active.verifiedBootId = bootId;
      active.expectedBootId = undefined;
      return bootId;
    } catch {
      return null;
    } finally {
      clearTimeout(timer);
      const release = () => { busy = false; };
      // An uncooperative Fetcher can outlive the caller's budget. Hold the slot until its own operation settles.
      if (operation) void operation.then(release, release);
      else release();
    }
  };
}

async function probe(port, fetch, launchId, profileSha256, readinessBearer, current, signal) {
  const response = await Reflect.apply(fetch, port, [TARGET, {
    method: "POST",
    redirect: "manual",
    headers: {
      authorization: `Bearer ${readinessBearer}`,
      "content-type": "application/json",
    },
    body: JSON.stringify({ role: "coordinator", launch_id: launchId }),
    signal,
  }]);
  if (!current() || response.status !== 200 || response.redirected ||
      response.headers.get("content-type") !== "application/json" ||
      response.headers.get("cache-control") !== "no-store") {
    void response.body?.cancel().catch(() => {});
    return null;
  }

  const bytes = await readLimitedBytes(response, MAX_REPLY_BYTES, signal);
  const declared = response.headers.get("content-length");
  if (!bytes || (declared !== null && declared !== String(bytes.byteLength))) return null;
  const boot = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  return hasFields(boot, ["launch", "boot_id", "profile_sha256"]) &&
    hasFields(boot.launch, ["role", "launch_id"]) &&
    boot.launch.role === "coordinator" && boot.launch.launch_id === launchId &&
    boot.profile_sha256 === profileSha256 && uuid(boot.boot_id) ? boot.boot_id : null;
}
