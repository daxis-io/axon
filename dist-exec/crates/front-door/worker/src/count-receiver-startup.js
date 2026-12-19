// Opt-in, UNWIRED startup for ONE coordinator COUNT receiver Container. Nothing in a deployed entry, route, binding or
// wrangler file references this module. It performs no query, dispatch, storage or retirement work.
//
// Profile bytes. This worker never sees the profile file, so it cannot check its bytes. The caller passes
// `profileSha256` as trusted owner input, and the start command carries it. The real receiver checks the bytes against
// that digest on load (orders-revenue Profile::load). The native test stub checks them too. Staging the file is the
// separate supervisor's job; this module delivers nothing.
//
// Order of effects, one attempt at a time. Each step refuses before the next one runs:
// 1. Pins and inputs, checked before any provider call. COUNT_RECEIVER_STARTUP_ENABLED is "1". COUNT_RECEIVER_IMAGE is
//    a digest-pinned reference equal to the handle's image. If COUNT_RECEIVER_PROFILE_SHA256 is configured it must equal
//    the launch's digest. The handle exposes getTcpPort and inspect. The launch has a closed shape, and its env is copied
//    once. The readiness bearer never travels in env or argv, and no proxy variable is set.
// 2. The launch id is BURNED before the first provider operation. It is never released, so a retry with a fresh handle
//    cannot reopen a start that was ambiguous, an inspection that failed, or a registration that was lost. Burned ids
//    are bounded per owner, and at capacity the launcher fails closed.
// 3. startCountRoleContainer registers the dispatch and store intercepts, then starts once with Internet disabled and a
//    fresh launch label. The exact command is the receiver binary and the profile arguments. The admission check runs
//    before each provider operation.
// 4. inspectCountRoleLaunch confirms the provider reports this claim's image and label on the same handle.
// 5. The readiness verifier probes the receiver. A boot id is pinned, and inspection runs again. Only then is the launch
//    published. Until that point, probes are refused.
//
// Concurrency and time. A start is refused while another attempt, or any probe, is in flight. A new start therefore
// never changes an earlier attempt's state, and no probe can see a launch before its boot is validated. Each attempt has
// one monotonic budget, set before its first provider call. After expiry, no further provider operation runs, and a
// late result is refused. The attempt keeps its ability until the readiness operations it started have settled.
//
// Identity. Every step uses the handle captured at start, not a fresh reacquisition. Before a probe, and again after it,
// the owner's current handle and the provider's report for it must still match. A mismatch closes the launch.
//
// A refused or failed attempt leaves a started Container running. It is never adopted, destroyed or retired here, and
// nothing here retries or stops a process.
//
// Residual limits: burned ids and the published launch live in one isolate's memory. A Durable Object restart forgets
// them, which is a deployment seam. Inspection's own deadline (2 s) can return before its provider call settles, and the
// inspection slot is per handle. The launcher tracks readiness calls, not inspection calls.
import { inspectCountRoleLaunch, startCountRoleContainer } from "./count-role-bootstrap.js";
import { createCountReceiverReadinessVerifier } from "./count-receiver-readiness.js";

export const RECEIVER_BINARY = "axon-orders-revenue";
export const RECEIVER_PROFILE_PATH = "/run/axon-count-receiver/profile.json";
export const ATTEMPT_BUDGET_MS = 30_000;
export const MAX_BURNED_LAUNCHES = 32;

const LAUNCH_KEYS = ["launchId", "profileSha256", "readinessBearer", "port", "receiverEnv"];
// A digest-pinned, fully qualified reference: domain[:port]/path[/path...]@sha256:<64 hex>, OCI component rules.
const IMAGE_PIN = /^(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9])(?:\.(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9]))*(?::[0-9]{1,5})?\/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*(?:\/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)*@sha256:[0-9a-f]{64}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const DIGEST = /^[0-9a-f]{64}$/;
const PROXY_VARIABLE = /^(https?|all)_proxy$/i;

const unavailable = () => new Error("COUNT receiver launch is unavailable");
const plain = (value) => value !== null && typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype;

// Synchronous, no effects. Reads each caller field once and returns a frozen, plain copy, or throws.
function closedLaunch(launch) {
  if (!plain(launch) || Object.keys(launch).length !== LAUNCH_KEYS.length ||
      !LAUNCH_KEYS.every((key) => Object.hasOwn(launch, key))) throw unavailable();
  const launchId = launch.launchId;
  const profileSha256 = launch.profileSha256;
  const readinessBearer = launch.readinessBearer;
  const port = launch.port;
  const source = launch.receiverEnv;
  if (typeof launchId !== "string" || !UUID.test(launchId) ||
      typeof profileSha256 !== "string" || !DIGEST.test(profileSha256) ||
      typeof readinessBearer !== "string" || !DIGEST.test(readinessBearer) ||
      !Number.isInteger(port) || port < 1 || port > 65535 || !plain(source)) throw unavailable();
  const receiverEnv = {};
  for (const key of Object.keys(source)) {
    const value = source[key];
    if (typeof value !== "string" || PROXY_VARIABLE.test(key) || value === readinessBearer) throw unavailable();
    receiverEnv[key] = value;
  }
  return Object.freeze({ launchId, profileSha256, readinessBearer, port, receiverEnv: Object.freeze(receiverEnv) });
}

// Synchronous, no effects. Throws unless the trusted pins and the handle's provider surface are present.
function pinned(ctx, env, profileSha256) {
  const pin = env?.COUNT_RECEIVER_IMAGE;
  const profilePin = env?.COUNT_RECEIVER_PROFILE_SHA256;
  if (env?.COUNT_RECEIVER_STARTUP_ENABLED !== "1" || typeof pin !== "string" || pin.length > 255 ||
      !IMAGE_PIN.test(pin) || ctx?.container?.images?.base !== pin ||
      (profilePin !== undefined && profilePin !== profileSha256) ||
      typeof ctx.container.getTcpPort !== "function" || typeof ctx.container.inspect !== "function") {
    throw unavailable();
  }
}

// One monotonic budget per attempt. The clock is checked at every decision point, and a timer marks expiry even when
// the clock is coarse. `done` clears the timer.
function budgetFor(ms) {
  const deadlineAt = performance.now() + ms;
  let expired = false;
  const timer = setTimeout(() => { expired = true; }, ms);
  return {
    live: () => !expired && performance.now() < deadlineAt,
    done: () => clearTimeout(timer),
  };
}

// Wraps the handle's port so each readiness call is recorded in `reads` until it settles, even after the verifier has
// returned on its own deadline. While any read is unsettled, the launcher refuses starts and probes.
function trackedPort(port, reads) {
  const fetch = port?.fetch;
  if (typeof fetch !== "function") throw unavailable();
  return Object.freeze({
    fetch(url, init) {
      const pending = Reflect.apply(fetch, port, [url, init]);
      const settled = Promise.resolve(pending).then(() => {}, () => {});
      reads.add(settled);
      void settled.then(() => reads.delete(settled));
      return pending;
    },
  });
}

export function createCountReceiverLauncher(options = {}) {
  const budgetMs = options.budgetMs ?? ATTEMPT_BUDGET_MS;
  const maxBurned = options.maxBurned ?? MAX_BURNED_LAUNCHES;
  if (!Number.isSafeInteger(budgetMs) || budgetMs < 1 || !Number.isSafeInteger(maxBurned) || maxBurned < 1) {
    throw new Error("invalid COUNT receiver launcher configuration");
  }
  let attempt = null; // the in-flight start: { budget, inflight }. Non-null refuses every start and probe.
  let probing = false;
  let published = null; // probe-visible only after validation: { handle, claim, bootId }
  let live = null; // the one claim the verifier may accept right now
  const burned = new Set();
  const reads = new Set(); // unsettled readiness calls, across every launch of this owner
  const verify = createCountReceiverReadinessVerifier(() => live);
  const forget = () => {
    published = null;
    live = null;
  };

  return Object.freeze({
    // Resolves with the boot id once the receiver answers for exactly this launch and profile, and the provider still
    // reports this launch. Rejects otherwise. Never retries, and never stops or destroys a process.
    async start(ctx, env, launch) {
      if (attempt !== null || probing || reads.size > 0) throw unavailable(); // busy: no state change, no effect
      forget();
      const next = closedLaunch(launch);
      pinned(ctx, env, next.profileSha256);
      if (burned.has(next.launchId) || burned.size >= maxBurned) throw unavailable();
      const handle = ctx.container;
      const token = { budget: budgetFor(budgetMs) };
      attempt = token;
      // Burned before the first provider operation, and never released.
      burned.add(next.launchId);
      const admit = () => token.budget.live() && attempt === token && ctx.container === handle;
      try {
        const entrypoint = [RECEIVER_BINARY, "--authorized-handoff", RECEIVER_PROFILE_PATH, next.profileSha256];
        await startCountRoleContainer(ctx, env, "coordinator", next.receiverEnv, { entrypoint, admit });
        if (!admit()) throw unavailable();
        if ((await inspectCountRoleLaunch(ctx, env, "coordinator")) !== true) throw unavailable();
        if (!admit()) throw unavailable();
        const claim = Object.freeze({
          launchId: next.launchId,
          profileSha256: next.profileSha256,
          readinessBearer: next.readinessBearer,
          port: trackedPort(handle.getTcpPort(next.port), reads),
        });
        live = claim; // verifier-only while the boot is validated; probes are refused until publication
        const bootId = await verify(claim);
        if (bootId === null || !admit()) throw unavailable();
        if ((await inspectCountRoleLaunch(ctx, env, "coordinator")) !== true || !admit()) throw unavailable();
        published = Object.freeze({ handle, claim, bootId });
        return bootId;
      } catch {
        forget(); // a refused or expired candidate never becomes probe-visible
        throw unavailable();
      } finally {
        token.budget.done();
        if (attempt === token) attempt = null; // unsettled readiness reads keep starts and probes refused via reads
      }
    },

    // Re-probes the published launch against its pinned boot. Resolves the boot id, or null. A probe that finds the
    // owner's handle changed, or the provider no longer reporting this launch, closes the launch. A refused readiness
    // reply leaves the launch in place for a later probe.
    async probe(ctx, env) {
      if (attempt !== null || probing || reads.size > 0 || published === null) return null;
      const { handle, claim, bootId } = published;
      probing = true;
      try {
        if (ctx?.container !== handle) throw unavailable();
        if ((await inspectCountRoleLaunch(ctx, env, "coordinator")) !== true) throw unavailable();
        live = claim;
        if ((await verify(claim, bootId)) !== bootId) return null;
        if (ctx.container !== handle || (await inspectCountRoleLaunch(ctx, env, "coordinator")) !== true) {
          throw unavailable();
        }
        return bootId;
      } catch {
        forget();
        return null;
      } finally {
        probing = false;
      }
    },
  });
}
