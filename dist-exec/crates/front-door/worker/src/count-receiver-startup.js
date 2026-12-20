// Opt-in, UNWIRED startup for ONE coordinator COUNT receiver Container. Nothing in a deployed entry, route, binding or
// wrangler file references this module. It performs no query, dispatch, storage or retirement work.
//
// Direct start. This path never sees the profile file. The caller passes `profileSha256` as trusted owner input, and
// the start command carries it. The real receiver checks the bytes against that digest on load (Profile::load). The
// native test stand-in checks them too. The separate supervised opt-in delivers through the private guest helper.
//
// Owner. `liveHandle` is a trusted reader of the handle this owner holds NOW. It is read at every check, never a
// snapshot. A caller's ctx is not proof of ownership. Every provider dispatch and every readiness dispatch needs a
// current answer from liveHandle, and a swap at any await refuses the attempt, so no readiness can be published from a
// handle the owner no longer holds.
//
// Order of effects, one attempt at a time:
// 1. Pins and inputs, checked before any provider call. COUNT_RECEIVER_STARTUP_ENABLED is "1". COUNT_RECEIVER_IMAGE is a
//    digest-pinned reference. It is passed to the bootstrap as expectedImage, which takes ONE read of the handle's image
//    and starts only that value. If COUNT_RECEIVER_PROFILE_SHA256 is configured it must equal the launch digest. The
//    launch has a closed shape. Its env is copied once. The readiness bearer never travels in env or argv.
// 2. The launch id is burned before the first provider operation, and it is never released. A retry with a fresh handle
//    cannot reopen an ambiguous start, a lost registration or a failed inspection. Burned ids are bounded per owner, and
//    the launcher fails closed at capacity.
// 3. startCountRoleContainer registers the intercepts, then starts once. The admit callback is asked before each provider
//    operation.
// 4. inspectCountRoleLaunch confirms the provider reports this claim's image and label on the captured handle.
// 5. The direct path verifies readiness then inspects again before publishing the launch. The supervised path
//    runs one profile exec and one readiness exec, inspecting before each input and after each result.
//
// Time. Each attempt, start or probe, has one monotonic budget, set before its first provider call. The caller gets its
// answer at the cutoff, even while a provider promise is still held. The work keeps its fence (no second activation)
// until it settles. Once the cutoff passes, the work runs no later provider or readiness operation, and any late result
// is refused. The launcher never releases an in-flight operation early, and it never destroys, stops or retires a provider
// Container. It also never retries. Whether a held provider call can be cancelled is a provider question, not something
// this module claims.
//
// Burned ids and readiness live in isolate memory. The durable supervised adapter separately fences activation across
// owner lifetimes. Provider inspections and direct readiness calls stay tracked until they settle.
import { inspectCountRoleLaunch, startCountRoleContainer } from "./count-role-bootstrap.js";
import { createCountReceiverReadinessVerifier } from "./count-receiver-readiness.js";
import {
  isSupervisorEnv, MAX_PROFILE_BYTES, startSupervisorReceiver, SUPERVISOR, verifySupervisorProfile,
} from "./count-receiver-supervisor.js";

export const RECEIVER_BINARY = "axon-orders-revenue";
export const RECEIVER_PROFILE_PATH = "/run/axon-count-receiver/profile.json";
export const ATTEMPT_BUDGET_MS = 30_000;
export const PROBE_BUDGET_MS = 10_000;
export const MAX_BURNED_LAUNCHES = 32;

const LAUNCH_KEYS = ["launchId", "profileSha256", "readinessBearer", "port", "receiverEnv"];
// A digest-pinned, fully qualified reference: domain[:port]/path[/path...]@sha256:<64 hex>, OCI component rules.
const IMAGE_PIN = /^(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9])(?:\.(?:[a-zA-Z0-9]|[a-zA-Z0-9][a-zA-Z0-9-]*[a-zA-Z0-9]))*(?::[0-9]{1,5})?\/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*(?:\/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)*@sha256:[0-9a-f]{64}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const DIGEST = /^[0-9a-f]{64}$/;
const PROXY_VARIABLE = /^(https?|all)_proxy$/i;
const ACTIVATION_KEY = "count-receiver-supervised-activation";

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
  if (typeof launchId !== "string" || launchId.length !== 36 || !UUID.test(launchId) ||
      typeof profileSha256 !== "string" || profileSha256.length !== 64 || !DIGEST.test(profileSha256) ||
      typeof readinessBearer !== "string" || readinessBearer.length !== 64 || !DIGEST.test(readinessBearer) ||
      !Number.isInteger(port) || port < 1 || port > 65535 || !plain(source)) throw unavailable();
  const receiverEnv = {};
  for (const key of Object.keys(source)) {
    const value = source[key];
    if (typeof value !== "string" || PROXY_VARIABLE.test(key) || value === readinessBearer) throw unavailable();
    receiverEnv[key] = value;
  }
  return Object.freeze({ launchId, profileSha256, readinessBearer, port, receiverEnv: Object.freeze(receiverEnv) });
}

// Synchronous, no effects. Reads the trusted pins once and returns the image pin. The handle is checked later.
function pinned(env, profileSha256) {
  const image = env?.COUNT_RECEIVER_IMAGE;
  const profilePin = env?.COUNT_RECEIVER_PROFILE_SHA256;
  if (env?.COUNT_RECEIVER_STARTUP_ENABLED !== "1" || typeof image !== "string" || image.length > 255 ||
      image.trim() !== image || !IMAGE_PIN.test(image) || (profilePin !== undefined && profilePin !== profileSha256)) {
    throw unavailable();
  }
  return image;
}

// One monotonic budget per attempt. The cutoff resolves at the deadline, and a timer marks expiry even when the clock is
// coarse. `done` clears the timer once the work has settled.
function budgetFor(ms) {
  const deadlineAt = performance.now() + ms;
  let expired = false;
  let fire;
  const cutoff = new Promise((resolve) => { fire = resolve; });
  const timer = setTimeout(() => { expired = true; fire(); }, ms);
  return {
    live: () => !expired && performance.now() < deadlineAt,
    cutoff,
    done: () => clearTimeout(timer),
  };
}

// Wraps the handle's port. Each readiness call is recorded in `reads` until it settles, and it is dispatched only if
// `guard` still holds at invocation. A refused guard rejects without reaching the provider.
function trackedPort(port, reads, guard) {
  const fetch = port?.fetch;
  if (typeof fetch !== "function") throw unavailable();
  return Object.freeze({
    fetch(url, init) {
      if (!guard()) return Promise.reject(unavailable());
      const pending = Reflect.apply(fetch, port, [url, init]);
      const settled = Promise.resolve(pending).then(() => {}, () => {});
      reads.add(settled);
      void settled.then(() => reads.delete(settled));
      return pending;
    },
  });
}

export function createCountReceiverLauncher(options = {}) {
  return createLauncher(options, false);
}

// Startup-only: the guest readiness helper reports readiness once. A subsequent readiness transport
// needs its own provider reachability proof. The trusted owner supplies a one-shot Blob of raw profile bytes.
export function createCountReceiverSupervisorLauncher(options = {}) {
  const { busy, start } = createLauncher(options, true);
  return Object.freeze({ busy, start });
}

// Bind once to the trusted, named SQLite Durable Object state that owns the Container. No request can select storage.
export function createDurableCountReceiverSupervisorLauncher(ctx, options = {}) {
  const { id, storage } = ctx;
  const ownerName = id.name;
  const ownerId = id.toString();
  if (typeof ownerName !== "string" || ownerName.length < 1 || ownerName.length > 128 ||
      typeof storage?.transactionSync !== "function" || typeof storage.sync !== "function") {
    throw unavailable();
  }
  async function claimActivation(env, image, { launchId, profileSha256 }) {
    if (env.COUNT_COORDINATOR_CONTAINER_AUTHORITY !== ownerName) throw unavailable();
    storage.transactionSync(() => {
      // Any existing row fences this owner, including an unacknowledged attempt or an unknown row format.
      if (storage.kv.get(ACTIVATION_KEY) !== undefined) throw unavailable();
      storage.kv.put(ACTIVATION_KEY, { ownerId, ownerName, role: "coordinator", image, launchId, profileSha256 });
    });
    // Output gates cover network sends. Wait explicitly before invoking any Container operation.
    await storage.sync();
  }
  const { busy, start } = createLauncher(options, true, claimActivation);
  return Object.freeze({ busy, start: (env, launch, rawProfile) => start(ctx, env, launch, rawProfile) });
}

function createLauncher(options, supervised, claimActivation) {
  const budgetMs = options.budgetMs ?? ATTEMPT_BUDGET_MS;
  const probeBudgetMs = options.probeBudgetMs ?? PROBE_BUDGET_MS;
  const maxBurned = options.maxBurned ?? MAX_BURNED_LAUNCHES;
  const liveHandle = options.liveHandle;
  if (!Number.isSafeInteger(budgetMs) || budgetMs < 1 || !Number.isSafeInteger(probeBudgetMs) || probeBudgetMs < 1 ||
      !Number.isSafeInteger(maxBurned) || maxBurned < 1 || typeof liveHandle !== "function") {
    throw new Error("invalid COUNT receiver launcher configuration");
  }
  let attempt = null; // the in-flight start token: non-null refuses every start and probe until the work settles
  let probing = false; // a probe's work is unsettled
  let published = null; // probe-visible only after validation: { handle, claim, bootId }
  let live = null; // the one claim the verifier may accept right now
  let guard = () => false; // readiness guard for the current operation; checked at each fetch invocation
  const burned = new Set();
  const consumed = new WeakSet();
  const reads = new Set(); // unsettled readiness calls, across every launch of this owner
  // Unsettled provider inspections. Each stays in the fence until its own provider call settles, even when the helper
  // has already returned on its deadline. A second inspection is never started behind it.
  const inspects = new Set();
  const trackInspect = (settled) => {
    inspects.add(settled);
    void settled.then(() => inspects.delete(settled));
  };
  const inspection = Object.freeze({ track: trackInspect });
  const verify = createCountReceiverReadinessVerifier(() => live);
  const owned = (handle) => {
    if (handle === undefined || handle === null) return false;
    try {
      return liveHandle() === handle;
    } catch {
      return false;
    }
  };
  const forget = () => {
    published = null;
    live = null;
  };
  const busy = () => attempt !== null || probing || reads.size > 0 || inspects.size > 0;

  // The one activation. Its own checks run at every await, and it releases the fence only when it has settled.
  async function activate(token, ctx, env, next, handle, ownedNow, image, profile, exec) {
    try {
      let bytes;
      let readiness;
      if (supervised) {
        bytes = new Uint8Array(await profile.arrayBuffer());
        if (!ownedNow()) throw unavailable();
        readiness = await verifySupervisorProfile(next, bytes, ownedNow);
        if (!ownedNow()) throw unavailable();
      }
      const entrypoint = supervised
        ? [SUPERVISOR, next.profileSha256, next.launchId, `127.0.0.1:${next.port}`]
        : [RECEIVER_BINARY, "--authorized-handoff", RECEIVER_PROFILE_PATH, next.profileSha256];
      if (claimActivation) {
        await claimActivation(env, image, next);
        if (!ownedNow()) throw unavailable();
      }
      await startCountRoleContainer(ctx, env, "coordinator", next.receiverEnv, {
        entrypoint, admit: ownedNow, expectedImage: image,
      });
      if (supervised) {
        const admit = () => handle.running === true && handle.images?.base === image && ownedNow();
        const confirm = async () => {
          if (!admit()) throw unavailable();
          if ((await inspectCountRoleLaunch(ctx, env, "coordinator", {
            track: trackInspect, admit,
          })) !== true || !admit()) throw unavailable();
        };
        await confirm();
        const bootId = await startSupervisorReceiver(handle, exec, next, bytes, readiness, admit, confirm);
        if (!admit()) throw unavailable();
        return bootId;
      }
      if (!ownedNow()) throw unavailable();
      if ((await inspectCountRoleLaunch(ctx, env, "coordinator", inspection)) !== true) throw unavailable();
      if (!ownedNow()) throw unavailable();
      const claim = Object.freeze({
        launchId: next.launchId,
        profileSha256: next.profileSha256,
        readinessBearer: next.readinessBearer,
        port: trackedPort(handle.getTcpPort(next.port), reads, () => guard()),
      });
      guard = ownedNow;
      live = claim; // verifier-only while the boot is validated; probes are refused until publication
      const bootId = await verify(claim);
      if (bootId === null || !ownedNow()) throw unavailable();
      if ((await inspectCountRoleLaunch(ctx, env, "coordinator", inspection)) !== true || !ownedNow()) throw unavailable();
      published = Object.freeze({ handle, claim, bootId });
      return bootId;
    } catch {
      forget(); // a refused, cut-off or expired candidate never becomes probe-visible
      throw unavailable();
    } finally {
      token.budget.done();
      if (attempt === token) attempt = null;
    }
  }

  return Object.freeze({
    // True while any start, probe or readiness call is unsettled. A caller that adopts a new handle must check this first.
    busy,

    // Resolves with the boot id once the receiver answers for exactly this launch and profile, and the owner still holds
    // this handle, and the provider still reports this launch. Resolves refusal (rejects) at the cutoff at the latest.
    // Never retries, and never stops or destroys a process.
    async start(ctx, env, launch, rawProfile = undefined) {
      if (busy() || (!supervised && rawProfile !== undefined)) throw unavailable();
      // Reserve the activation before any caller-controlled read (launch, env, ctx, the owner's reader). A nested call made
      // from inside one of those reads finds the fence up, refuses with no effect, and cannot overwrite this token.
      const token = { budget: null };
      attempt = token;
      let next;
      let image;
      let handle;
      let profile;
      let exec;
      try {
        forget();
        next = closedLaunch(launch);
        image = pinned(env, next.profileSha256);
        if (burned.has(next.launchId) || burned.size >= maxBurned) throw unavailable();
        handle = ctx?.container; // read once; every later check compares against this captured handle
        if (!owned(handle)) throw unavailable();
        if (supervised) {
          exec = handle.exec;
          if (typeof exec !== "function" || !isSupervisorEnv(next.receiverEnv) || consumed.has(rawProfile)) {
            throw unavailable();
          }
          profile = Blob.prototype.slice.call(rawProfile, 0, MAX_PROFILE_BYTES + 1);
          if (profile.size === 0 || profile.size > MAX_PROFILE_BYTES) throw unavailable();
          consumed.add(rawProfile);
        }
      } catch {
        // An early refusal, before any provider operation: release only the token this call still owns.
        if (attempt === token) attempt = null;
        throw unavailable();
      }
      token.budget = budgetFor(budgetMs);
      burned.add(next.launchId); // burned before the first provider operation, and never released
      const ownedNow = () => {
        try {
          return token.budget.live() && attempt === token &&
            (!supervised || (pinned(env, next.profileSha256) === image && handle.exec === exec)) &&
            ctx.container === handle && owned(handle) && token.budget.live();
        } catch {
          return false;
        }
      };
      const work = activate(token, ctx, env, next, handle, ownedNow, image, profile, exec).then(
        (bootId) => ({ ok: true, bootId }),
        () => ({ ok: false }),
      );
      const outcome = await Promise.race([work, token.budget.cutoff.then(() => ({ ok: false, cutoff: true }))]);
      if (outcome.ok !== true) throw unavailable();
      return outcome.bootId;
    },

    // Re-probes the published launch against its pinned boot. Resolves the boot id, or null. An owner handle that changed,
    // or a provider report that no longer matches, closes the launch. A refused readiness reply leaves it in place.
    async probe(ctx, env) {
      if (busy() || published === null) return null;
      const { handle, claim, bootId } = published;
      probing = true;
      const budget = budgetFor(probeBudgetMs);
      const ownedNow = () => budget.live() && probing && published?.claim === claim &&
        owned(handle) && ctx?.container === handle;
      const work = (async () => {
        try {
          if (!ownedNow()) throw unavailable();
          if ((await inspectCountRoleLaunch(ctx, env, "coordinator", inspection)) !== true || !ownedNow()) throw unavailable();
          guard = ownedNow;
          live = claim;
          const observed = await verify(claim, bootId);
          if (!ownedNow()) throw unavailable();
          if (observed !== bootId) return null; // refused readiness: the launch stays published
          if ((await inspectCountRoleLaunch(ctx, env, "coordinator", inspection)) !== true || !ownedNow()) throw unavailable();
          return bootId;
        } catch {
          if (published?.claim === claim) forget();
          return null;
        } finally {
          budget.done();
          probing = false;
        }
      })();
      return Promise.race([work, budget.cutoff.then(() => null)]);
    },
  });
}
