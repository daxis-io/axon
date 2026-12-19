// Opt-in, UNWIRED startup for ONE coordinator COUNT receiver Container. Nothing in a deployed entry, route, binding or
// wrangler file references this module. It performs no query, dispatch, storage or retirement work.
//
// Order of effects. Each step refuses before the next one runs:
// 1. Pins and inputs, checked before any provider call. COUNT_RECEIVER_STARTUP_ENABLED is "1". COUNT_RECEIVER_IMAGE is a
//    digest-pinned reference equal to the handle's image. The handle exposes getTcpPort and inspect. The launch has a
//    closed shape: a v4 launch id, a profile digest, a readiness bearer digest, a port and string-only receiver env.
//    The readiness bearer never travels in env or argv, and no proxy variable is set (the receiver refuses those).
// 2. The receiver's exact start command goes through startCountRoleContainer, which registers the dispatch and store
//    intercepts first, then starts once with Internet disabled and a fresh launch label. The command is the same
//    binary and arguments that the receiver image (#234) declares as its ENTRYPOINT, with the profile path and its
//    SHA-256 given explicitly.
// 3. inspectCountRoleLaunch confirms that the provider reports this claim's image and launch label.
// 4. The readiness verifier probes the receiver's own endpoint. The receiver answers only for the pinned launch id and
//    profile digest, and its boot id is pinned for every later probe.
//
// Failure is terminal for the launch. Any refusal closes the live claim, so readiness is never granted from a previous
// launch. A started Container is left running: it is never adopted, destroyed or retired here.
//
// Provider seams this module does NOT supply (see crates/count-loopback/README.md):
// - delivering the mode-0600 profile file to RECEIVER_PROFILE_PATH inside a mode-0700 directory owned by the
//   receiver's user (the start command carries only the path, and a Container has no file-mount input in this source);
// - the production control and exchange storage for the receiver (the receiver's env here is caller-supplied);
// - running the loopback forwarder next to the receiver. A Container has one start command in this source.
import { inspectCountRoleLaunch, startCountRoleContainer } from "./count-role-bootstrap.js";
import { createCountReceiverReadinessVerifier } from "./count-receiver-readiness.js";

export const RECEIVER_BINARY = "axon-orders-revenue";
export const RECEIVER_PROFILE_PATH = "/run/axon-count-receiver/profile.json";

const LAUNCH_KEYS = ["launchId", "profileSha256", "readinessBearer", "port", "receiverEnv"];
const IMAGE_PIN = /^[a-z0-9][a-z0-9._/-]{0,254}@sha256:[0-9a-f]{64}$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const DIGEST = /^[0-9a-f]{64}$/;
const PROXY_VARIABLE = /^(https?|all)_proxy$/i;

const unavailable = () => new Error("COUNT receiver launch is unavailable");
const plain = (value) => value !== null && typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype;

// Synchronous, no effects. Returns a frozen copy of the launch, or throws.
function closedLaunch(launch) {
  if (!plain(launch) || Object.keys(launch).length !== LAUNCH_KEYS.length ||
      !LAUNCH_KEYS.every((key) => Object.hasOwn(launch, key))) throw unavailable();
  const { launchId, profileSha256, readinessBearer, port, receiverEnv } = launch;
  if (typeof launchId !== "string" || !UUID.test(launchId) ||
      typeof profileSha256 !== "string" || !DIGEST.test(profileSha256) ||
      typeof readinessBearer !== "string" || !DIGEST.test(readinessBearer) ||
      !Number.isInteger(port) || port < 1 || port > 65535 || !plain(receiverEnv)) throw unavailable();
  const values = Object.values(receiverEnv);
  if (!values.every((value) => typeof value === "string") ||
      Object.keys(receiverEnv).some((key) => PROXY_VARIABLE.test(key)) ||
      values.includes(readinessBearer)) throw unavailable();
  return Object.freeze({
    launchId, profileSha256, readinessBearer, port, receiverEnv: Object.freeze({ ...receiverEnv }),
  });
}

// Synchronous, no effects. Throws unless the trusted pins and the handle's provider surface are present.
function pinned(ctx, env) {
  const pin = env?.COUNT_RECEIVER_IMAGE;
  if (env?.COUNT_RECEIVER_STARTUP_ENABLED !== "1" || typeof pin !== "string" || !IMAGE_PIN.test(pin) ||
      ctx?.container?.images?.base !== pin || typeof ctx.container.getTcpPort !== "function" ||
      typeof ctx.container.inspect !== "function") throw unavailable();
}

// One launcher per owning Durable Object. It holds the single live claim and its pinned boot. A replacement start
// is never probed with a new boot: the verifier refuses a same-launch replacement before any I/O, and a new launch
// id retires the previous one.
export function createCountReceiverLauncher() {
  let claim = null;
  let pinnedBootId = null;
  const verify = createCountReceiverReadinessVerifier(() => claim);
  return Object.freeze({
    // Resolves with the pinned boot id once the receiver answers for exactly this launch and profile. Rejects otherwise.
    async start(ctx, env, launch) {
      claim = null;
      pinnedBootId = null;
      const next = closedLaunch(launch);
      pinned(ctx, env);
      const entrypoint = [RECEIVER_BINARY, "--authorized-handoff", RECEIVER_PROFILE_PATH, next.profileSha256];
      await startCountRoleContainer(ctx, env, "coordinator", next.receiverEnv, { entrypoint });
      if ((await inspectCountRoleLaunch(ctx, env, "coordinator")) !== true) throw unavailable();
      const candidate = Object.freeze({
        launchId: next.launchId,
        profileSha256: next.profileSha256,
        readinessBearer: next.readinessBearer,
        port: ctx.container.getTcpPort(next.port),
      });
      claim = candidate;
      const bootId = await verify(candidate);
      if (bootId === null) {
        claim = null;
        throw unavailable();
      }
      pinnedBootId = bootId;
      return bootId;
    },
    // Re-probes the live launch against its pinned boot. Resolves null when refused or when no launch is live.
    probe() {
      return claim === null ? Promise.resolve(null) : verify(claim, pinnedBootId);
    },
  });
}
