import { coordinatorInterceptRefusal, ENDPOINTS, prepareContainer, privateRefusal } from "./private-core.js";
import { makeFrontDoor } from "./shared.js";

// Real-port readiness for each private container (coordinator and native), see readiness.js. Health is
// GET /healthz on the container port; both roles serve it unauthenticated as "ok".
// Provisional budget: 10 s per role, applied to each caller's absolute cutoff. The two roles are called
// serially on one request (coordinator, then native): 2 x 10 s fits the 60 s W1 operator budget with the two
// hops' headroom. No cross-role deadline is in use.
export const PRIVATE_READINESS = {
  path: "/healthz",
  overallMs: 10000, // one absolute per-caller cutoff: setup, health, teardown wait and the final check
  attemptMs: 2000, // one health attempt, aborted at this bound
  intervalMs: 250, // spacing between attempts
  stopPollMs: 100, // while waiting for `running` to clear after destroy
  stopBoundMs: 10000, // after destroy resolves, the longest wait for `running` to clear
};

export const privateDoor = makeFrontDoor({
  gate: privateRefusal,
  local: false,
  internalNativeOnly: true,
  endpoints: ENDPOINTS,
  prepareContainer,
  coordinatorInterceptRefusal,
  // Bump the version if the fixed intercept registration contract changes.
  coordinatorStartFingerprint: `private-v1|${ENDPOINTS.leaf}|${ENDPOINTS.native}`,
  readiness: PRIVATE_READINESS,
});
