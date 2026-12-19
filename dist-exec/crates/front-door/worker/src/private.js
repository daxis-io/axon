import { ENDPOINTS, prepareContainer, privateRefusal } from "./private-core.js";
import { makeFrontDoor } from "./shared.js";

// Real-port readiness for both private containers (coordinator and native), see readiness.js. One overall
// deadline per setup and per caller, derived so the operator's end-to-end budget still holds: the W1 operator
// CLI budget (60 s) minus one headroom per hop (operator -> bridge, bridge -> door). Health is GET /healthz on
// the container port (both the coordinator and the native executor serve it, unauthenticated, as "ok").
export const OPERATOR_BUDGET_MS = 60000;
export const HOP_HEADROOM_MS = 5000;
export const PRIVATE_READINESS = {
  path: "/healthz",
  overallMs: OPERATOR_BUDGET_MS - 2 * HOP_HEADROOM_MS, // 50 s: every pre-forward step of one setup, and one caller's wait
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
  readiness: PRIVATE_READINESS,
});
