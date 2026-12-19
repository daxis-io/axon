import { ENDPOINTS, prepareContainer, privateRefusal } from "./private-core.js";
import { makeFrontDoor } from "./shared.js";

// Real-port readiness for both private containers (coordinator and native): GET /healthz on the
// container port (the coordinator and native executor both serve it) before any forwarded request.
// The whole probe is bounded by budgetMs; each attempt by attemptMs; retries are spaced by intervalMs.
export const PRIVATE_READINESS = { path: "/healthz", budgetMs: 10000, attemptMs: 2000, intervalMs: 250 };

export const privateDoor = makeFrontDoor({
  gate: privateRefusal,
  local: false,
  internalNativeOnly: true,
  endpoints: ENDPOINTS,
  prepareContainer,
  readiness: PRIVATE_READINESS,
});
