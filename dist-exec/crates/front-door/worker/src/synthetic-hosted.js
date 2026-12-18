// Compose only with the #186 hosted entry. The normal entry and routes remain independent.
import door from "./index.js";
import { hostedRefusal, refuse } from "./lib.js";
import { syntheticDoor } from "./synthetic.js";
export { Execution, CoordinatorContainer, NativeExecutor, StopStatus, TaskBridge } from "./index.js";

export default syntheticDoor(door, env => hostedRefusal(env) || (
  env.SYNTHETIC_STOP_OWNER !== env.STOP_OWNER || Number(env.SYNTHETIC_SPEND_CAP_USD) !== Number(env.SPEND_CAP_USD)
    ? refuse(503, "hosted_not_authorized") : null
));
