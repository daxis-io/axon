import { ENDPOINTS, prepareContainer, privateRefusal } from "./private-core.js";
import { makeFrontDoor } from "./shared.js";

export const privateDoor = makeFrontDoor({
  gate: privateRefusal,
  local: false,
  internalNativeOnly: true,
  endpoints: ENDPOINTS,
  prepareContainer,
});
