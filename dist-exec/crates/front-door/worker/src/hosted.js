import { hostedRefusal } from "./lib.js";
import { makeFrontDoor } from "./shared.js";

export const hosted = makeFrontDoor({ gate: hostedRefusal, local: false });
