// The HOSTED entry of the coordinator front door Worker (wrangler.hosted.toml's `main`). Every
// path but the Worker's own liveness needs its secret and then the full hosted authorization
// (lib.js `hostedRefusal`: ALLOW_HOSTED, an explicit SPEND_CAP_USD, STOP_OWNER, the
// CLOUDFLARE_ACCOUNT_ID secret, a BUCKET_ALLOWLIST covering every configured bucket) before any
// R2 read, Durable Object call or container start; the Execution alarm checks it again. This
// entry has no stand-in for a container (without one the answer is 503); the local entry
// (src/local.js, wrangler dev only) is a separate module this entry never imports.
import { hostedRefusal } from "./lib.js";
import { makeFrontDoor } from "./shared.js";

const hosted = makeFrontDoor({ gate: hostedRefusal, local: false });

export class Execution extends hosted.Execution {}
export class CoordinatorContainer extends hosted.CoordinatorContainer {}
export class NativeExecutor extends hosted.NativeExecutor {}
export default hosted.handler;
