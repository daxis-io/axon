import { WorkerEntrypoint } from "cloudflare:workers";

const PATH = "/v1/count-store";
const PROBE = new TextEncoder().encode('{"op":"binding"}');
const DEADLINE_MS = 2_000;

async function validateBody(request, signal) {
  const reader = request.body?.getReader();
  if (!reader) return 400;
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal.addEventListener("abort", cancel, { once: true });
  let offset = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return offset === PROBE.length ? 200 : 400;
      if (offset + value.byteLength > PROBE.length) return 413;
      for (const byte of value) if (byte !== PROBE[offset++]) return 400;
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    cancel();
  }
}

function validRoot(root) {
  return typeof root === "string" && root.length < 512 && root.endsWith("/") &&
    root.slice(0, -1).split("/").every(segment =>
      segment && segment !== "." && segment !== ".." && !/[^A-Za-z0-9._=-]/.test(segment));
}

const reject = (status) => new Response(null, { status });

function handler(role, bindingName) {
  const target = `http://axon-count-store-${role}.invalid${PATH}`;
  let busy = false;
  return async (request, env, ctx) => {
    if (request.method !== "POST" || request.url !== target) return reject(404);
    const store = env[bindingName];
    if (busy || typeof store?.binding !== "function") return reject(503);

    busy = true;
    const controller = new AbortController();
    let timer;
    const deadline = new Promise(resolve => {
      timer = setTimeout(() => {
        controller.abort();
        resolve(reject(408));
      }, DEADLINE_MS);
    });
    const operation = (async () => {
      try {
        const status = await validateBody(request, controller.signal);
        if (controller.signal.aborted) return reject(408);
        if (status !== 200) return reject(status);

        const proof = await store.binding();
        if (proof?.status === "unbound") return reject(503);
        if (proof?.status !== "bound" || proof.role !== role ||
            Object.keys(proof).length !== 4 ||
            !["status", "role", "root", "execution_id"].every(key => Object.hasOwn(proof, key)) ||
            !validRoot(proof.root) || typeof proof.execution_id !== "string" ||
            !proof.execution_id.length || proof.execution_id.length > 64 ||
            proof.execution_id.startsWith("_") || /[^A-Za-z0-9_-]/.test(proof.execution_id)) {
          return reject(502);
        }
        return Response.json({
          status: "bound", role, root: proof.root, execution_id: proof.execution_id,
        }, { headers: { "cache-control": "no-store" } });
      } catch {
        return reject(502);
      } finally {
        clearTimeout(timer);
        busy = false;
      }
    })();
    // Keep the RPC context alive after the HTTP deadline so only its settlement releases the slot.
    ctx.waitUntil(operation);
    return Promise.race([deadline, operation]);
  };
}

const coordinator = handler("coordinator", "COUNT_COORDINATOR_STORE");
const executor = handler("executor", "COUNT_EXECUTOR_STORE");

export class CountCoordinatorStoreEgress extends WorkerEntrypoint {
  fetch(request) { return coordinator(request, this.env, this.ctx); }
}

export class CountExecutorStoreEgress extends WorkerEntrypoint {
  fetch(request) { return executor(request, this.env, this.ctx); }
}
