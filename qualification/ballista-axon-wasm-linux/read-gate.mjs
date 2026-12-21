import Leaf from "./index.js";
import {observeSettlement} from "./observe-settlement.mjs";

export default {
  async fetch(request, env, ctx) {
    if (new URL(request.url).pathname !== "/scan") {
      return Leaf.prototype.fetch.call({env, ctx}, request);
    }
    const requestBytes = await request.clone().arrayBuffer();
    const task = JSON.parse(new TextDecoder().decode(requestBytes));
    const hash = await crypto.subtle.digest("SHA-256",requestBytes);
    const request_sha256 = Array.from(new Uint8Array(hash), n=>n.toString(16).padStart(2,"0")).join("");
    const event = async (phase, extra = {}) => {
      const reply = await env.READ_GATE.fetch("http://gate.local/" + phase, {
        method:"POST", body:JSON.stringify({
          query:task.query_id, task:task.task_id, attempt:task.attempt,
          leaf:env.OBSERVED_LEAF_SLOT, request_sha256, ...extra
        })
      });
      if (!reply.ok) throw new Error("fixture read gate rejected " + phase);
    };
    let first = true;
    const tables = new Proxy(env.TABLES, {
      get(target, prop) {
        if (prop === "get") return async (key, options) => {
          await event("table-get", {key, range:options?.range ?? null});
          const actual = await target.get(key, options);
          if (first && options?.range && actual) {
            first = false;
            await event("range-ready", {key, range:options.range});
            await event("range-returned");
          }
          return actual;
        };
        const value = Reflect.get(target, prop, target);
        if (prop === "constructor") return value;
        return typeof value === "function" ? value.bind(target) : value;
      }
    });
    const gatedEnv = new Proxy(env, {get:(target, key) => key === "TABLES" ? tables : Reflect.get(target,key,target)});
    return observeSettlement(() => Leaf.prototype.fetch.call({env:gatedEnv, ctx}, request), event);
  }
};
