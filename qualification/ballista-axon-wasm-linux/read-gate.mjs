import Leaf from "./index.js";

export default {
  async fetch(request, env, ctx) {
    if (new URL(request.url).pathname !== "/scan") {
      return Leaf.prototype.fetch.call({env, ctx}, request);
    }
    const task = await request.clone().json();
    const event = async (phase, extra = {}) => {
      const reply = await env.READ_GATE.fetch("http://gate.local/" + phase, {
        method:"POST", body:JSON.stringify({query:task.query_id, task:task.task_id, ...extra})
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
    try {
      const gatedEnv = new Proxy(env, {get:(target, key) => key === "TABLES" ? tables : Reflect.get(target,key,target)});
      const result = await Leaf.prototype.fetch.call({env:gatedEnv, ctx}, request);
      const wire = await result.clone().json();
      await event("leaf-terminal", {status:result.status, outcome:Object.keys(wire.outcome ?? {}), refusal: wire.error ?? null});
      return result;
    } catch (error) {
      await event("leaf-exception", {error:String(error)});
      throw error;
    }
  }
};
