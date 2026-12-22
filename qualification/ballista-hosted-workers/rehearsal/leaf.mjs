import { scanWithReceipt } from "../leaf.mjs";
import { stopRecordAddress } from "../../../dist-exec/crates/front-door/worker/src/lib.js";

export default {
  async fetch(request, env, ctx) {
    const mode = await (await env.CONTROL.get("rehearsal-mode"))?.text();
    const task = await request.clone().json();
    let first = task.task_id.startsWith("p0-");
    const tables = new Proxy(env.TABLES, {
      get(target, key) {
        if (key === "get")
          return async (...args) => {
            if (first && mode === "slow") {
              first = false;
              await new Promise((resolve) => setTimeout(resolve, 6_000));
            }
            return target.get(...args);
          };
        return Reflect.get(target, key, target);
      },
    });
    const response = await scanWithReceipt(
      request,
      Object.create(env, {
        TABLES: { value: tables },
      }),
      ctx,
    );
    if (mode === "before-save" && response.status === 200) {
      const part = task.task_id.startsWith("p0-") ? 0 : 1;
      await env.CONTROL.put("before-save-" + part, "{}");
      if (await env.CONTROL.head("before-save-" + (1 - part))) {
        await env.CONTROL.put(
          stopRecordAddress(env.OUTPUT_URI_PREFIX).key,
          "{}",
        );
      }
    }
    return response;
  },
};
