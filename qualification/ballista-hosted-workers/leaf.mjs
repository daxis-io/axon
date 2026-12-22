import Leaf from "./leaf-build/index.js";

// Measure each invocation at the actual TABLES binding. The WASM's /v1/metrics is isolate-wide.
export async function scanWithReceipt(request, env, ctx) {
  if (
    request.method !== "POST" ||
    request.url !== "https://leaf.internal/scan"
  ) {
    return new Response(null, { status: 404 });
  }
  const start = Date.now();
  let gets = 0;
  let response;
  try {
    const tables = new Proxy(env.TABLES, {
      get(target, prop) {
        if (prop === "get")
          return (...args) => {
            gets++;
            return target.get(...args);
          };
        return Reflect.get(target, prop, target);
      },
    });
    const measuredEnv = Object.create(env, { TABLES: { value: tables } });
    response = await new Leaf(ctx, measuredEnv).fetch(request);
  } catch {
    response = new Response(null, { status: 502 });
  }
  const headers = new Headers(response.headers);
  headers.set("x-axon-table-gets", String(gets));
  headers.set("x-axon-leaf-ms", String(Date.now() - start));
  return new Response(response.body, { status: response.status, headers });
}

export default { fetch: scanWithReceipt };
