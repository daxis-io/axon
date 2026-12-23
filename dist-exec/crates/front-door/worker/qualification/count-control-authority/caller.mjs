// Test-only stand-in for the private callers. It holds Service bindings to the named entrypoints
// and nothing else: no bucket and no Durable Object namespace.
export default {
  async fetch(request, env) {
    const { target, method, args = [], init = {} } = await request.json();
    if (target === "bindings") return Response.json(Object.keys(env).sort());
    try {
      if (method === "fetch") {
        const reply = await env[target].fetch(args[0], init);
        return Response.json({ status: reply.status, root: reply.headers.get("x-axon-stop-root-v1"),
          cache: reply.headers.get("cache-control"), body: await reply.text() });
      }
      return Response.json(await env[target][method](...args));
    } catch (error) {
      return Response.json({ threw: String(error) });
    }
  },
};
