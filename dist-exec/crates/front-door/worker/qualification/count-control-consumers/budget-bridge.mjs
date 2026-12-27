// Loopback-only native adapter. The dispatcher owns the only leaf binding.
export default {
  async fetch(request, env) {
    if (env.CONTROL || env.LEAF || env.COUNT_LEAF || !env.COORDINATOR || !env.DISPATCH || !env.STOP) {
      return Response.json({ error: "qualification_bridge_not_configured" }, { status: 503 });
    }
    const url = new URL(request.url);
    if (env.EGRESS && url.hostname === "axon-count-dispatch.invalid") return env.EGRESS.fetch(request);
    const path = url.pathname;
    if (path === "/stop" && request.method === "GET") {
      return env.STOP.fetch("https://stop.internal/v1/status");
    }
    if (request.method !== "POST") return new Response(null, { status: 404 });
    if (path === "/admit") return Response.json(await env.COORDINATOR.admit(await request.json()));
    if (path === "/bind") return Response.json(await env.COORDINATOR.bindDispatch(await request.json()));
    if (path === "/coordinator" && env.PUBLICATION) return env.PUBLICATION.fetch(request);
    if (path === "/native" && env.REDUCER) return env.REDUCER.fetch(request);
    if (path === "/authorize" && env.REDUCER) {
      const granted = await env.REDUCER.authorize(new Uint8Array(await request.arrayBuffer()));
      return Response.json(granted === true, { status: granted === true ? 200 : 403 });
    }
    const target = path === "/dispatch" ? env.DISPATCH : env["TEST_" + path.slice(1)];
    if (target) {
      return target.fetch(new Request("https://dispatch.internal/v3/count", request));
    }
    return new Response(null, { status: 404 });
  },
};
