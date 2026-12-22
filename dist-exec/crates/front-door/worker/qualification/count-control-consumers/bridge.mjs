// Only the hosted loopback harness mounts this caller. The three named services expose
// individual operations. The caller has no bucket, Store, operator or DO binding.
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path === "/stop" && request.method === "GET") {
      return env.STOP.fetch("https://stop.internal/v1/status");
    }
    if (request.method !== "POST") return new Response(null, { status: 404 });
    if (path === "/admit") {
      return Response.json(await env.COORDINATOR.admit(await request.json()));
    }
    if (path === "/leaf") {
      const bytes = new Uint8Array(await request.arrayBuffer());
      const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
      const hash = Array.from(digest, b => b.toString(16).padStart(2, "0")).join("");
      return env.LEAF.runCount(bytes, hash + ":16932");
    }
    return new Response(null, { status: 404 });
  },
};
