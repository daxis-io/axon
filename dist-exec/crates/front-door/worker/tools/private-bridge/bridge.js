// A local-only bridge to the private front door: `wrangler dev --ip 127.0.0.1` listens on loopback
// and forwards ONLY the front door's own client routes to the remote DOOR service binding. It adds
// no credential (the operator's x-axon-coordinator-secret passes through) and has no other target.
const ROUTE = /^\/(?:healthz|v1\/(?:metrics|estimates|queries(?:\/[A-Za-z0-9_-]{1,64}(?:\/cancel)?)?))$/;

export function bridge(request, env) {
  const url = new URL(request.url);
  const host = url.hostname;
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "[::1]") {
    return new Response("loopback only", { status: 403 });
  }
  if (typeof env.DOOR?.fetch !== "function") return new Response("binding missing", { status: 503 });
  if (!ROUTE.test(url.pathname)) return new Response("not found", { status: 404 });
  return env.DOOR.fetch(new Request(`https://door.internal${url.pathname}${url.search}`, request));
}

export default { fetch: bridge };
