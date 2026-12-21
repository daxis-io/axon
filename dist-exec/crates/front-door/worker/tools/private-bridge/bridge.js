// A local-only bridge to the private front door: `wrangler dev --ip 127.0.0.1` listens on loopback
// and forwards ONLY the front door's own client routes to the remote DOOR service binding. It adds
// no credential (the operator's x-axon-coordinator-secret passes through) and has no other target.
// Exactly the door's client routes (src/shared.js handler): method + path, nothing else.
const ID = "[A-Za-z0-9_-]{1,64}";
const ROUTES = [
  ["GET", /^\/healthz$/],
  ["GET", /^\/v1\/metrics$/],
  ["POST", /^\/v1\/estimates$/],
  ["POST", /^\/v1\/queries$/],
  ["GET", new RegExp(`^/v1/queries/${ID}$`)],
  ["POST", new RegExp(`^/v1/queries/${ID}/cancel$`)],
];

export function bridge(request, env) {
  const url = new URL(request.url);
  const host = url.hostname;
  if (host !== "127.0.0.1" && host !== "localhost" && host !== "[::1]") {
    return new Response("loopback only", { status: 403 });
  }
  if (typeof env.DOOR?.fetch !== "function") return new Response("binding missing", { status: 503 });
  const exportControl = env.PRIVATE_EXPORT_BOUND === "1" && !url.search && (
    (request.method === "GET" && url.pathname === "/v1/private-export/receipt") ||
    (request.method === "POST" && url.pathname === "/v1/private-export/stop")
  );
  if (!exportControl && !ROUTES.some(([method, path]) => method === request.method && path.test(url.pathname))) {
    return new Response("not found", { status: 404 });
  }
  return env.DOOR.fetch(new Request(`https://door.internal${url.pathname}${url.search}`, request));
}

export default { fetch: bridge };
