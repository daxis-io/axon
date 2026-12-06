// TEST-ONLY router for scripts/e2e-fanout.sh. Never deploy this Worker.
//
// `wrangler dev` serves one Worker per port, and two `wrangler dev` sessions never share local
// R2 storage. To give two leaf Workers ONE shared output bucket, the script runs one session with
// three Workers: this primary router and the two leaf Workers (`leaf-0`, `leaf-1`, the same
// wasm build, separate isolates with their own admission gates), which all bind the same local
// buckets. The router forwards `/leaf-0/<route>` and `/leaf-1/<route>` to the leaves, and
// `/front-door/<route>` to the front door Worker when it is bound, over service bindings; the leaf client treats `http://host:port/leaf-N` as each endpoint's base path.
// Miniflare's local S3 endpoint (`/cdn-cgi/local/r2/s3/...`) is answered by Miniflare before this
// Worker runs.
const json = (value, status) =>
  new Response(JSON.stringify(value), { status, headers: { "content-type": "application/json" } });

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") return new Response("ok");
    // The coordinator front door Worker (crates/front-door/worker), when the session runs it.
    const door = url.pathname.match(/^\/front-door(\/.*)$/);
    if (door && env.FRONT_DOOR) {
      const inner = new URL(request.url);
      inner.pathname = door[1];
      return env.FRONT_DOOR.fetch(new Request(inner, request));
    }
    const match = url.pathname.match(/^\/(leaf-[01])(\/.*)$/);
    if (!match) return json({ error: "not_found" }, 404);
    const leaf = match[1] === "leaf-0" ? env.LEAF_0 : env.LEAF_1;
    const inner = new URL(request.url);
    inner.pathname = match[2];
    return leaf.fetch(new Request(inner, request));
  },
};
