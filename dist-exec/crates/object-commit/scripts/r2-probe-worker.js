// TEST-ONLY bridge for scripts/r2-conditional-parity.sh: exposes a local R2 binding's
// conditional operations over loopback HTTP so the Rust protocol suite can run against
// `wrangler dev --local`. Never deploy this Worker.
//
// Two spellings of each precondition are selectable with `?variant=`:
//   struct  -> onlyIf: { etagDoesNotMatch: "*" } / { etagMatches: etag }
//   headers -> onlyIf: Headers { If-None-Match: * } / { If-Match: "etag" }
// put() returns null when R2 refuses a precondition.
const json = (value, status = 200) =>
  new Response(JSON.stringify(value), { status, headers: { "content-type": "application/json" } });

function condition(variant, kind, etag) {
  if (variant === "headers") {
    return kind === "absent"
      ? new Headers({ "if-none-match": "*" })
      : new Headers({ "if-match": `"${etag}"` });
  }
  return kind === "absent" ? { etagDoesNotMatch: "*" } : { etagMatches: etag };
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") return new Response("ok");
    if (!env.PROBE_SECRET || request.headers.get("x-probe-secret") !== env.PROBE_SECRET) {
      return json({ error: "unauthorized" }, 401);
    }
    const key = url.searchParams.get("key");
    const variant = url.searchParams.get("variant") ?? "struct";
    try {
      switch (url.pathname) {
        case "/put-if-absent": {
          const body = await request.arrayBuffer();
          const put = await env.BUCKET.put(key, body, { onlyIf: condition(variant, "absent") });
          if (put === null) {
            const head = await env.BUCKET.head(key);
            return json({ status: "exists", etag: head ? head.etag : null });
          }
          return json({ status: "created", etag: put.etag });
        }
        case "/put-if-match": {
          const body = await request.arrayBuffer();
          const etag = url.searchParams.get("etag");
          const put = await env.BUCKET.put(key, body, { onlyIf: condition(variant, "match", etag) });
          return json(put === null ? { status: "precondition_failed" } : { status: "updated", etag: put.etag });
        }
        case "/get": {
          // Bounded read: check the size from metadata before streaming any body.
          const max = Number(url.searchParams.get("max") ?? "0");
          const head = await env.BUCKET.head(key);
          if (head === null) return json({ status: "missing" }, 404);
          if (head.size > max) return json({ status: "too_large", size: head.size }, 413);
          const object = await env.BUCKET.get(key, { onlyIf: { etagMatches: head.etag } });
          if (object === null || !("body" in object)) {
            return json({ error: "changed between head and get" }, 503);
          }
          return new Response(object.body, { headers: { "x-etag": object.etag } });
        }
        case "/delete":
          await env.BUCKET.delete(key);
          return json({ status: "deleted" });
        case "/list": {
          const prefix = url.searchParams.get("prefix") ?? "";
          const objects = [];
          let cursor;
          do {
            const page = await env.BUCKET.list({ prefix, cursor });
            for (const o of page.objects) {
              objects.push({ key: o.key, size: o.size, uploaded_ms: o.uploaded.getTime() });
            }
            cursor = page.truncated ? page.cursor : undefined;
          } while (cursor);
          return json({ objects });
        }
        default:
          return json({ error: "not_found" }, 404);
      }
    } catch (e) {
      return json({ error: String(e && e.message ? e.message : e) }, 500);
    }
  },
};
