// Trial entry adapter for #186's hosted or loopback front door. Its classes own all execution.
import { authorized, COORDINATOR_HEADER, MAX_QUERY_BYTES, readLimited, refuse } from "./lib.js";

export function syntheticDoor(door, gate) {
  return {async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz" || url.pathname === "/native/healthz") return door.fetch(request, env);
    const expiry = Number(env.SYNTHETIC_EXPIRES_AT_MS);
    const now = Date.now();
    if (!Number.isSafeInteger(expiry) || expiry <= now || expiry - now > 86400000)
      return refuse(503, "hosted_not_authorized");
    if (url.pathname.startsWith("/native/")) return gate(env) || door.fetch(request, env);
    if (!authorized(request, env.COORDINATOR_SECRET, COORDINATOR_HEADER)) return refuse(401, "unauthorized");
    const refused = gate(env);
    if (refused) return refused;
    const route = /^\/synthetic\/v1\/([a-f0-9]{64})\/([a-f0-9]{64})\/queries$/.exec(url.pathname);
    if (!route || request.method !== "POST") return refuse(404, "not_found");
    const [, snapshot, manifest] = route;
    const expected = snapshot + "=" + env.TABLE_URI_PREFIX + manifest + "/" + snapshot + "/";
    if (!/^r2:\/\/[a-z0-9-]+\/synthetic-orders-v1\/$/.test(env.TABLE_URI_PREFIX) ||
        !/^[a-f0-9]{64}$/.test(env.SYNTHETIC_PROFILE_SHA256 ?? "") ||
        request.headers.get("x-axon-synthetic-profile") !== env.SYNTHETIC_PROFILE_SHA256 ||
        request.headers.get("x-axon-synthetic-expiry") !== String(expiry) ||
        !env.TABLES_CATALOG?.split(",").includes(expected) ||
        Number(request.headers.get("x-axon-spend-cap")) !== Number(env.SYNTHETIC_SPEND_CAP_USD) ||
        request.headers.get("x-axon-stop-owner") !== env.SYNTHETIC_STOP_OWNER) return refuse(503, "hosted_not_authorized");
    const body = await readLimited(request, MAX_QUERY_BYTES);
    if (body === null) return refuse(413, "body_too_large");
    let query;
    try {query = JSON.parse(body);} catch {return refuse(400, "invalid_request");}
    if (!query || !Number.isSafeInteger(query.deadline_at_ms) || query.deadline_at_ms > expiry ||
        query.deadline_at_ms <= Date.now()) return refuse(504, "deadline_exceeded");
    if (query.query?.kind !== "aggregate" || query.query.spec?.input?.table !== snapshot) return refuse(400, "invalid_request");
    url.pathname = "/v1/queries";
    return door.fetch(new Request(url, {method:"POST",headers:request.headers,body}), env);
  }};
}
