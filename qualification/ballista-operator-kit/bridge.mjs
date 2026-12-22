import { readLimitedBytes } from "../../dist-exec/crates/front-door/worker/src/lib.js";

const authority = /^127\.0\.0\.1(?::18787)?$/;
const executionId = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const id = request.headers.get("x-axon-execution-id");
    const secret = request.headers.get("x-axon-door-secret");
    if (
      url.origin !== "http://127.0.0.1:18787" ||
      !authority.test(request.headers.get("host") ?? "127.0.0.1:18787") ||
      url.pathname !== "/v1/query" ||
      url.search ||
      !["GET", "POST"].includes(request.method) ||
      request.headers.has("upgrade") ||
      request.headers.has("transfer-encoding") ||
      request.headers.has("forwarded") ||
      request.headers.has("x-forwarded-host") ||
      (request.headers.get("content-length") ?? "0") !== "0" ||
      !executionId.test(id ?? "") ||
      !secret ||
      secret.length > 128
    )
      return new Response(null, { status: 400 });

    if (
      request.body &&
      (await readLimitedBytes(request, 0, AbortSignal.timeout(1_000))) === null
    ) {
      return new Response(null, { status: 400 });
    }
    return env.DOOR.fetch("https://door.internal/v1/query", {
      method: request.method,
      headers: { "x-axon-execution-id": id, "x-axon-door-secret": secret },
      redirect: "manual",
    });
  },
};
