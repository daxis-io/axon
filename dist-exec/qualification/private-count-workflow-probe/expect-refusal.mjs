// Compare the pinned bytes without buffering or reporting an arbitrary reply.
/**
 * @template {{status: number, error: string}} Refusal
 * @param {Response} response
 * @param {Refusal} expected
 * @returns {Promise<Refusal>}
 */
export async function expectRefusal(response, expected) {
  const body = JSON.stringify({ error: expected.error });
  if (response.status !== expected.status || !response.body ||
      response.headers.get("content-type")?.split(";")[0].trim().toLowerCase() !== "application/json") {
    throw new Error("unexpected_dispatch_response");
  }

  let offset = 0;
  for await (const chunk of response.body) {
    for (const byte of chunk) {
      if (offset === body.length || byte !== body.charCodeAt(offset++)) {
        throw new Error("unexpected_dispatch_response");
      }
    }
  }
  if (offset !== body.length) throw new Error("unexpected_dispatch_response");
  return expected;
}
