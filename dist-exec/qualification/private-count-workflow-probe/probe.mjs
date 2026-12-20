import { WorkflowEntrypoint } from "cloudflare:workers";

const EXPECTED_BODY = '{"error":"not_found"}';

/** @extends {WorkflowEntrypoint<Env>} */
export class PrivateCountProbe extends WorkflowEntrypoint {
  /**
   * @param {Readonly<import("cloudflare:workers").WorkflowEvent<unknown>>} event
   * @param {import("cloudflare:workers").WorkflowStep} step
   * @returns {Promise<{status: 404, error: "not_found"}>}
   */
  async run(event, step) {
    return step.do("private-count-transport", {
      retries: { limit: 0, delay: "1 second" },
      timeout: "3 seconds",
    }, async () => {
      console.log("private-count-transport", event.instanceId);
      const response = await this.env.COUNT_DISPATCH.fetch(
        "http://axon-count-dispatch.invalid/v3/count",
        { method: "GET", redirect: "manual" },
      );
      if (response.status !== 404 || !response.body ||
          response.headers.get("content-type")?.split(";")[0].trim().toLowerCase() !== "application/json") {
        throw new Error("unexpected_dispatch_response");
      }

      // Compare the pinned bytes without buffering an arbitrary reply.
      let offset = 0;
      for await (const chunk of response.body) {
        for (const byte of chunk) {
          if (offset === EXPECTED_BODY.length || byte !== EXPECTED_BODY.charCodeAt(offset++)) {
            throw new Error("unexpected_dispatch_response");
          }
        }
      }
      if (offset !== EXPECTED_BODY.length) throw new Error("unexpected_dispatch_response");
      return /** @type {const} */ ({ status: 404, error: "not_found" });
    });
  }
}
