import { WorkflowEntrypoint } from "cloudflare:workers";
import { expectRefusal } from "./expect-refusal.mjs";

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
      return expectRefusal(response, /** @type {const} */ ({ status: 404, error: "not_found" }));
    });
  }
}
