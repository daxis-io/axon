import { WorkflowEntrypoint } from "cloudflare:workers";
import { expectRefusal } from "../expect-refusal.mjs";
import { allowance, owner, profile, refusalBody, target } from "./fixture.mjs";

/** @extends {WorkflowEntrypoint<{COUNT_DISPATCH: Fetcher, FIXTURE_COUNT_HMAC_KEY: string}>} */
export class SignedCountRefusal extends WorkflowEntrypoint {
  /**
   * @param {Readonly<import("cloudflare:workers").WorkflowEvent<unknown>>} _event
   * @param {import("cloudflare:workers").WorkflowStep} step
   */
  async run(_event, step) {
    return step.do("signed-count-admission-refusal", {
      retries: { limit: 0, delay: "1 second" },
      timeout: "3 seconds",
    }, async () => {
      const secret = this.env.FIXTURE_COUNT_HMAC_KEY;
      if (typeof secret !== "string" || secret.length !== 64 || !/^[0-9a-f]{64}$/.test(secret)) {
        throw new Error("invalid_fixture_signing_binding");
      }
      const bytes = new Uint8Array(32);
      for (let i = 0; i < bytes.length; i++) {
        bytes[i] = Number.parseInt(secret.slice(2 * i, 2 * i + 2), 16);
      }
      const key = await crypto.subtle.importKey("raw", bytes,
        { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
      const body = refusalBody();
      const signed = new TextEncoder().encode(`axon-count-dispatch-v1\n${owner}\n${profile}\n${allowance}\n${body}`);
      const signature = await crypto.subtle.sign("HMAC", key, signed);

      const response = await this.env.COUNT_DISPATCH.fetch(target, {
        method: "POST",
        redirect: "manual",
        headers: {
          "content-type": "application/json",
          "x-axon-count-signature-v1": Array.from(new Uint8Array(signature),
            byte => byte.toString(16).padStart(2, "0")).join(""),
          "x-axon-count-profile-sha256": profile,
          "x-axon-count-read-bytes": allowance,
        },
        body,
      });
      return expectRefusal(response, /** @type {const} */ ({ status: 403, error: "count_admission_missing" }));
    });
  }
}
