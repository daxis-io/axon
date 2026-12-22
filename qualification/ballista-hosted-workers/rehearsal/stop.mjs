import worker, { StopStatus as RealStop } from "../stop.mjs";

export class StopStatus extends RealStop {
  async fetch(request) {
    const mode = await this.env.CONTROL.get("rehearsal-mode");
    const fault = await mode?.text();
    if (fault === "wrong-root" || fault === "unexpected-status") {
      return new Response(null, {
        status: fault === "wrong-root" ? 204 : 200,
        headers: {
          "x-axon-stop-root-v1":
            fault === "wrong-root"
              ? "r2://another-rehearsal-bucket/qualification/"
              : this.env.OUTPUT_URI_PREFIX,
        },
      });
    }
    if (fault === "stop-timeout") {
      await new Promise((resolve) => setTimeout(resolve, 1_500));
    }
    if (fault !== "unreadable") return super.fetch(request);
    const env = Object.create(this.env, {
      CONTROL: {
        value: {
          head: () => {
            throw new Error("injected_r2_head_failure");
          },
        },
      },
    });
    return new RealStop(this.ctx, env).fetch(request);
  }
}

export default worker;
