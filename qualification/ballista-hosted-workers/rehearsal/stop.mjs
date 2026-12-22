import worker, { StopStatus as RealStop } from "../stop.mjs";

export class StopStatus extends RealStop {
  async fetch(request) {
    const mode = await this.env.CONTROL.get("rehearsal-mode");
    if ((await mode?.text()) !== "unreadable") return super.fetch(request);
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
