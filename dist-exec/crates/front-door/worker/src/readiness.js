// Real-port readiness for ONE container (the private door only; shared.js passes it as `mode.readiness`).
//
// A caller is forwarded only through a live generation: the intercepts are registered, then the one start,
// then the container's own port answers GET <path> with 2xx. Phases:
//   idle      no generation; the next caller starts one (intercepts -> start -> inactivity -> probe)
//   setup     one shared setup in flight; overlapping callers join it (no second start)
//   ready     the generation is eligible; a port error after readiness only re-probes it (no start)
//   retiring  the generation is INELIGIBLE from the moment retire() runs; the destroy and the wait for
//             `running` to clear form one latch. Callers wait on it (bounded by their own deadline) and
//             adopt nothing until it settles to idle. A failed or hung teardown stays retiring.
//
// Bounds: every pre-forward step of a setup shares one generation deadline (settings.overallMs). A caller's
// own wait is bounded by its arrival + settings.overallMs. Each health attempt is bounded by attemptMs and
// aborted when its generation is retired or aborted, so a late 200 is never accepted. A caller cancellation
// only ends that caller's wait; it never touches the shared setup, the generation or the container.
import { refuse } from "./lib.js";

export const notReady = () => refuse(503, "container_not_ready", { "retry-after": "5" });
export const cancelled = () => refuse(499, "request_cancelled");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));

// Resolves { value } | { timeout: true } | { failed: true } within `ms`; the timer is always cleared.
function within(promise, ms) {
  return new Promise((resolve) => {
    const timer = setTimeout(() => resolve({ timeout: true }), Math.max(0, ms));
    promise.then(
      (value) => { clearTimeout(timer); resolve({ value }); },
      () => { clearTimeout(timer); resolve({ failed: true }); },
    );
  });
}

// Waits for `promise` until `deadline` (null: no timer, the promise is bounded by its own owner) or the caller's
// signal; never cancels `promise` itself.
function forCaller(promise, deadline, signal) {
  return new Promise((resolve) => {
    let timer;
    const done = (outcome) => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      resolve(outcome);
    };
    const onAbort = () => done({ cancelled: true });
    if (deadline !== null) timer = setTimeout(() => done({ timeout: true }), Math.max(0, deadline - Date.now()));
    signal?.addEventListener("abort", onAbort, { once: true });
    promise.then((value) => done({ value }), () => done({ failed: true }));
  });
}

// settings: { overallMs, attemptMs, intervalMs, stopPollMs, stopBoundMs }.
// prepare(): intercept registration, resolves a refusal Response or null (rejects on failure).
// startContainer(): the one start (synchronous; throws if the provider refuses it).
export function createReadinessGate({ container, port, path, settings, prepare, startContainer, idleTimeoutMs }) {
  let phase = "idle";
  let gen = null;      // the current generation (eligible only while phase is "ready")
  let setup = null;    // the shared setup or re-probe promise (phase "setup")
  let teardown = null; // the latch (phase "retiring"): resolves true once stopped and idle
  let inflight = 0;

  const newGeneration = () => ({ deadline: 0, verified: false, started: false, aborted: false, controllers: new Set() });

  // Marks a generation dead and aborts every health attempt still in flight for it.
  function abort(g) {
    g.aborted = true;
    for (const controller of g.controllers) controller.abort();
    g.controllers.clear();
  }

  const eligible = (g) => phase === "ready" && g === gen && !g.aborted && g.verified;

  // One health attempt. Resolves false on abort or timeout even when the port ignores the signal, so a late
  // answer from a timed-out or retired attempt has no effect.
  function attempt(g, ms) {
    const controller = new AbortController();
    g.controllers.add(controller);
    const timer = setTimeout(() => controller.abort(), ms);
    const aborted = new Promise((resolve) => controller.signal.addEventListener("abort", () => resolve(false), { once: true }));
    const answered = Promise.resolve()
      .then(() => container.getTcpPort(port).fetch(`http://container${path}`, { method: "GET", signal: controller.signal }))
      .then(async (response) => {
        const ok = response.ok;
        await response.text().catch(() => {});
        return ok;
      })
      .catch(() => false);
    return Promise.race([answered, aborted]).finally(() => {
      clearTimeout(timer);
      g.controllers.delete(controller);
    });
  }

  async function probeReady(g) {
    while (!g.aborted) {
      const remaining = g.deadline - Date.now();
      if (remaining <= 0) return false;
      const ok = await attempt(g, Math.min(settings.attemptMs, remaining));
      if (g.aborted) return false; // retired or failed while probing: never accept
      if (ok) return true;
      const wait = Math.min(settings.intervalMs, g.deadline - Date.now());
      if (wait > 0) await sleep(wait);
    }
    return false;
  }

  async function runSetup(g, fresh) {
    if (fresh) {
      // Intercepts first, all bounded by the generation deadline. Nothing starts unless they all succeed.
      const intercepts = await within(Promise.resolve().then(prepare), g.deadline - Date.now());
      if (intercepts.timeout || intercepts.failed) return { ok: false, refusal: notReady() };
      if (intercepts.value) return { ok: false, refusal: intercepts.value };
      try {
        startContainer();
        g.started = true;
      } catch {
        if (container.running) g.started = true; // a partial start is stopped by the failure handling
        return { ok: false, refusal: notReady() };
      }
      // Anything after an actual start that fails or times out is retired by the caller of runSetup.
      if (typeof container.setInactivityTimeout === "function") {
        const inactive = await within(Promise.resolve().then(() => container.setInactivityTimeout(idleTimeoutMs)), g.deadline - Date.now());
        if (inactive.timeout || inactive.failed) return { ok: false, refusal: notReady() };
      }
    }
    if (await probeReady(g)) return { ok: true };
    return { ok: false, refusal: notReady() };
  }

  function beginSetup(g, fresh) {
    g.deadline = Date.now() + settings.overallMs;
    phase = "setup";
    if (fresh) gen = g;
    setup = runSetup(g, fresh).then((result) => {
      if (result.ok) {
        g.verified = true;
        gen = g;
        phase = "ready";
      } else {
        abort(g);
        if (g.started) {
          retire(); // started but not ready: same handling as any post-start failure
        } else {
          phase = "idle";
          gen = null;
        }
      }
      return result;
    });
    return setup;
  }

  // Ineligible immediately, before any destroy. Returns the latch; re-issued if a previous attempt failed.
  function retire() {
    if (teardown) return teardown;
    if (gen) abort(gen);
    phase = "retiring";
    const stopped = Promise.resolve()
      .then(() => container.destroy())
      .then(async () => {
        const until = Date.now() + settings.stopBoundMs;
        while (container.running) {
          if (Date.now() >= until) throw new Error("container still running after destroy");
          await sleep(settings.stopPollMs);
        }
      });
    teardown = stopped.then(
      () => { phase = "idle"; gen = null; teardown = null; return true; },
      () => { teardown = null; return false; }, // phase stays "retiring": not stopped, not adoptable
    );
    return teardown;
  }

  // The caller's admission. Each loop turn waits on exactly one shared thing, or returns.
  async function admit(signal) {
    const deadline = Date.now() + settings.overallMs;
    for (let turn = 0; turn < 8; turn++) {
      if (signal?.aborted) return { refusal: cancelled() };
      if (phase === "idle") {
        if (container.running) {
          retire(); // a container this gate does not own is running: stop it before any start
        } else {
          beginSetup(newGeneration(), true); // synchronous: overlapping callers see "setup" next
        }
        continue;
      }
      if (phase === "setup") {
        // No caller timer: the setup settles by its own generation deadline, which began no later than this
        // caller's arrival, so the caller's budget holds. A separate caller timer could fire first and leave the
        // container un-retired when the caller returns.
        const outcome = await forCaller(setup, null, signal);
        if (outcome.cancelled) return { refusal: cancelled() };
        if (outcome.failed || !outcome.value.ok) return { refusal: (outcome.value?.refusal ?? notReady()).clone() };
        continue;
      }
      if (phase === "ready") {
        if (!container.running) {
          phase = "idle"; // stopped (provider sleep): nothing to tear down
          gen = null;
          continue;
        }
        if (eligible(gen)) return { generation: gen };
        beginSetup(gen, false); // a port error after readiness: re-probe this generation only
        continue;
      }
      // phase === "retiring"
      const latch = teardown ?? retire();
      const outcome = await forCaller(latch, deadline, signal);
      if (outcome.cancelled) return { refusal: cancelled() };
      // true: the container is stopped; re-read the phase (the first waiter may already have begun a setup).
      if (outcome.value === true) continue;
      return { refusal: notReady() };
    }
    return { refusal: notReady() };
  }

  return {
    enter() { inflight++; },
    leave() { inflight--; },
    admit,
    eligible,
    // A caller's forward failed for a reason other than its own cancellation: re-probe before the next forward.
    portFailed(g) {
      if (phase === "ready" && g === gen) g.verified = false;
    },
    // The idle alarm. "busy" while any caller is admitted or a setup runs; the caller reschedules.
    async alarm() {
      if (inflight > 0 || phase === "setup") return "busy";
      if (phase === "idle" && !container.running) return "settled";
      if (phase === "ready" && !container.running) {
        phase = "idle";
        gen = null;
        return "settled";
      }
      await retire();
      return "settled";
    },
  };
}
