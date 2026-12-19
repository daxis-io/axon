// Real-port readiness for ONE container (the private door only; shared.js passes it as `mode.readiness`).
//
// Phases:
//   idle      no generation; the next caller starts one.
//   setup     one shared setup of a generation; overlapping callers join it (no second start).
//   ready     the generation is eligible for dispatch, unless a port error marked it unverified (then the next
//             caller re-probes this generation only; a start never repeats).
//   retiring  the generation is ineligible from the moment retirement begins. Retirement waits for every
//             dispatched forward on that generation to settle, then destroys, then waits for `running` to clear.
//
// Provider setup mutations (prepare, start, inactivity) run through ONE serial queue. A hung or late mutation
// therefore fences the next generation until it settles: a new generation never registers or starts while an
// older mutation is still pending, and an abandoned generation's queued mutations are skipped. Destroy is not
// queued behind setup, so a hung setup call cannot keep a started container running.
//
// Deadlines: every caller has one absolute cutoff (arrival + settings.overallMs). Every wait the caller
// performs (setup, teardown) and the final synchronous check before dispatch use that cutoff. Each health
// attempt is bounded by attemptMs and aborted when its generation is retired.
//
// Cancellation: a caller's abort is honoured only BEFORE dispatch (499, no forward). Once the application
// request is dispatched it is never aborted, replayed or reconciled here, and the caller's abort does not
// invalidate readiness or retire the container.
import { refuse } from "./lib.js";

export const notReady = () => refuse(503, "container_not_ready", { "retry-after": "5" });
export const cancelled = () => refuse(499, "request_cancelled");
const recordUnavailable = () => refuse(503, "start_record_unavailable", { "retry-after": "5" });
const stale = () => refuse(503, "container_config_stale", { "retry-after": "5" });
const START_RECORD_KEY = "start_state";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));

// A setup must settle (succeed, fail or retire) before any caller that waits on it reaches its own cutoff, so a
// caller never stops while the failed setup is still unrecorded. The setup's deadline is this much before the cutoff.
const SETTLE_GRACE_MS = 25;

// Resolves { value } | { timeout: true } | { failed: true } within `ms`. The underlying promise is never cancelled.
function within(promise, ms) {
  return new Promise((resolve) => {
    const timer = setTimeout(() => resolve({ timeout: true }), Math.max(0, ms));
    promise.then(
      (value) => { clearTimeout(timer); resolve({ value }); },
      () => { clearTimeout(timer); resolve({ failed: true }); },
    );
  });
}

// Resolves { value } | { cancelled: true } | { timeout: true } | { failed: true }; `cutoff` is absolute (epoch ms).
function until(promise, cutoff, signal) {
  return new Promise((resolve) => {
    let timer;
    const done = (outcome) => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      resolve(outcome);
    };
    const onAbort = () => done({ cancelled: true });
    timer = setTimeout(() => done({ timeout: true }), Math.max(0, cutoff - Date.now()));
    signal?.addEventListener("abort", onAbort, { once: true });
    promise.then((value) => done({ value }), () => done({ failed: true }));
  });
}

// settings: { overallMs, attemptMs, intervalMs, stopPollMs, stopBoundMs }.
// prepare(): intercept registration; resolves a refusal Response or null (rejects on failure).
// startContainer(): the one start (synchronous; throws if the provider refuses it).
export function createReadinessGate({ container, port, path, settings, prepare, startContainer, idleTimeoutMs, startRecord }) {
  let phase = "idle";
  let gen = null;      // the current generation
  let setup = null;    // the promise of the current setup or re-probe (phase "setup")
  let teardown = null; // the latch (phase "retiring"): resolves true once stopped and idle
  let chain = Promise.resolve(); // provider setup mutations, strictly serial
  let admitted = 0;    // callers between enter() and leave()

  const serial = (fn) => {
    const run = chain.then(fn);
    chain = run.then(() => {}, () => {});
    return run;
  };
  // A setup mutation of generation g runs only while g is still alive; an abandoned generation's work is skipped.
  const forGen = (g, fn) => serial(() => (g.aborted ? undefined : fn()));

  const newGeneration = (adopted = false) => ({ adopted, inactivityBound: false, deadline: 0, verified: false, started: false, aborted: false, controllers: new Set(), inFlight: 0, drained: [] });

  function abort(g) {
    g.aborted = true;
    for (const controller of g.controllers) controller.abort();
    g.controllers.clear();
  }

  const drained = (g) => (g.inFlight === 0 ? Promise.resolve() : new Promise((resolve) => g.drained.push(resolve)));

  const eligible = (g) => phase === "ready" && g === gen && !g.aborted && g.verified;

  // One health attempt. Resolves false on abort or timeout even when the port ignores the signal, so a late answer
  // from a timed-out or retired attempt has no effect.
  function attempt(g, ms) {
    const controller = new AbortController();
    g.controllers.add(controller);
    const timer = setTimeout(() => controller.abort(), ms);
    const aborted = new Promise((resolve) => controller.signal.addEventListener("abort", () => resolve(false), { once: true }));
    const answered = Promise.resolve()
      .then(async () => {
        if (!container.running) return false;
        const response = await container.getTcpPort(port).fetch(`http://container${path}`, { method: "GET", signal: controller.signal, redirect: "manual" });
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
    while (!g.aborted && container.running) {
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

  const fail = () => ({ ok: false, refusal: notReady() });

  async function writeStartRecord(g, record) {
    const { storage } = startRecord;
    const written = await within(forGen(g, async () => {
      if (typeof storage?.sync !== "function") return false;
      await storage.put(START_RECORD_KEY, record);
      // A reset immediately after start must still leave a cleanup alarm.
      if (record.state === "pending") await storage.setAlarm(Date.now() + idleTimeoutMs);
      await storage.sync();
      return true;
    }), g.deadline - Date.now());
    return written.value === true;
  }

  // The start, queued like every setup mutation. A generation aborted before its turn never starts.
  const startOnce = (g) => forGen(g, () => {
    if (startRecord && container.running) return "refused";
    try {
      startContainer();
      g.started = true;
      return "started";
    } catch {
      if (container.running) g.started = true; // a partial start is retired by the failure handling
      return "refused";
    }
  });

  async function runSetup(g, fresh) {
    const remaining = () => g.deadline - Date.now();
    if (fresh) {
      const intercepts = await within(forGen(g, prepare), remaining());
      if (intercepts.timeout || intercepts.failed) return fail();
      if (intercepts.value === undefined) return fail(); // generation abandoned before its turn
      if (intercepts.value) return { ok: false, refusal: intercepts.value };
      // Invalidate any previous commit on disk before the provider can start a new process.
      if (startRecord && !await writeStartRecord(g, { state: "pending" })) {
        return { ok: false, refusal: recordUnavailable() };
      }
      const start = await within(startOnce(g), remaining());
      if (start.timeout || start.failed || start.value !== "started") return fail();
      if (typeof container.setInactivityTimeout === "function") {
        const inactive = await within(forGen(g, () => container.setInactivityTimeout(idleTimeoutMs)), remaining());
        if (inactive.timeout || inactive.failed) return fail();
      }
    }
    if (g.adopted && !g.inactivityBound && typeof container.setInactivityTimeout === "function") {
      // Cloudflare's inactivity timeout belongs to the DO instance, so a replacement must set it again.
      const inactive = await within(forGen(g, async () => {
        if (!container.running) return false;
        await container.setInactivityTimeout(idleTimeoutMs);
        return true;
      }), Math.min(settings.attemptMs, remaining()));
      g.inactivityBound = inactive.value === true;
    }
    if (!await probeReady(g)) return fail();
    if (fresh && startRecord && !await writeStartRecord(g, { state: "committed", fingerprint: startRecord.fingerprint })) {
      return { ok: false, refusal: recordUnavailable() };
    }
    return { ok: true };
  }

  // `deadline` is the initiating caller's absolute cutoff. Every later waiter arrived after it, so its cutoff is
  // later: the setup always settles no later than any waiter's cutoff.
  function beginSetup(g, fresh, deadline) {
    g.deadline = deadline - SETTLE_GRACE_MS;
    phase = "setup";
    gen = g;
    setup = runSetup(g, fresh).then((result) => {
      if (result.ok) {
        g.verified = true;
        gen = g;
        phase = "ready";
      } else if (g.adopted) {
        // Keep the recovery state so an alarm can clean up even when the port never came up.
        g.verified = false;
        phase = "ready";
      } else {
        abort(g);
        if (g.started) {
          retire(); // started but not ready: the same handling as any post-start failure
        } else {
          phase = "idle";
          gen = null;
        }
      }
      return result;
    });
    return setup;
  }

  // Ineligible immediately. Waits for dispatched forwards, then destroys, then waits for `running` to clear.
  // Returns the latch; a failed attempt leaves the phase retiring and the next caller retires again.
  function retire() {
    if (teardown) return teardown;
    const g = gen;
    if (g) abort(g);
    phase = "retiring";
    teardown = (async () => {
      if (g) await drained(g);
      await Promise.resolve().then(() => container.destroy());
      const bound = Date.now() + settings.stopBoundMs;
      while (container.running) {
        if (Date.now() >= bound) throw new Error("container still running after destroy");
        await sleep(settings.stopPollMs);
      }
    })().then(
      () => { phase = "idle"; gen = null; teardown = null; return true; },
      () => { teardown = null; return false; },
    );
    return teardown;
  }

  // Admission for one caller. Each turn waits on exactly one shared thing, or returns.
  async function admit(ticket) {
    for (let turn = 0; turn < 8; turn++) {
      if (ticket.signal?.aborted) return { refusal: cancelled() };
      if (Date.now() >= ticket.cutoff) return { refusal: notReady() };
      if (phase === "idle") {
        if (container.running && startRecord) beginSetup(newGeneration(true), false, ticket.cutoff);
        else if (container.running) retire();
        else beginSetup(newGeneration(), true, ticket.cutoff); // synchronous: overlapping callers see "setup" next
        continue;
      }
      if (phase === "setup") {
        // Every waiter keeps its own absolute cutoff, including one that joins a setup started by a newer ticket.
        // The setup itself does not depend on this wait: its outcome and any retirement run from its own promise.
        const outcome = await until(setup, ticket.cutoff, ticket.signal);
        if (outcome.cancelled) return { refusal: cancelled() };
        if (outcome.timeout || outcome.failed) return { refusal: notReady() };
        if (!outcome.value.ok) return { refusal: outcome.value.refusal.clone() };
        continue;
      }
      if (phase === "ready") {
        if (!container.running) {
          phase = "idle"; // stopped by the provider (sleep): nothing to retire
          gen = null;
          continue;
        }
        if (eligible(gen)) {
          const generation = gen;
          if (generation.adopted && !ticket.control) {
            const outcome = await until(
              Promise.resolve().then(() => startRecord.storage.get(START_RECORD_KEY)), ticket.cutoff, ticket.signal,
            );
            if (outcome.cancelled) return { refusal: cancelled() };
            if (outcome.timeout) return { refusal: notReady() };
            const record = outcome.value;
            if (record?.state !== "committed" || record.fingerprint !== startRecord.fingerprint) return { refusal: stale() };
            if (!generation.inactivityBound) return { refusal: notReady() };
          }
          return { generation };
        }
        beginSetup(gen, false, ticket.cutoff); // a port error after readiness: re-probe this generation, no start
        continue;
      }
      // phase === "retiring"
      const latch = teardown ?? retire();
      const outcome = await until(latch, ticket.cutoff, ticket.signal);
      if (outcome.cancelled) return { refusal: cancelled() };
      if (outcome.value === true) continue; // stopped: re-read the phase (another waiter may have begun a setup)
      return { refusal: notReady() };
    }
    return { refusal: notReady() };
  }

  return {
    enter(signal, control = false) {
      admitted++;
      return { signal, control, cutoff: Date.now() + settings.overallMs };
    },
    leave() {
      admitted--;
    },
    admit,
    // The final synchronous check, called with no await before the dispatch. Returns null when the forward may
    // be dispatched (and registers it on the generation), or the refusal Response.
    beginForward(ticket, g) {
      if (ticket.signal?.aborted) return cancelled(); // pre-dispatch cancellation: 499, nothing sent
      if (Date.now() >= ticket.cutoff) return notReady();
      if (!eligible(g) || !container.running) return notReady();
      g.inFlight++;
      return null;
    },
    // Called after the dispatched forward settles (either way).
    endForward(g) {
      g.inFlight--;
      if (g.inFlight === 0) for (const resolve of g.drained.splice(0)) resolve();
    },
    // A dispatched forward failed. Readiness is invalidated only by a port failure the caller did not cause.
    forwardFailed(g, callerAborted) {
      if (!callerAborted && phase === "ready" && g === gen) g.verified = false;
    },
    // The idle alarm: "busy" while any caller is admitted or a setup runs (the caller reschedules).
    async alarm() {
      if (admitted > 0 || phase === "setup") return "busy";
      // A pending destroy still fences any later start, even after running clears.
      if (!container.running && !teardown) {
        phase = "idle";
        gen = null;
        return "settled";
      }
      if (startRecord) {
        if (phase === "idle") {
          const adopted = newGeneration(true);
          await beginSetup(adopted, false, Date.now() + settings.overallMs);
          if (admitted > 0 || gen !== adopted || phase !== "ready") return "busy";
        }
        // The provider can stop an adopted process on inactivity without relying on this DO's
        // incomplete in-flight count. Fall back to fenced retirement only if that bound failed.
        if (phase === "ready" && gen.adopted && (gen.inactivityBound || !container.running)) return "settled";
        const stopped = await within(retire(), settings.stopBoundMs);
        // Let the platform retry failed alarms. A pending destroy stays fenced even across
        // retries in this instance, so a late destroy cannot stop a replacement started here.
        if (stopped.value !== true) throw new Error("private coordinator cleanup did not complete");
        return "settled";
      }
      await retire();
      return "settled";
    },
  };
}
