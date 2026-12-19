// Bounded lifecycle for one child process owned by a test. Modeled on the #255 helper in
// test/count-store-pair.test.mjs (exit, never close; SIGKILL escalation), kept separate so that file stays untouched.
//
// State rules:
// - A spawn failure (no pid, e.g. ENOENT) is an 'error' seen before a pid exists. It settles the lifecycle as
//   "never started" and no exit is expected.
// - Once a pid exists, only an observed 'exit' event proves exit. A later 'error' (for example a failed kill) is
//   recorded in signalErrors and never settles exit.
// - Deadlines are absolute on performance.now(), so the escalation budget cannot be restarted by unrelated events.
// - Every stop path releases the owned stdout and stderr streams, including when exit was already observed before
//   stop was called. Release never waits for pipe EOF, because a descendant may hold the pipe open.
// - An exit that stays unconfirmed after SIGKILL is an explicit failure: startup cleanup throws, and the
//   registered teardown throws, so the test fails instead of passing over a live child.
import { spawn as nodeSpawn } from "node:child_process";
import { createInterface } from "node:readline";

const TIMED_OUT = Symbol("timed out");
const clock = () => performance.now();

// Resolves with the promise's value, or TIMED_OUT once the absolute `deadline` passes. An already-settled promise
// wins even at the deadline, because the race sees it before the zero-delay timer.
function until(promise, deadline) {
  let timer;
  const late = new Promise(ok => { timer = setTimeout(() => ok(TIMED_OUT), Math.max(0, deadline - clock())); });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
}

// Replaces every occurrence of each secret in `text`, so no bearer reaches a test message.
export function redact(text, secrets = []) {
  let out = String(text);
  for (const secret of secrets) if (secret) out = out.split(secret).join("[redacted]");
  return out;
}

export function pidAlive(pid) {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return error.code !== "ESRCH";
  }
}

export function startBoundedChild(t, bin, args, {
  env, graceMs = 2_000, killMs = 3_000, signal, spawnFn = nodeSpawn,
} = {}) {
  const child = spawnFn(bin, args, { env, stdio: ["ignore", "pipe", "pipe"] });
  const started = child.pid !== undefined; // a spawn failure has no pid
  let stderr = "";
  child.stderr.on("data", chunk => { if (stderr.length < 8_192) stderr += chunk; });
  child.stdout.on("error", () => {});
  child.stderr.on("error", () => {});

  const signalErrors = [];
  let spawnFailure;
  let exitStatus;
  let resolveExit;
  const exited = new Promise(ok => { resolveExit = ok; });
  child.on("error", error => {
    if (!started) {
      spawnFailure = error;
      resolveExit({ spawnFailure: error });
    } else {
      signalErrors.push(`ChildProcess error after spawn: ${error.message}`); // never settles exit
    }
  });
  child.on("exit", (code, exitSignal) => {
    exitStatus = { code, signal: exitSignal };
    resolveExit({ code, signal: exitSignal });
  });

  const pid = child.pid;
  const signalChild = sig => {
    try {
      if (!child.kill(sig)) signalErrors.push(`kill(${sig}) returned false`);
    } catch (error) {
      signalErrors.push(`kill(${sig}) threw: ${error.message}`);
    }
  };
  // Destroys, never drains to EOF: a descendant may hold the pipe open indefinitely.
  const releaseStreams = () => {
    child.stdout.destroy();
    child.stderr.destroy();
  };
  const report = (fields) => ({ started, pid, escalated: false, ...fields, problems: [...signalErrors] });

  let stopping;
  const stop = () => {
    stopping ??= (async () => {
      try {
        if (!started) {
          // ENOENT is emitted on a later tick. Wait for it within the budget before reporting.
          const settled = await until(exited, clock() + killMs);
          return report({ confirmed: settled !== TIMED_OUT, exited: settled !== TIMED_OUT,
            error: spawnFailure?.code, spawnFailure });
        }
        if (exitStatus) {
          // Exit was observed before stop was entered. Nothing to signal; release the pipes and report.
          return report({ confirmed: true, exited: true, code: exitStatus.code, signal: exitStatus.signal });
        }
        signalChild("SIGTERM");
        let outcome = await until(exited, clock() + graceMs);
        let escalated = false;
        if (outcome === TIMED_OUT) {
          escalated = true;
          signalChild("SIGKILL");
          outcome = await until(exited, clock() + killMs);
        }
        if (outcome === TIMED_OUT) {
          child.unref?.();
          signalErrors.push("exit not confirmed after SIGKILL");
          return report({ confirmed: false, exited: false, escalated });
        }
        return report({ confirmed: true, exited: true, escalated, code: outcome.code, signal: outcome.signal });
      } finally {
        releaseStreams();
      }
    })();
    return stopping;
  };

  // Teardown fails the test if exit is unconfirmed; a passing test never leaves a silent live child.
  const teardown = async () => {
    const outcome = await stop();
    if (!outcome.confirmed) {
      throw new Error(`receiver child ${pid} exit not confirmed; ${outcome.problems.join("; ")}`);
    }
    return outcome;
  };
  // Cleanup is registered at spawn, before any read or validation.
  t.after(teardown);
  if (t.signal) t.signal.addEventListener("abort", () => { void stop(); }, { once: true });
  if (signal) {
    if (signal.aborted) void stop();
    else signal.addEventListener("abort", () => { void stop(); }, { once: true });
  }

  // Reads the first stdout line within the budget and validates it. A failed read or validation stops the child
  // first, and a child that will not confirm exit makes the error say so explicitly.
  const announce = async (validate, budgetMs = 10_000) => {
    const rl = createInterface({ input: child.stdout });
    try {
      const line = await until(new Promise((ok, fail) => {
        rl.once("line", ok);
        rl.once("close", () => fail(new Error("child closed stdout before announcing")));
        exited.then(() => fail(new Error("child exited before announcing")));
      }), clock() + budgetMs);
      if (line === TIMED_OUT) throw new Error(`no startup line within ${budgetMs} ms`);
      return validate(line);
    } catch (error) {
      const outcome = await stop();
      const reason = outcome.spawnFailure ? `spawn failed: ${outcome.spawnFailure.code ?? outcome.spawnFailure.message}`
        : error.message;
      if (!outcome.confirmed) {
        throw Object.assign(new Error(`${reason}; child NOT stopped: exit not confirmed; ${outcome.problems.join("; ")}`),
          { cause: error, outcome });
      }
      throw Object.assign(new Error(`${reason}; child stopped (exited=${outcome.confirmed})`), { cause: error, outcome });
    } finally {
      rl.close();
      child.stdout.resume(); // readline pauses the stream; keep draining so a chatty child can not block
    }
  };

  return {
    child,
    pid,
    stop,
    teardown,
    announce,
    exited,
    stderrText: () => stderr,
    spawnError: () => spawnFailure,
    exitStatus: () => exitStatus,
    signalErrors: () => [...signalErrors],
  };
}
