// Bounded lifecycle for one child process owned by a test. Modeled on the #255 helper in
// test/count-store-pair.test.mjs (exit, never close; absolute deadlines; SIGKILL escalation), kept separate so that
// file stays untouched. Cleanup is registered at spawn, before any read or validation. A spawn failure (ENOENT)
// and an exit are observed as separate outcomes. stop() is idempotent, never awaits stdio close, and reports
// whether exit was confirmed instead of hanging on pipes a descendant still holds open.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

const TIMED_OUT = Symbol("timed out");
const settle = (promise, ms) => {
  let timer;
  const late = new Promise(ok => { timer = setTimeout(() => ok(TIMED_OUT), ms); });
  return Promise.race([promise, late]).finally(() => clearTimeout(timer));
};

// Replaces every occurrence of each secret in `text`; used so no bearer reaches a test message.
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

export function startBoundedChild(t, bin, args, { env, graceMs = 2_000, killMs = 3_000, signal } = {}) {
  const child = spawn(bin, args, { env, stdio: ["ignore", "pipe", "pipe"] });
  const problems = [];
  let stderr = "";
  child.stderr.on("data", chunk => { if (stderr.length < 8_192) stderr += chunk; });
  child.stdout.on("error", () => {});
  child.stderr.on("error", () => {});

  // Spawn failure and exit are separate outcomes. A failed spawn never emits a usable exit status.
  let spawnError;
  let exitStatus;
  let settled;
  const exited = new Promise(ok => { settled = ok; });
  child.once("error", error => { spawnError = error; settled({ error }); });
  child.once("exit", (code, exitSignal) => { exitStatus = { code, signal: exitSignal }; settled(exitStatus); });

  const pid = child.pid;
  const running = () => spawnError === undefined && exitStatus === undefined && pid !== undefined;
  let stopping;
  const stop = () => {
    stopping ??= (async () => {
      if (!running()) {
        // A spawn failure never started a process, and its 'error' arrives on a later tick, so wait for the
        // settled outcome before reporting. Neither case needs a signal.
        await settle(exited, killMs);
        child.stdout.destroy();
        child.stderr.destroy();
        return {
          started: pid !== undefined, exited: true, escalated: false, pid,
          code: exitStatus?.code, signal: exitStatus?.signal, error: spawnError?.code, problems,
        };
      }
      child.kill("SIGTERM");
      let outcome = await settle(exited, graceMs);
      let escalated = false;
      if (outcome === TIMED_OUT) {
        escalated = true;
        if (!child.kill("SIGKILL")) problems.push("kill(SIGKILL) returned false");
        outcome = await settle(exited, killMs);
      }
      child.stdout.destroy();
      child.stderr.destroy();
      if (outcome === TIMED_OUT) {
        child.unref();
        problems.push("exit not confirmed after SIGKILL");
        return { started: true, exited: false, escalated, pid, problems };
      }
      return { started: true, exited: true, escalated, pid, code: outcome.code, signal: outcome.signal, problems };
    })();
    return stopping;
  };

  // Cleanup is registered before any read or validation, so an early throw still stops the child.
  t.after(stop);
  if (t.signal) t.signal.addEventListener("abort", () => { void stop(); }, { once: true });
  if (signal) {
    if (signal.aborted) void stop();
    else signal.addEventListener("abort", () => { void stop(); }, { once: true });
  }

  // Reads the first stdout line by an absolute deadline, then validates it. A failed read or validation
  // stops the child before the error is rethrown, so a live malformed child never outlives the test step.
  const announce = async (validate, budgetMs = 10_000) => {
    const rl = createInterface({ input: child.stdout });
    try {
      const line = await settle(new Promise((ok, fail) => {
        rl.once("line", ok);
        rl.once("close", () => fail(new Error("child closed stdout before announcing")));
        if (!running()) fail(new Error("child is not running"));
        else exited.then(() => fail(new Error("child exited before announcing")));
      }), budgetMs);
      if (line === TIMED_OUT) throw new Error(`no startup line within ${budgetMs} ms`);
      return validate(line);
    } catch (error) {
      const outcome = await stop();
      const reason = spawnError ? `spawn failed: ${spawnError.code ?? spawnError.message}` : error.message;
      throw Object.assign(new Error(`${reason}; child stopped (exited=${outcome.exited})`), { cause: error, outcome });
    } finally {
      rl.close();
      child.stdout.resume(); // readline pauses the stream; keep draining so a chatty child can not block on a full pipe
    }
  };

  return {
    child,
    pid,
    stop,
    announce,
    exited,
    running,
    stderrText: () => stderr,
    spawnError: () => spawnError,
    exitStatus: () => exitStatus,
  };
}
