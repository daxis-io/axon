import { DurableObject } from "cloudflare:workers";
import {
  json,
  readLimitedBytes,
  refuse,
} from "../../dist-exec/crates/front-door/worker/src/lib.js";
import { doorRequest, stopError, typedAnswer } from "./contract.mjs";
import { LEAF_HOST } from "./outbound.mjs";
import { observePorts } from "./observe.mjs";

export { ScanOutbound } from "./outbound.mjs";

const RUN = "run";
const READY_MS = 60_000;
const QUERY_MS = 40_000;
const POLL_MS = 400;
const SHUTDOWN_MS = 6_000;
const DESTROY_MS = 10_000;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const failure = (reason) => ({ ok: false, reason });
const imageFailures = new Set([
  "client_start",
  "client_output_mismatch",
  "client_exit_status",
  "client_signal",
  "scan_failed",
  "scan_deadline",
  "query_deadline",
  "shutdown",
]);

function present(run) {
  if (!run) return refuse(404, "no_claim");
  return json(run, run.answer ? (run.answer.ok ? 200 : 503) : 202);
}

// A fixed local request, built without the caller's URL, headers or body.
async function containerCall(container, operation, timeout) {
  const [method, url] = {
    health: ["GET", "http://container/healthz"],
    query: ["POST", "http://container/query"],
    result: ["GET", "http://container/result"],
  }[operation];
  const signal = AbortSignal.timeout(Math.max(1, timeout));
  let timer;
  try {
    return await Promise.race([
      (async () => {
        const response = await container
          .getTcpPort(8080)
          .fetch(url, { method, signal, redirect: "manual" });
        if (operation !== "result" || response.status === 202) {
          await response.body?.cancel();
          return { status: response.status };
        }
        const bytes = await readLimitedBytes(response, 4096, signal);
        const body =
          bytes === null ? null : JSON.parse(new TextDecoder().decode(bytes));
        return { status: response.status, body };
      })(),
      new Promise((_, reject) => {
        timer = setTimeout(
          () => reject(new Error("container_deadline")),
          timeout,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export class Door extends DurableObject {
  hardStopMs = 300_000;
  running = false;
  stopping = false;
  forcing = false;
  exited = false;
  expired = false;
  pollCount = 0;
  lastPollAt = 0;
  maxPollGapMs = 0;

  constructor(ctx, env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      let run;
      try {
        run = await ctx.storage.get(RUN);
      } catch {
        // A failed startup read must not keep a surviving Container running.
        if (ctx.container?.running)
          await this.terminate("recovery", "execution_interrupted");
        return;
      }
      if (run && !run.shutdown?.finishedAt) {
        const reason =
          Date.now() >= run.hardStopAt ? "hard_stop" : "execution_interrupted";
        await this.terminate("recovery", reason);
      }
    });
  }

  update(change) {
    return this.ctx.storage.transaction(async (tx) => {
      const run = await tx.get(RUN);
      if (!run) return;
      const result = change(run);
      await tx.put(RUN, run);
      return result;
    });
  }

  async read(id) {
    const run = await this.ctx.storage.get(RUN);
    return present(run?.id === id ? run : null);
  }

  async begin(id) {
    const existing = await this.ctx.storage.get(RUN);
    if (existing)
      return existing.id === id
        ? present(existing)
        : refuse(409, "already_claimed");
    const stopped = await stopError(this.env);
    if (stopped) return refuse(503, stopped);
    const container = this.ctx.container;
    if (
      !container ||
      !this.env.LEAF_SHARED_SECRET ||
      !this.env.LEAF ||
      !this.ctx.exports.ScanOutbound
    ) {
      return refuse(503, "bindings_unavailable");
    }
    const claim = await this.ctx.storage.transaction(async (tx) => {
      const previous = await tx.get(RUN);
      if (previous) return { previous };
      const claimedAt = Date.now();
      const hardStopAt = claimedAt + this.hardStopMs;
      await tx.put(RUN, { id, claimedAt, hardStopAt, scans: [] });
      await tx.setAlarm(hardStopAt);
      return { hardStopAt };
    });
    if (claim.previous) {
      return claim.previous.id === id
        ? present(claim.previous)
        : refuse(409, "already_claimed");
    }
    this.running = true;
    const work = this.execute(container, claim.hardStopAt);
    this.ctx.waitUntil(work);
    await work;
    return this.read(id);
  }

  async execute(container, hardStopAt) {
    let outcome = failure("start_failed");
    try {
      const interception = await container.interceptOutboundHttp(
        LEAF_HOST,
        this.ctx.exports.ScanOutbound({
          props: { door: this.ctx.id.toString() },
        }),
      );
      if (interception === false) return;
      const stopped = await stopError(this.env);
      if (stopped) {
        outcome = failure(stopped);
        return;
      }
      if (this.expired || Date.now() >= hardStopAt) {
        outcome = failure("hard_stop");
        return;
      }

      const startAt = Date.now();
      if (
        container.start({
          enableInternet: false,
          env: {},
          labels: { axon_ballista: this.ctx.id.toString() },
        }) === false
      )
        return;
      this.ctx.waitUntil(this.monitorExit(container));
      await this.update((run) => {
        run.startAt = startAt;
      });
      outcome = await this.query(container, startAt, hardStopAt);
    } catch {
      // Record only fixed failure codes. Container and binding errors can include infrastructure data.
    } finally {
      try {
        await this.save(outcome);
      } finally {
        this.running = false;
        if (!this.expired && Date.now() < hardStopAt) {
          await this.stopWithRetry("door");
        }
      }
    }
  }

  async query(container, startAt, hardStopAt) {
    const readyDeadline = Math.min(startAt + READY_MS, hardStopAt);
    while (!this.exited && !this.expired && Date.now() < readyDeadline) {
      let health;
      try {
        health = await containerCall(
          container,
          "health",
          Math.min(POLL_MS, readyDeadline - Date.now()),
        );
      } catch {
        // Startup includes the time before the first successful TCP connection.
      }
      if (health?.status === 200 && Date.now() < readyDeadline) {
        await this.update((run) => {
          run.readyAt = Date.now();
        });
        if (this.env.OBSERVE_BALLISTA_PORTS === "1") {
          this.ctx.waitUntil(
            observePorts(container).then(async (ports) => {
              await this.ctx.storage.put("port-observation", ports);
              console.log(
                JSON.stringify({ event: "ballista-port-observation", ports }),
              );
            }),
          );
        }
        return this.submit(container, hardStopAt);
      }
      await sleep(Math.max(0, Math.min(100, readyDeadline - Date.now())));
    }
    return failure(this.exited ? "container_exited" : "readiness_deadline");
  }

  async submit(container, hardStopAt) {
    const stopped = await stopError(this.env);
    if (stopped) return failure(stopped);
    if (this.exited || this.expired) return failure("container_exited");
    const queryAt = Date.now();
    const deadline = Math.min(queryAt + QUERY_MS, hardStopAt);
    await this.update((run) => {
      run.queryAt = queryAt;
    });
    try {
      if (this.exited || this.expired || Date.now() >= deadline)
        return failure("query_deadline");
      const submitted = await containerCall(
        container,
        "query",
        Math.min(1_000, deadline - Date.now()),
      );
      if (submitted.status !== 202) return failure("query_refused");
      while (!this.exited && !this.expired && Date.now() < deadline) {
        const polledAt = Date.now();
        if (this.lastPollAt) {
          this.maxPollGapMs = Math.max(
            this.maxPollGapMs,
            polledAt - this.lastPollAt,
          );
        }
        this.lastPollAt = polledAt;
        this.pollCount++;
        const result = await containerCall(
          container,
          "result",
          Math.min(POLL_MS, deadline - polledAt),
        );
        if (Date.now() >= deadline) break;
        if (this.exited) return failure("container_exited");
        if (result.status !== 202) {
          if (result.status === 200) {
            return typedAnswer(result.body)
              ? { ok: true, output: result.body }
              : failure("answer_mismatch");
          }
          return failure(
            imageFailures.has(result.body?.reason)
              ? result.body.reason
              : "result_refused",
          );
        }
        await sleep(
          Math.max(0, Math.min(polledAt + POLL_MS, deadline) - Date.now()),
        );
      }
      return failure(this.exited ? "container_exited" : "query_deadline");
    } catch {
      return failure(this.exited ? "container_exited" : "connection_lost");
    }
  }

  async save(outcome) {
    if (this.expired) return;
    const stopped = await stopError(this.env);
    await this.update((run) => {
      if (run.answer || this.expired || Date.now() >= run.hardStopAt) return;
      if (stopped) outcome = failure(stopped);
      else if (
        outcome.ok &&
        (run.scans.length !== 2 || run.scans.some((scan) => !scan.receipt?.ok))
      ) {
        outcome = failure("scan_evidence_missing");
      }
      run.answer = outcome;
      run.savedAt = Date.now();
      run.resultPolls = this.pollCount;
      run.maxPollGapMs = this.maxPollGapMs;
    });
  }

  async remember(change) {
    try {
      return await this.update(change);
    } catch {
      console.warn("ballista shutdown receipt unavailable");
    }
  }

  async monitorExit(container) {
    let code = 0;
    try {
      await container.monitor();
    } catch (error) {
      code = Number.isInteger(error?.exitCode) ? error.exitCode : null;
    }
    await this.recordExit(code);
  }

  async recordExit(code) {
    const forced = this.forcing;
    this.exited = true;
    await this.remember((run) => {
      run.exit = { code: forced ? null : code, forced, at: Date.now() };
    });
  }

  async admitScan(task) {
    const decision = await this.update((run) => {
      if (
        !this.running ||
        this.expired ||
        !run.queryAt ||
        run.answer ||
        this.exited ||
        Date.now() >= Math.min(run.queryAt + QUERY_MS, run.hardStopAt)
      )
        return "scan_inactive";
      if (run.scans.length >= 2) return "scan_limit";
      if (run.scans.some(({ partition }) => partition === task.partition))
        return "duplicate_partition";
      if (run.scans.length && run.scans[0].query_id !== task.query_id)
        return "scan_query_mismatch";
      run.scans.push({ ...task, admittedAt: Date.now() });
      return null;
    });
    return decision === undefined ? "scan_inactive" : decision;
  }

  async finishScan(partition, receipt) {
    await this.update((run) => {
      const scan = run.scans.find((entry) => entry.partition === partition);
      if (scan && !scan.receipt) scan.receipt = receipt;
    });
  }

  async shutdown(by) {
    this.stopping = true;
    try {
      const container = this.ctx.container;
      let termAt;
      if (container?.running) {
        try {
          container.signal(15);
        } catch {
          // An exit can race SIGTERM.
        }
        termAt = Date.now();
      }
      const mark = (change) =>
        this.remember((run) => {
          if (run.shutdown?.finishedAt && !container?.running) return;
          run.shutdown ??= { by, asked: false, at: Date.now() };
          return change(run.shutdown, run);
        });
      if (termAt !== undefined) {
        await mark((stop) => {
          stop.asked = true;
          stop.termAt = termAt;
        });
        await sleep(Math.max(0, termAt + SHUTDOWN_MS - Date.now()));
      }

      const exitedBeforeDestroy = !container?.running;
      const resumedForce = await mark((stop) => {
        if (stop.forceIntentAt !== undefined) return true;
        stop.exitedBeforeDestroy = exitedBeforeDestroy;
        if (!exitedBeforeDestroy) stop.forceIntentAt = Date.now();
        return false;
      });
      if (container?.running && !this.exited) {
        this.forcing = true;
        let timer;
        try {
          await Promise.race([
            container.destroy(),
            new Promise((_, reject) => {
              timer = setTimeout(
                () => reject(new Error("destroy_deadline")),
                DESTROY_MS,
              );
            }),
          ]);
        } finally {
          clearTimeout(timer);
        }
      }
      if (container?.running) throw new Error("container_still_running");
      await mark((stop, run) => {
        if (this.forcing || resumedForce) {
          run.exit ??= { code: null, forced: true, at: Date.now() };
        }
        stop.exitedBeforeDestroy = !run.exit?.forced;
        stop.finishedAt = Date.now();
      });
      await this.ctx.storage.deleteAlarm();
    } finally {
      this.stopping = false;
    }
  }

  async stopWithRetry(by) {
    try {
      await this.shutdown(by);
    } catch {
      // A failed reschedule rejects the event so the runtime retries an alarm.
      await this.ctx.storage.setAlarm(Date.now() + SHUTDOWN_MS);
    }
  }

  async terminate(by, reason) {
    // Start the stop independently of the terminal receipt write.
    const cleanup = this.stopWithRetry(by);
    const answer = this.remember((run) => {
      if (run.answer) return;
      run.answer = failure(reason);
      run.savedAt = Date.now();
    });
    try {
      await cleanup;
    } finally {
      await answer;
    }
  }

  async alarm() {
    this.expired = true;
    if (this.stopping) {
      await this.ctx.storage.setAlarm(Date.now() + SHUTDOWN_MS);
      return;
    }
    await this.terminate("alarm", "hard_stop");
  }
}

export default {
  async fetch(request, env) {
    const id = await doorRequest(request, env);
    if (id instanceof Response) return id;
    const door = env.DOOR.getByName("one");
    return request.method === "GET" ? door.read(id) : door.begin(id);
  },
};
