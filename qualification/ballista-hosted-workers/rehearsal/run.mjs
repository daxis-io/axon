import assert from "node:assert/strict";
import { execFile, execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { closeSync, openSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { createServer, createConnection } from "node:net";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";
import { canonical } from "../../offline-width-one-worker-bridge/wire.mjs";
import expected from "../../ballista-width-one-bridge/setup/Expected.json" with { type: "json" };
import templates from "../../ballista-width-one-bridge/setup/bindings.json" with { type: "json" };
import { DOOR_HEADER, ID_HEADER } from "../contract.mjs";

const scratch = process.argv[2];
const local = "http://127.0.0.1:18787";
const bindings = JSON.parse(
  await readFile(join(scratch, "synthetic-bindings.json")),
);
const credential = bindings.LEAF_SHARED_SECRET;
const hash = (bytes) => createHash("sha256").update(bytes).digest("hex");
const docker = (...args) =>
  execFileSync("docker", args, {
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
    timeout: 12_000,
  }).trim();
const dockerAsync = (...args) =>
  promisify(execFile)("docker", args, { timeout: 12_000 });
const list = () =>
  docker("ps", "-aq", "--no-trunc").split("\n").filter(Boolean);
const inspect = (id) => JSON.parse(docker("inspect", id))[0];
const appPaths = new Set(["/opt/axon/bin/supervisor", "/qualify/probe"]);
const report = (event) => {
  const line = JSON.stringify(event);
  assert.ok(!line.includes(credential), "synthetic leaf credential in receipt");
  console.log(line);
};

const tests = [];
function test(name, run) {
  tests.push([name, run]);
}

async function until(label, fn, timeout = 100_000) {
  const max = Date.now() + timeout;
  while (Date.now() < max) {
    const result = await fn();
    if (result) return result;
    await sleep(100);
  }
  throw new Error(label + " timed out");
}

async function http(path, init = {}) {
  return fetch(local + path, {
    ...init,
    signal: AbortSignal.timeout(115_000),
    redirect: "manual",
  });
}

async function control(scenario, action, method = "POST", body) {
  const response = await http(`/${scenario}/_runner/${action}`, {
    method,
    body,
  });
  assert.ok(response.ok, "runner control refused");
  return response;
}

async function door(
  scenario,
  method = "POST",
  id = scenario,
  suffix = "/v1/query",
  extra = {},
) {
  const response = await http(`/${scenario}${suffix}`, {
    method,
    headers: { [DOOR_HEADER]: bindings.DOOR_SECRET, [ID_HEADER]: id, ...extra },
  });
  const raw = await response.text();
  assert.ok(
    !raw.includes(credential),
    "synthetic leaf credential in door response",
  );
  return { status: response.status, body: JSON.parse(raw) };
}

async function fixture(method = "PUT", pathFilter = () => true) {
  for (const object of expected.objects.filter((o) => pathFilter(o.path))) {
    const bytes = await readFile(
      new URL(
        `../../ballista-width-one-bridge/setup/fixture/${object.path}`,
        import.meta.url,
      ),
    );
    assert.equal(bytes.length, object.size);
    assert.equal(hash(bytes), object.sha256);
    const key = new URL(object.r2_uri).pathname.slice(1);
    await control(
      "fixture",
      "table?key=" + encodeURIComponent(key),
      method,
      method === "PUT" ? bytes : undefined,
    );
  }
}

async function prepare(mode = "") {
  await control("fixture", "mode", "PUT", mode);
  await control("fixture", "stop", "DELETE");
}

async function opened(caseName, before) {
  return until(
    caseName + " app",
    () => {
      for (const id of list().filter(
        (candidate) => !before.includes(candidate),
      )) {
        let data;
        try {
          data = inspect(id);
        } catch {
          continue;
        }
        if (appPaths.has(data.Path) && data.State.Running) return data;
      }
      return null;
    },
    65_000,
  );
}

function observe(app) {
  const child = spawn("docker", ["logs", "--follow", app.Id], {
    stdio: ["ignore", "pipe", "pipe"],
  });
  let raw = "";
  const add = (chunk) => {
    raw = (raw + chunk).slice(-98_304);
  };
  child.stdout.on("data", add);
  child.stderr.on("data", add);
  const closed = new Promise((resolve) => child.on("close", resolve));
  return {
    raw: () => raw,
    async finish() {
      await Promise.race([closed, sleep(1_000, undefined, { ref: false })]);
      child.kill();
      await closed;
      assert.ok(
        !raw.includes(credential),
        "synthetic leaf credential in app logs",
      );
      return raw
        .trim()
        .split("\n")
        .flatMap((line) => {
          try {
            return [JSON.parse(line)];
          } catch {
            return [];
          }
        });
    },
  };
}

async function finishLogs(observer) {
  const logs = await observer.finish();
  return logs.map(({ event, role, reason, elapsed_ms }) => ({
    event,
    role,
    reason,
    elapsed_ms,
  }));
}

function applyLimits(app) {
  // workerd currently requests unlimited Docker on-failure restarts.
  docker("update", "--restart=no", app.Id);
  assert.equal(inspect(app.Id).HostConfig.RestartPolicy.Name, "no");
  let applied = false;
  try {
    docker(
      "update",
      "--cpus",
      "0.5",
      "--memory",
      "4g",
      "--memory-swap",
      "4g",
      app.Id,
    );
    applied = true;
  } catch {
    // Local workerd does not set Docker limits. Some engines also refuse docker update.
  }
  if (applied) {
    const cfg = inspect(app.Id).HostConfig;
    assert.equal(cfg.NanoCpus, 500_000_000);
    assert.equal(cfg.Memory, 4 * 1024 ** 3);
  }
  assert.ok(
    !app.Config.Env.some(
      (entry) =>
        entry.includes(credential) || entry.startsWith("LEAF_SHARED_SECRET="),
    ),
    "credential in app environment",
  );
  assert.deepEqual(app.HostConfig.PortBindings ?? {}, {});
  assert.equal(app.HostConfig.PublishAllPorts, false);
  assert.ok(
    Object.values(app.NetworkSettings.Ports ?? {}).every(
      (mapping) => !mapping?.length,
    ),
  );
  if (app.Path === "/opt/axon/bin/supervisor") {
    const base = JSON.parse(
      docker("image", "inspect", "ballista-one-container:ci"),
    )[0];
    const actual = JSON.parse(docker("image", "inspect", app.Image))[0];
    assert.deepEqual(actual.RootFS.Layers, base.RootFS.Layers);
    assert.deepEqual(actual.Config.Entrypoint, base.Config.Entrypoint);
  }
  return applied;
}

function receives(host, port) {
  return new Promise((resolve) => {
    const socket = createConnection({ host, port });
    const finish = (result) => {
      socket.destroy();
      resolve(result);
    };
    socket.once("connect", () => finish(true));
    socket.once("error", () => finish(false));
    socket.setTimeout(500, () => finish(false));
  });
}

function rawRequest(wire) {
  return new Promise((resolve, reject) => {
    const socket = createConnection({ host: "127.0.0.1", port: 18787 });
    let reply = "";
    socket.once("connect", () => socket.write(wire));
    socket.on("data", (chunk) => {
      reply += chunk;
      const match = /^HTTP\/1\.[01] (\d{3}) /.exec(reply);
      if (match) {
        resolve(Number(match[1]));
        socket.destroy();
      }
    });
    socket.once("end", () => resolve(0));
    socket.once("error", reject);
    socket.setTimeout(3_000, () => {
      socket.destroy();
      reject(new Error("no raw HTTP refusal"));
    });
  });
}

async function networkChecks(app) {
  const sidecar = inspect(
    app.HostConfig.NetworkMode.replace(/^container:/, ""),
  );
  const { IPAddress: address } = Object.values(
    sidecar.NetworkSettings.Networks,
  )[0];
  assert.ok(address);
  assert.equal(
    await receives(address, 8080),
    true,
    "bridge positive control for port 8080",
  );
  const witness = "198.18.0.1";
  const ports = [15000, 15001, 15002, 15003];
  for (const host of ["127.0.0.1", address]) {
    assert.deepEqual(
      await Promise.all(ports.map((port) => receives(host, port))),
      ports.map(() => false),
    );
  }
  const server = createServer((socket) =>
    socket.once("data", () => {
      server.requests++;
      socket.end(
        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 17\r\n\r\naxon-host-witness",
      );
    }),
  );
  server.requests = 0;
  await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, witness, resolve);
  });
  const port = String(server.address().port),
    probe = join(scratch, "late/probe");
  try {
    await dockerAsync(
      "run",
      "--rm",
      "--network",
      "bridge",
      "-v",
      `${probe}:/probe:ro`,
      "--entrypoint",
      "/probe",
      "ballista-one-container:ci",
      witness,
      port,
    );
    assert.equal(server.requests, 1);
    docker("cp", probe, app.Id + ":/tmp/axon-qualification-probe");
    const exit = await dockerAsync(
      "exec",
      app.Id,
      "/tmp/axon-qualification-probe",
      witness,
      port,
    ).then(
      () => 0,
      (error) => error.code,
    );
    assert.ok(
      exit === 1 || exit === 142,
      "unlisted destination did not refuse a valid probe",
    );
    assert.equal(
      server.requests,
      1,
      "unlisted destination reached host witness",
    );
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
  return {
    hostPorts: "unreachable",
    bridge8080: true,
    unpublishedPorts: true,
    unlistedHttp: "blocked",
  };
}

function exact(run) {
  assert.deepEqual(run.answer, { ok: true, output: expected.output });
  assert.deepEqual(run.scans.map((s) => s.partition).sort(), [0, 1]);
  for (const scan of run.scans) {
    const receipt = scan.receipt;
    assert.equal(receipt.status, 200);
    assert.ok(receipt.ok);
    assert.equal(
      receipt.r2Gets,
      expected.partitions[scan.partition].reads.length,
    );
    assert.ok(receipt.bytesFetched > 0 && receipt.handlerMs >= receipt.leafMs);
  }
  assert.ok(
    run.claimedAt <= run.startAt &&
      run.startAt <= run.readyAt &&
      run.readyAt <= run.queryAt,
  );
}

function graceful(run, logs) {
  assert.equal(run.shutdown.by, "door");
  assert.ok(run.shutdown.asked && run.shutdown.termAt >= run.savedAt);
  assert.ok(run.shutdown.finishedAt - run.shutdown.termAt >= 6_000);
  assert.equal(run.exit.code, 0);
  const stops = logs
    .filter((e) => e.event === "stop" && e.reason === "term")
    .map((e) => e.role);
  assert.deepEqual(stops, ["executor", "scheduler"]);
  assert.deepEqual(
    logs.filter((e) => e.event === "exit").map((e) => [e.role, e.reason]),
    [["supervisor", "signal"]],
  );
}

async function actual(
  scenario,
  during = () => undefined,
  begin = () => door(scenario),
) {
  const before = list();
  const pending = begin();
  // Observe process state while POST is in flight (including its bounded teardown).
  void pending.catch(() => {});
  const app = await opened(scenario, before);
  const logs = observe(app);
  const limitsApplied = applyLimits(app);
  let extra;
  try {
    extra = await during(app, logs);
  } finally {
    // Await shutdown even when the case fails, so a subsequent case starts from a visible baseline.
    await pending.catch(() => {});
  }
  const response = await pending;
  const imageEvents = await finishLogs(logs);
  await until(
    scenario + " app stopped",
    () => {
      const running = docker("ps", "-q", "--no-trunc").split("\n");
      return !running.includes(app.Id);
    },
    15_000,
  );
  const apps = list()
    .filter((id) => !before.includes(id))
    .map((id) => inspect(id))
    .filter((data) => appPaths.has(data.Path));
  assert.ok(apps.length <= 1, "multiple app instances for a single case");
  return { response, imageEvents, limitsApplied, extra, appId: app.Id };
}

test("door_fixed_envelope", async () => {
  const before = list();
  const scenario = "bad-envelope";
  for (const [suffix, headers] of [
    ["/v1/query?port=15000", {}],
    ["/healthz", {}],
    ["/v1/query?observe=1", {}],
    ["/v1/query", { "x-forwarded-port": "15000" }],
    ["/v1/query", { forwarded: "host=other" }],
  ]) {
    const response = await door(scenario, "POST", scenario, suffix, headers);
    assert.deepEqual(response, {
      status: 400,
      body: { error: "request_refused" },
    });
  }
  // fetch() can replace Host with the transport authority. A raw request preserves the supplied header.
  const suppliedHost = await rawRequest(
    `POST /${scenario}/v1/query HTTP/1.1\r\nHost: other.internal:15000\r\nConnection: close\r\nContent-Length: 0\r\n${DOOR_HEADER}: ${bindings.DOOR_SECRET}\r\n${ID_HEADER}: ${scenario}\r\n\r\n`,
  );
  assert.equal(suppliedHost, 400);
  for (const request of [
    "CONNECT 127.0.0.1:15000 HTTP/1.1\r\nHost: 127.0.0.1:15000\r\n\r\n",
    `GET /${scenario}/v1/query HTTP/1.1\r\nHost: 127.0.0.1:18787\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n`,
  ]) {
    const status = await rawRequest(request);
    assert.ok(
      status === 0 || (status >= 400 && status < 600),
      "transport accepted CONNECT or Upgrade",
    );
  }
  assert.equal((await door(scenario, "GET")).status, 404);
  assert.deepEqual(list(), before);
});

test("door_secret_missing_or_wrong_cannot_claim", async () => {
  const scenario = "bad-secret";
  const before = list();
  for (const supplied of [{}, { [DOOR_HEADER]: "wrong" }]) {
    const response = await http(`/${scenario}/v1/query`, {
      method: "POST",
      headers: { [ID_HEADER]: scenario, ...supplied },
    });
    assert.equal(response.status, 401);
    assert.deepEqual(await response.json(), { error: "unauthorized" });
  }
  assert.equal((await door(scenario, "GET")).status, 404);
  assert.deepEqual(list(), before);
});

test("service_binding_host_accepts_fixed_authority_and_refuses_override", async () => {
  const scenario = "bound-host";
  const before = list();
  await control("fixture", "stop", "PUT");
  try {
    for (const [suffix, status, error] of [
      ["", 503, "stopped"],
      ["?host=door.internal", 503, "stopped"],
      ["?host=door.internal%3A443", 503, "stopped"],
      ["?host=override.example%3A15000", 400, "request_refused"],
    ]) {
      const response = await http(`/${scenario}/_runner/bound-door${suffix}`, {
        method: "POST",
      });
      assert.equal(response.status, status);
      assert.deepEqual(await response.json(), { error });
    }
    const claim = await http(`/${scenario}/_runner/bound-door`, {
      method: "GET",
    });
    assert.equal(claim.status, 404);
    assert.deepEqual(await claim.json(), { error: "no_claim" });
    assert.deepEqual(list(), before);
  } finally {
    await prepare();
  }
});

test("stop_present_no_claim_start_or_scan", async () => {
  await control("fixture", "stop", "PUT");
  const before = list();
  try {
    assert.deepEqual(await door("stopped"), {
      status: 503,
      body: { error: "stopped" },
    });
    assert.equal((await door("stopped", "GET")).status, 404);
    assert.deepEqual(list(), before);
  } finally {
    await prepare();
  }
});

test("unreadable_stop_refuses", async () => {
  await prepare("unreadable");
  const before = list();
  try {
    assert.deepEqual(await door("unreadable"), {
      status: 503,
      body: { error: "stop_unknown" },
    });
    assert.equal((await door("unreadable", "GET")).status, 404);
    assert.deepEqual(list(), before);
  } finally {
    await prepare();
  }
});

test("stop_identity_wrong_root_status_and_timeout_fail_closed", async () => {
  const before = list();
  try {
    for (const scenario of [
      "wrong-root",
      "unexpected-status",
      "stop-timeout",
    ]) {
      await prepare(scenario);
      assert.deepEqual(await door(scenario), {
        status: 503,
        body: { error: "stop_unknown" },
      });
      assert.equal((await door(scenario, "GET")).status, 404);
    }
    assert.deepEqual(list(), before);
  } finally {
    await prepare();
  }
});

test("exact_typed_answer_two_real_scans_concurrent_claim_and_replay", async () => {
  const caseName = "exact";
  let claimedAt;
  const actualRun = await actual(
    caseName,
    () => {},
    async () => {
      const responses = await Promise.all([door(caseName), door(caseName)]);
      const duplicate = responses.find((reply) => reply.status === 202);
      assert.ok(duplicate?.body.claimedAt);
      claimedAt = duplicate.body.claimedAt;
      return responses.find((reply) => reply.status === 200);
    },
  );
  const run = actualRun.response.body;
  exact(run);
  assert.equal(run.claimedAt, claimedAt);
  assert.equal(
    actualRun.imageEvents.filter((e) => e.event === "ready").length,
    1,
  );
  assert.equal(
    actualRun.imageEvents.filter(
      (e) => e.event === "started" && e.role === "client",
    ).length,
    1,
  );
  graceful(run, actualRun.imageEvents);
  const before = list();
  const replay = await door(caseName);
  assert.deepEqual(replay, actualRun.response);
  assert.deepEqual(await door(caseName, "GET"), replay);
  assert.deepEqual(await door(caseName, "POST", "another-id"), {
    status: 409,
    body: { error: "already_claimed" },
  });
  assert.deepEqual(list(), before);
  const ports = await (await control(caseName, "observation", "GET")).json();
  assert.deepEqual(Object.keys(ports), ["15000", "15001", "15002", "15003"]);
  assert.ok(
    Object.values(ports).every((status) =>
      ["reachable", "refused", "error"].includes(status),
    ),
  );
  return {
    run,
    imageEvents: actualRun.imageEvents,
    limitsApplied: actualRun.limitsApplied,
    portObservation: ports,
  };
});

test("slow_real_scan_credential_absent_and_blocked_internet", async () => {
  await prepare("slow");
  try {
    const { response, imageEvents, limitsApplied, extra } = await actual(
      "slow",
      async (app) => {
        await until(
          "slow query admitted",
          async () => (await door("slow", "GET")).body.queryAt,
          10_000,
        );
        const refused = await door(
          "slow",
          "POST",
          "slow",
          "/v1/query?port=15000",
        );
        assert.deepEqual(refused, {
          status: 400,
          body: { error: "request_refused" },
        });
        return networkChecks(app);
      },
    );
    assert.equal(response.status, 200);
    exact(response.body);
    assert.equal(
      await (await control("slow", "observation", "GET")).json(),
      null,
    );
    const slow = response.body.scans.find(
      (scan) => scan.partition === 0,
    ).receipt;
    assert.ok(slow.leafMs >= 5_000 && slow.leafMs <= 9_000);
    assert.ok(
      response.body.resultPolls >= 12 && response.body.maxPollGapMs <= 500,
    );
    return { run: response.body, imageEvents, limitsApplied, ...extra };
  } finally {
    await prepare();
  }
});

test("stop_after_start_before_first_scan", async () => {
  await prepare();
  try {
    const { response, imageEvents } = await actual("stop-before-scan");
    const run = response.body;
    assert.ok(run.readyAt >= run.startAt);
    assert.deepEqual(run.answer, { ok: false, reason: "stopped" });
    assert.equal(run.queryAt, undefined);
    assert.deepEqual(run.scans, []);
    assert.ok(
      !imageEvents.some((e) => e.event === "started" && e.role === "client"),
    );
    return { run, imageEvents };
  } finally {
    await prepare();
  }
});

test("stop_arrives_after_real_scans_before_save", async () => {
  await prepare("before-save");
  try {
    const { response, imageEvents } = await actual("before-save");
    assert.deepEqual(response.body.answer, { ok: false, reason: "stopped" });
    assert.equal(response.body.scans.filter((s) => s.receipt.ok).length, 2);
    assert.ok(
      imageEvents.some((e) => e.event === "result" && e.reason === "ok"),
    );
    return { run: response.body, imageEvents };
  } finally {
    await prepare();
  }
});

test("missing_r2_fixture_scan_failure", async () => {
  const parquet = (path) => path.endsWith(".parquet");
  await fixture("DELETE", parquet);
  try {
    const { response, imageEvents } = await actual("scan-failure");
    assert.deepEqual(response.body.answer, {
      ok: false,
      reason: "scan_failed",
    });
    assert.ok(
      response.body.scans.some((s) => s.receipt.r2Gets > 0 && !s.receipt.ok),
    );
    return { run: response.body, imageEvents };
  } finally {
    await fixture("PUT", parquet);
  }
});

test("hung_container_ended_by_alarm", async () => {
  const { response } = await actual("alarm-hung", (app) =>
    docker("kill", "--signal=STOP", app.Id),
  );
  const run = response.body;
  // The POST may finish at the hard deadline before alarm teardown completes.
  const terminal = await until(
    "alarm teardown",
    async () => {
      const state = (await door("alarm-hung", "GET")).body;
      return state.shutdown?.finishedAt ? state : null;
    },
    15_000,
  );
  assert.deepEqual(terminal.answer, { ok: false, reason: "hard_stop" });
  assert.equal(terminal.shutdown.by, "alarm");
  assert.equal(terminal.shutdown.exitedBeforeDestroy, false);
  assert.equal(terminal.exit.forced, true);
  assert.equal(terminal.exit.code, null);
  assert.ok(
    terminal.shutdown.asked && terminal.shutdown.termAt >= terminal.claimedAt,
  );
  assert.ok(terminal.shutdown.forceIntentAt >= terminal.savedAt);
  assert.ok(
    terminal.shutdown.forceIntentAt - terminal.shutdown.termAt >= 6_000,
  );
  assert.equal(run.startAt, terminal.startAt);
  return { run: terminal };
});

test("unexpected_scheduler_exit_without_saved_answer", async () => {
  await prepare("slow");
  try {
    const { response, imageEvents } = await actual(
      "owner-exit",
      async (app, log) => {
        await until(
          "client starts before scheduler loss",
          () => log.raw().includes('"event":"started","role":"client"'),
          30_000,
        );
        const row = docker("top", app.Id, "-eo", "pid,args")
          .split("\n")
          .find((line) => /axon-ballista-spike scheduler 15000/.test(line));
        assert.ok(row);
        execFileSync("sudo", ["kill", "-KILL", row.trim().split(/\s+/)[0]]);
      },
    );
    assert.equal(response.body.answer.ok, false);
    assert.equal(response.body.exit.code, 1);
    assert.equal(response.body.exit.forced, false);
    assert.equal(response.body.shutdown.asked, false);
    assert.ok(
      imageEvents.some(
        (e) =>
          e.event === "exit" &&
          e.role === "scheduler" &&
          e.reason === "child_lost",
      ),
    );
    assert.equal((await door("owner-exit")).body.answer.ok, false);
    return { run: response.body, imageEvents };
  } finally {
    await prepare();
  }
});

test("late_readiness_refuses_before_query", async () => {
  const { response } = await actual("late");
  const run = response.body;
  assert.deepEqual(run.answer, { ok: false, reason: "readiness_deadline" });
  assert.ok(
    run.savedAt - run.startAt >= 60_000 && run.savedAt - run.startAt < 63_000,
  );
  assert.equal(run.readyAt, undefined);
  assert.equal(run.queryAt, undefined);
  assert.deepEqual(run.scans, []);
  return { run };
});

async function restartDuring(scenario, startedQuery) {
  await prepare(startedQuery ? "slow" : "");
  const before = list();
  const since = new Date().toISOString();
  const pending = door(scenario).catch(() => null);
  const app = await opened(scenario, before);
  applyLimits(app);
  const progress = await until(
    "persisted active run",
    async () => {
      const { body } = await door(scenario, "GET");
      if (startedQuery ? body.scans?.length : body.startAt) return body;
    },
    15_000,
  );
  assert.equal(Boolean(progress.readyAt), startedQuery);
  assert.equal(Boolean(progress.queryAt), startedQuery);
  assert.equal(progress.answer, undefined);

  await stopWrangler();
  assert.ok(
    !(await pending)?.body.answer?.ok,
    "interrupted request reported success",
  );
  await startWrangler();

  const recovered = await door(scenario, "GET");
  assert.equal(recovered.status, 503);
  assert.deepEqual(recovered.body.answer, {
    ok: false,
    reason: "execution_interrupted",
  });
  assert.equal(recovered.body.startAt, progress.startAt);
  assert.equal(recovered.body.claimedAt, progress.claimedAt);
  assert.deepEqual(await door(scenario), recovered);
  assert.equal(
    docker("ps", "-q", "--no-trunc").split("\n").includes(app.Id),
    false,
  );
  assert.ok(
    !docker("ps", "-q", "--no-trunc")
      .split("\n")
      .filter(Boolean)
      .some((id) => !before.includes(id) && appPaths.has(inspect(id).Path)),
  );
  // The Docker event buffer includes starts for containers that have already been removed.
  const starts = docker(
    "events",
    "--since",
    since,
    "--until",
    new Date().toISOString(),
    "--filter",
    "type=container",
    "--filter",
    "event=start",
    "--format",
    "{{json .}}",
  )
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line))
    .filter((event) => {
      const name = event.Actor.Attributes.name;
      return name.startsWith("workerd-") && !name.endsWith("-proxy");
    });
  assert.deepEqual(
    starts.map((e) => e.Actor.ID),
    [app.Id],
  );
  await prepare();
  return {
    before: progress,
    after: recovered.body,
    dockerStarts: starts.length,
  };
}

test("restart_wrangler_during_query", () =>
  restartDuring("restart-query", true));
test("restart_wrangler_before_ready", () =>
  restartDuring("restart-ready", false));

test("template_duplicate_third_scan_and_credential_replacement", async () => {
  await control("scan-gate", "arm-scan");
  const body = (part, changes = {}) =>
    canonical({
      ...templates[part],
      query_id: "test",
      task_id: `p${part}-s1-0-t${part}`,
      attempt: 0,
      ...changes,
    });
  async function scan(text, target, method = "POST") {
    const path =
      "/scan-gate/_runner/scan" +
      (target ? "?target=" + encodeURIComponent(target) : "");
    const reply = await http(path, {
      method,
      headers: {
        "content-type": "application/json",
        "x-leaf-shared-secret": "untrusted-container-value",
      },
      body: text,
    });
    return { status: reply.status, body: await reply.json() };
  }
  for (const [target, method] of [
    ["http://other.internal/scan", "POST"],
    ["http://axon-leaf.internal/other", "POST"],
    ["http://axon-leaf.internal/scan", "GET"],
  ]) {
    assert.deepEqual(
      await scan(method === "GET" ? undefined : body(0), target, method),
      {
        status: 403,
        body: { error: "scan_route_refused" },
      },
    );
  }
  assert.deepEqual(await scan(body(0, { projection: [] })), {
    status: 403,
    body: { error: "template_mismatch" },
  });
  assert.equal((await scan(body(0))).status, 200);
  assert.deepEqual(await scan(body(0)), {
    status: 409,
    body: { error: "duplicate_partition" },
  });
  assert.equal((await scan(body(1))).status, 200);
  assert.deepEqual(await scan(body(0)), {
    status: 409,
    body: { error: "scan_limit" },
  });
  assert.deepEqual(await scan(body(0, { task_id: "p2-s1-0-t2" })), {
    status: 403,
    body: { error: "template_mismatch" },
  });
  const run = (await door("scan-gate", "GET")).body;
  assert.equal(run.scans.length, 2);
  assert.ok(run.scans.every((s) => s.receipt.ok && s.receipt.r2Gets > 0));
  return { scans: run.scans };
});

const pidPath = join(scratch, "wrangler.pid");
let processGroup;
let exited;

async function startWrangler() {
  const log = openSync(join(scratch, "dev.log"), "a");
  try {
    processGroup = spawn(
      "node_modules/.bin/wrangler",
      [
        "dev",
        "--local",
        "--ip",
        "127.0.0.1",
        "--port",
        "18787",
        ...["door", "leaf", "stop", "bound"].flatMap((name) => [
          "--config",
          join(scratch, name, "wrangler.json"),
        ]),
        "--persist-to",
        join(scratch, "state"),
      ],
      { detached: true, stdio: ["ignore", log, log] },
    );
    exited = new Promise((resolve, reject) => {
      processGroup.once("exit", resolve);
      processGroup.once("error", reject);
    });
    void exited.catch(() => {});
    await writeFile(pidPath, String(processGroup.pid) + "\n");
  } finally {
    closeSync(log);
  }
  await until(
    "Wrangler",
    async () => {
      try {
        return (await http("/runner-health")).status === 204;
      } catch {
        return false;
      }
    },
    120_000,
  );
}

async function stopWrangler() {
  if (!processGroup) return;
  try {
    process.kill(-processGroup.pid, "SIGTERM");
  } catch (error) {
    if (error.code !== "ESRCH") throw error;
  }
  await Promise.race([
    exited,
    sleep(10_000, undefined, { ref: false }).then(() => {
      throw new Error("Wrangler shutdown timed out");
    }),
  ]);
  const pid = String(processGroup.pid);
  await until(
    "Wrangler process group stopped",
    () => {
      const processes = execFileSync("ps", ["-eo", "pgid=,stat="], {
        encoding: "utf8",
      });
      return !processes.split("\n").some((line) => {
        const [group, state] = line.trim().split(/\s+/);
        return group === pid && !state.startsWith("Z");
      });
    },
    10_000,
  );
  processGroup = null;
  await writeFile(pidPath, "");
}

try {
  await startWrangler();
  await fixture();
  await prepare();
  for (const [name, run] of tests) {
    try {
      report({ test: name, result: "pass", ...(await run()) });
    } catch (error) {
      // Diagnostic output cannot echo a binding, even on a failing assertion.
      const message = String(error.stack)
        .replaceAll(credential, "[credential]")
        .replaceAll(bindings.DOOR_SECRET, "[credential]");
      report({ test: name, result: "fail", message: message.slice(0, 2000) });
      process.exitCode = 1;
    }
  }

  for (const id of list()) {
    const container = inspect(id);
    assert.ok(
      !appPaths.has(container.Path) || !container.State.Running,
      "app left running",
    );
  }
} finally {
  await stopWrangler();
}
