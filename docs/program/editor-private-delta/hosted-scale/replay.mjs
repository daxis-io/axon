// Run from the Axon root. Only synthetic Arrow files are passed to the oracle.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import {
  phaseCosts,
  verifyFullScanCoverage,
} from "../../../../apps/axon-web/tests/private-delta/scale-costs.mjs";
import { verifyRenewal } from "../../../../apps/axon-web/tests/private-delta/staging-evidence.mjs";
import { cpuProbeModule } from "../../../../apps/axon-web/tests/private-delta/cpu-cancellation.mjs";

const read = (name) => readFileSync(new URL(name, import.meta.url));
const json = (name) => JSON.parse(read(name + ".json"));
const sha = (bytes) => createHash("sha256").update(bytes).digest("hex");
const fixture = json("fixture").layout;
const v = json("verification");
const id = "dpl_EXstv2H8kx56p2nGVTxLJGfgzPHb";
assert.equal(v.deployment.id, id);
assert.equal(v.status, "verified");
assert.equal(v.build.sourceCommit, "93e6740f629ffc741b51283db1b25cdc9b019d79");
assert.equal(
  v.deployment.stagingCommit,
  "48e09d9bd5f820b47ffe900643503d5dfa83239c",
);
assert.equal(
  v.module.wireSha256,
  "0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e",
);
assert.equal(v.checks.verifierSessionsRevoked, 2);
assert(Object.values(v.comparisons).every((x) => x === true));
assert.equal(v.build.verifiedPaths, 58);
assert.equal(
  v.build.manifestSha256,
  sha(read("../checksum-package-93e6740/bundle-manifest.json")),
);
assert.equal(
  v.module.decodedSha256,
  "3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019",
);
assert.equal(
  sha(JSON.stringify(fixture.manifest)),
  "99400e828023cf241f4b79eb308ea4c989284937f56e72c2deeb6831448886e4",
);
assert.equal(fixture.manifestSha256, sha(JSON.stringify(fixture.manifest)));
const { before, after } = json("provider");
assert.deepEqual(after.aliases, []);
assert.deepEqual(after.deployments.slice(1), before.deployments);
assert.equal(after.deployments[0].id, id);
assert(
  after.deployments.every((d) => d.state === "READY" && d.target === null),
);
const privacy = json("privacy");
assert.equal(privacy.stack, v.stack.name);
for (const key of [
  "?list-type=2&prefix=orders%2F",
  "?list-type=2&prefix=orders%2F_delta_log%2F",
  ...fixture.manifest.map((f) => "orders/" + f.path.replaceAll("%", "%25")),
])
  assert.equal(privacy.anonymous[key], 403);
for (const { preflight, revocation } of Object.values(json("sessions"))) {
  assert.deepEqual(revocation, { revoked: true, status: 200 });
  assert.equal(preflight.deploymentId, id);
  assert.equal(preflight.decodedSha256, v.module.decodedSha256);
  assert.equal(preflight.manifestSha256, v.build.manifestSha256);
}

const seen = new Set();
let operations = 0;
function checkEvidence(r, phase) {
  const {
    completeness: c,
    operations: ops,
    layers,
    requestIds,
  } = r.evidence[phase];
  assert.equal(requestIds.length, 1);
  assert(!seen.has(requestIds[0]));
  seen.add(requestIds[0]);
  operations += ops.length;
  if (r.traffic)
    assert.equal(r.traffic.filter((t) => t.phase === phase).length, ops.length);
  assert.deepEqual(c, {
    started: ops.length,
    recorded: ops.length,
    unknownOutcome: 0,
    failed: 0,
    storageUnknown: 0,
  });
  const version = phase.startsWith("before") ? 6 : 7;
  assert(
    ops.every(
      (o) =>
        o.requestId === requestIds[0] &&
        o.snapshotVersion === version &&
        o.scope === "table",
    ),
  );
  assert.deepEqual(ops.find((o) => o.action === "list").listedCommits, [6, 7]);
  for (const key of [
    ".checkpoint.",
    "/_sidecars/",
    "00000000000000000006.json",
  ])
    assert(ops.some((o) => o.status === 206 && o.path.includes(key)));
  assert.equal(
    ops.some((o) => o.path?.endsWith("00000000000000000007.json")),
    version === 7,
  );
  const cost = phaseCosts(ops, [], r.observations?.[phase], fixture.data);
  assert.deepEqual(cost.broker, layers.broker);
  assert.deepEqual(cost.minio, layers.storage);
  assert(
    cost.dataPaths.every((key) => fixture.activeData[version].includes(key)),
  );
  if (phase === "scan")
    verifyFullScanCoverage(ops, fixture, cost.preFooterResponseBytes);
  if (phase === "selective")
    assert.deepEqual(cost.preFooterPaths, [
      "scale%part-06.parquet",
      "scale%part-08.parquet",
    ]);
  if (["approved", "denied"].includes(phase)) {
    verifyRenewal(ops, phase);
    const expired = ops.find((o) => o.code === "grant_expired");
    assert.deepEqual(
      [expired.path, expired.start, expired.end],
      ["scale%part-08.parquet", 1927328, 1930156],
    );
  }
  // The shared helper calls the storage layer MinIO. These traces came from S3.
  const { minio, ...counts } = cost;
  delete counts.staticOrigin;
  return { ...counts, s3: minio };
}

function checkCpu(r) {
  assert.equal(r.probeSha256, sha(cpuProbeModule(r.identity.workerPath)));
  assert.equal(r.probes, 3);
  assert.equal(
    r.mode,
    r.kind === "negative" ? "without-worker-termination" : "normal",
  );
  const { control, cancel, recovery } = r.attempts;
  const witness = (a) =>
    a.probe.find((p) => p.kind === "cpu" && p.count === 24);
  assert.equal(control.payloadSql, cancel.payloadSql);
  assert.equal(
    sha(Buffer.from(r.arrow.control, "base64")),
    "db5ea17d2881475bf44735c211f2cbdbd1f34e28814469ecb5bd4c71fdb8cd42",
  );
  assert.deepEqual(r.workload.expected, [["1200000", "3551154600000"]]);
  assert.match(control.payloadSql, /length\(uuid\(\)\).*id = 65536/s);
  assert.equal(control.probe.find((p) => p.kind === "return").count, 293);
  assert.deepEqual(witness(control).frames, witness(cancel).frames);
  assert(witness(cancel).frames.length > 2);
  for (const phase of ["control", "cancel", "recovery"]) {
    const a = r.attempts[phase];
    const cost = checkEvidence(r, phase);
    assert(cost.preFooterPaths.includes("scale%part-08.parquet"));
    assert.deepEqual(
      a.terminal.map((t) => t.state),
      [phase === "cancel" ? "cancelled" : "completed"],
    );
    assert.deepEqual(a.workerErrors, []);
    assert.deepEqual(a.invariantViolations, []);
    assert.equal(a.terminations.length, 1);
    assert.equal(a.workers, 1);
    const ev = r.evidence[phase];
    assert.equal(ev.requestIds[0], a.requestId);
    const key = (o) => [o.path, o.start, o.end, o.bodyBytes];
    const ranges = ev.operations
      .filter((o) => o.status === 206 && !o.path.startsWith("_delta_log/"))
      .map(key);
    const reads = a.probe.filter((p) => p.kind === "data-body");
    assert.deepEqual(reads.map(key).sort(), ranges.sort());
    if (phase !== "recovery")
      assert(
        reads.every((p) => a.probe.indexOf(p) < a.probe.indexOf(witness(a))),
      );
    if (phase !== "cancel") {
      assert.equal(a.ipc.length, 1);
      assert.equal(a.ipc[0].sha256, sha(Buffer.from(r.arrow[phase], "base64")));
    }
  }
  assert(
    cancel.trustedClick &&
      cancel.probe.indexOf(witness(cancel)) < cancel.probesAtClick,
  );
  assert(
    !cancel.probe
      .slice(0, cancel.probesAtClick)
      .some((p) => ["return", "worker-result"].includes(p.kind)),
  );
  assert.equal(cancel.rowsAfterClick, 0);
  assert.equal(
    cancel.probe
      .slice(0, cancel.probesAtClick)
      .filter((p) => p.kind === "data-body").length,
    witness(cancel).ranges,
  );
  assert(cancel.cancelAt >= witness(cancel).receivedAt);
  assert(
    cancel.terminations[0] >= cancel.cancelAt &&
      cancel.terminal[0].at >= cancel.terminations[0],
  );
  assert(cancel.terminal[0].at - cancel.cancelAt < 1000);
  assert(!cancel.frames.some((f) => f.at >= cancel.cancelAt));
  assert(cancel.observedAt - cancel.cancelAt >= 1999);
  if (r.kind === "negative") {
    assert.equal(cancel.ipc.length, 1);
    assert(cancel.ipc[0].at > cancel.terminal[0].at);
    assert.equal(cancel.ipc[0].sha256, control.ipc[0].sha256);
  } else {
    assert.deepEqual(cancel.ipc, []);
    assert.equal(cancel.workerClosed.length, 1);
    assert(cancel.workerClosed[0] - r.clickCommandAt < 2000);
  }
  return {
    dataBodies: witness(cancel).ranges,
    terminalMs: cancel.terminal[0].at - cancel.cancelAt,
    lateIpc: cancel.ipc.length,
    recoveryRows: recovery.arrowOracle.rows,
  };
}

const report = {};
for (const name of ["chromium", "firefox", "webkit"]) {
  const matrix = JSON.parse(gunzipSync(read(name + ".json.gz")));
  const result = (report[name] = {});
  for (const r of Object.values(matrix)) {
    assert.equal(r.browser, name);
    assert.equal(r.stagingVerification.deploymentId, id);
    assert.equal(r.identity.manifestSha256, v.build.manifestSha256);
    assert.equal(r.identity.moduleWireSha256, v.module.wireSha256);
    assert.equal(r.wasmSha256, v.module.decodedSha256);
    assert.equal(r.fixtureSha256, fixture.manifestSha256);
  }
  for (const kind of ["selective", "scan"]) {
    const r = matrix[kind];
    for (const phase of kind === "scan"
      ? ["connect", "scan"]
      : [
          "connect",
          "selective",
          "approved",
          "denied",
          "recovery",
          "before-connect",
          "before",
        ]) {
      assert.deepEqual(checkEvidence(r, phase), r.counters[phase]);
      if (!phase.includes("connect") && phase !== "denied") {
        const ipc = r.arrow[phase];
        const checked = execFileSync(
          "uv",
          [
            "run",
            "--python",
            "3.11",
            "--with",
            "pyarrow==22.0.0",
            "python",
            "-B",
            "apps/axon-web/tests/private-delta/scale_fixture.py",
          ],
          {
            input: JSON.stringify({
              phase,
              version: phase === "before" ? 6 : 7,
              ipc,
            }),
          },
        );
        assert.deepEqual(JSON.parse(checked), r.observations[phase].ipc);
        assert.deepEqual(
          Buffer.from(ipc, "base64"),
          read("../local-scale/receipts/" + name + "-" + phase + ".arrow"),
        );
      }
    }
    const { connect, [kind]: run } = r.counters;
    const total = (layer) =>
      Object.fromEntries(
        Object.keys(connect[layer]).map((k) => [
          k,
          connect[layer][k] + run[layer][k],
        ]),
      );
    const assets = r.statics.filter(
      (s) => s.phase === "connect" || s.phase === kind,
    );
    result[kind] = {
      broker: total("broker"),
      s3: total("s3"),
      staticRequests: assets.length,
      staticReportedBytes: assets.reduce((sum, s) => sum + (s.bytes ?? 0), 0),
      browserRequests: assets.length + total("broker").requests,
      missingStaticSizes: assets.filter((s) => s.bytes === null).length,
      preFooterBytes: run.preFooterResponseBytes,
      connectMs: r.observations.connect.readyMs,
      arrowMs: r.observations[kind].timing.workerResultMs,
      runPeakKiB: r.memory?.phases[kind].peakRssKiB ?? null,
    };
  }
  const { denied, reconnect } = matrix.selective.observations;
  assert.equal(
    denied.publishedRows + denied.ipcMessages + reconnect.staleRows,
    0,
  );
  assert.equal(matrix.cpu.arrow.recovery, matrix.selective.arrow.recovery);
  result.cpu = checkCpu(matrix.cpu);
  if (name === "chromium") result.negative = checkCpu(matrix.negative);
}
const exported = json("export-summary");
assert.equal(exported.deploymentId, id);
assert.equal(exported.revoked, 5);
assert.equal(exported.sessions, exported.revoked);
assert.equal(exported.matchedExecutions, seen.size);
assert.equal(exported.matchedOperations, operations);
console.log(JSON.stringify(report, null, 2));
