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
import { checkCpu } from "./cpu-evidence.mjs";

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
const inventory = v.privacy.inventory;
assert.equal(inventory.objects, fixture.manifest.length);
assert.equal(inventory.pinnedFixture, v.health.inventorySha256);
assert.equal(inventory.liveBucket, inventory.pinnedFixture);
assert.equal(inventory.brokerConfig, inventory.pinnedFixture);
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
  assert.equal(matrix.selective.observations.recovery.gridRowsMatched, 1);
  for (const kind of name === "chromium" ? ["cpu", "negative"] : ["cpu"]) {
    const r = matrix[kind];
    for (const phase of ["control", "cancel", "recovery"]) {
      const cost = checkEvidence(r, phase);
      assert(cost.preFooterPaths.includes("scale%part-08.parquet"));
    }
    result[kind] = checkCpu(r, kind, matrix.selective.arrow.recovery);
  }
}
const exported = json("export-summary");
assert.equal(exported.deploymentId, id);
assert.equal(exported.revoked, 5);
assert.equal(exported.sessions, exported.revoked);
assert.equal(exported.matchedExecutions, seen.size);
assert.equal(exported.matchedOperations, operations);
console.log(JSON.stringify(report, null, 2));
