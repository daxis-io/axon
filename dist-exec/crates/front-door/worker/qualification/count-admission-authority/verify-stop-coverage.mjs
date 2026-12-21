// CI evidence contract for the two explicit #307 loopback invocations.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { accessSync, constants, readFileSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const [action, mode, directory, baseline] = process.argv.slice(2);
assert.ok(["inherited", "focused"].includes(mode));
const focused = mode === "focused";
const env = process.env;
const prefix = "AXON_COUNT_";
const native = "ADMISSION_RECEIVER_BIN";
const extraNative = focused ? "JOINED_REDUCER_BIN" : "ADMISSION_DEFAULT_BIN";
const leaf = "JOINED_LEAF_BUILD";
const leafFiles = ["build/index.js", "build/index_bg.wasm"];
const settlement = "capture-joined-exchange-native-settlement";
const addedModes = ["", "-invalid", "-interrupted", "-no-bucket-ack"].map(suffix => settlement + suffix);
const testFile = "test/count-receiver-admission.test.mjs";
const sha = value => createHash("sha256").update(value).digest("hex");
const read = file => JSON.parse(readFileSync(file, "utf8"));
const inputFile = join(directory, "runtime-inputs.json");
const head = () => execFileSync("git", ["rev-parse", "HEAD"], { encoding: "utf8" }).trim();

function runtimeInputs() {
  const paths = {};
  const hashes = {};
  for (const key of [native, extraNative, leaf, "ADMISSION_RECEIPT",
    focused ? "EXCHANGE_RECEIPTS" : "ADMISSION_PROVENANCE"]) {
    const name = prefix + key;
    assert.ok(env[name], `missing required runtime input ${name}`);
    paths[key] = env[name];
  }
  assert.equal(paths.ADMISSION_RECEIPT, join(directory, "joined.json"));
  assert.equal(paths[focused ? "EXCHANGE_RECEIPTS" : "ADMISSION_PROVENANCE"],
    focused ? directory : join(directory, "provenance.json"));
  for (const key of [focused ? "ADMISSION_DEFAULT_BIN" : "JOINED_REDUCER_BIN",
    focused ? "ADMISSION_PROVENANCE" : "EXCHANGE_RECEIPTS"]) {
    assert.equal(env[prefix + key], undefined, `unexpected runtime input ${prefix + key}`);
  }
  const files = [paths[native], paths[extraNative], ...leafFiles.map(file => join(paths[leaf], file))];
  for (const [i, path] of files.entries()) {
    accessSync(path, i < 2 ? constants.R_OK | constants.X_OK : constants.R_OK);
    assert.ok(statSync(path).isFile() && statSync(path).size > 0, `invalid runtime input ${path}`);
    hashes[path] = sha(readFileSync(path));
  }
  return { mode, head: head(), paths, hashes };
}

function verifyTap(dir, expected) {
  const tap = readFileSync(join(dir, "test.tap"), "utf8");
  for (const [key, count] of Object.entries({ tests: expected, pass: expected, fail: 0, cancelled: 0, skipped: 0, todo: 0 })) {
    assert.deepEqual(tap.match(new RegExp(`^# ${key} .*$`, "gm")), [`# ${key} ${count}`], `TAP ${key}: ${dir}`);
  }
  const cases = [...tap.matchAll(/^( *)ok \d+ - (.*)$/gm)].map(([, indent, name]) => indent + name);
  assert.equal(cases.length, expected, `TAP case count: ${dir}`);
  return cases;
}

function verifySettlements(results) {
  const rejected = reason => ({ status: "rejected", reason });
  for (const [i, name] of addedModes.entries()) {
    const p = read(join(directory, name + ".json"));
    assert.deepEqual(p, results[name], `STOP receipt differs from joined result: ${name}`);
    assert.equal(p.installed.request_id, sha(name));
    assert.deepEqual(p.status.stop, { installed: true, epoch: 1, request_id: sha(name), seq: 1 });
    assert.deepEqual(p.held, rejected("local_work_unsettled"));
    assert.deepEqual([p.http, p.response, p.replay], [502, { error: "outcome_unknown" }, [409, "execution_used"]]);
    assert.deepEqual(p.externalArrivals, { s3: 0, leaf: 0, native: 0, table: 0 });
    assert.deepEqual([p.preread.cap, p.preread.response], [33315, [413, "read_limit_exceeded"]]);
    assert.deepEqual([p.status.generation.active, p.status.publication.fenced, p.status.provider.drained], [1, false, false]);
    assert.equal(p.journal.capture.state, "pending");
    assert.equal(p.journal.execution.length, 16);
    const part = p.journal.execution.at(-1);
    assert.deepEqual([part.state, part.bucket_attempted], ["dispatched", 1]);
    assert.equal(p.nativeCalls.length, 1);
    if (i === 0) {
      assert.deepEqual([p.ack.status, p.ack.local_drained, p.ack.publication_fenced], ["acknowledged", true, true]);
      assert.deepEqual(p.ack.stop, p.status.stop);
      assert.deepEqual([p.fenceAckLostReply.status, p.fenceAckLost.execution.at(-1).state], ["unknown", "dispatched"]);
      assert.equal(p.fencedOnly.state.Cancelled.fenced, true);
      assert.equal(p.fencedOnly.lifecycle.publication.fenced, false);
      assert.equal(p.settled.capture.state, "closed");
      assert.deepEqual([p.settledStatus.generation.active, p.settledStatus.provider.drained], [1, false]);
      assert.equal(p.etagEvidence.controlUnchanged, true);
      assert.notEqual(p.etagEvidence.persistedETag, p.etagEvidence.observed.etag);
      assert.deepEqual(p.resumeWhileHeld.response, { ok: false, error: "generation_active", generation: 1 });
      assert.deepEqual(p.resumeWhileHeld.trace, []);
      assert.equal(p.resumeWhileHeld.controlUnchanged, true);
    } else {
      assert.deepEqual(p.lastJournal, p.journal);
      assert.equal(p.ack, undefined);
      if (i === 1) {
        for (const key of ["absent", "foreign", "changed"]) assert.deepEqual(p[key], rejected("settlement_unverified"));
      } else if (i === 2) {
        assert.deepEqual(p.interrupted, rejected("local_work_unsettled"));
        assert.deepEqual([p.reducerExit.confirmed, p.reducerExit.signal], [true, "SIGKILL"]);
        assert.deepEqual([p.nativeCalls[0].complete, p.nativeCalls[0].transportLost], [false, true]);
      } else {
        assert.deepEqual(p.interrupted, rejected("settlement_unverified"));
        assert.deepEqual([p.bucketAckLost.persistedETag, part.etag], [null, null]);
        assert.equal(p.bucketAckLost.actual.operation, part.operation_id);
        assert.match(p.bucketAckLost.actual.landedETag, /^[a-f0-9]{32}$/);
      }
    }
  }
}

if (action === "pin") {
  writeFileSync(inputFile, JSON.stringify(runtimeInputs(), null, 2) + "\n", { flag: "wx" });
} else if (action === "run") {
  assert.deepEqual(runtimeInputs(), read(inputFile), "runtime inputs changed across the namespace boundary");
  const tests = focused ? [testFile] : ["test/count-admission-authority.test.mjs", "test/count-lifecycle.test.mjs", testFile];
  const result = spawnSync(process.execPath, ["--test", ...tests], { stdio: "inherit" });
  if (result.error) throw result.error;
  process.exitCode = result.status ?? 1;
} else {
  assert.equal(action, "verify");
  const base = read(join(baseline, "joined.json"));
  const joined = read(join(directory, "joined.json"));
  const baselineCount = focused ? 11 : 107;
  // #302's inherited roster has no additions. The four settlement modes extend #305's focused roster.
  const extra = focused ? addedModes : [];
  const cases = verifyTap(directory, baselineCount + extra.length);
  const expectedCases = verifyTap(baseline, baselineCount).concat(extra.map(name => "    " + name));
  assert.deepEqual(cases.sort(), expectedCases.sort(), "TAP case identity changed");
  assert.deepEqual(Object.keys(joined.results).sort(), Object.keys(base.results).concat(extra).sort(), "runtime mode identity changed");
  const inputs = read(inputFile);
  assert.equal(inputs.head, head());
  assert.equal(inputs.mode, mode);
  const { paths, hashes } = inputs;
  assert.equal(joined.executableSha256, hashes[paths[native]]);
  assert.equal(joined[focused ? "reducerExecutableSha256" : "defaultExecutableSha256"], hashes[paths[extraNative]]);
  for (const file of leafFiles) assert.equal(joined.leafInputs[file], hashes[join(paths[leaf], file)]);
  if (focused) verifySettlements(joined.results);
}
