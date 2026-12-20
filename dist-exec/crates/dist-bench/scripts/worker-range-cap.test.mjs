import assert from "node:assert/strict";
import test from "node:test";
import { compare, landingMethod } from "./worker-range-cap.mjs";

const oracle = { rows: 1015, types: ["Int64", "Int64"], value: "fixture-digest" };
const header = {
    schema: "axon-worker-range-cap-v2",
    target: "local_workerd_miniflare_r2",
    fixture_sha256: "29f5fa0b90a83bba8e7d78d0126fce549235641cc35a5c9037d7a6241a69430b",
    native_oracle: oracle,
    fixture_seed: 42,
    caps_bytes: [131072, 327680, 16777216],
    iterations: 1,
    task_sha256: "task",
};
const counters = (cap, gets, bytes) => ({
    iteration: 1, cap_bytes: cap, table_get_attempts: gets, table_completed_body_bytes: bytes,
    http_status: 200, read_reconciliation: "reconciled", request_sha256: cap.toString(16).padStart(64, "0"),
    leaf_bytes_fetched: bytes, worker_cpu_us: null, wall_us: 1,
});
const refused = cap => ({
    ...counters(cap, 2, 65536), outcome: "refusal", leaf_error: { kind: "LimitExceeded" },
});
const success = (cap, gets) => ({
    ...counters(cap, gets, 327680), outcome: "success", typed_verdict: "identical",
    typed_digest: oracle, leaf_accounted_peak_bytes: cap,
});
const arms = () => {
    const [low, middle, high] = header.caps_bytes;
    return [
        [header, refused(low), refused(middle), success(high, 3)],
        [header, refused(low), success(middle, 4), success(high, 3)],
    ];
};

test("counts only a matched LimitExceeded to oracle-identical success", () => {
    const result = compare(...arms());
    assert.equal(result.qualification, "matched");
    assert.equal(result.avoided_refusals, 1);
    assert.deepEqual(result.cells.map(cell => cell.avoided_refusal), [false, true, false]);
});

test("rejects a changed task, wrong typed result, or an unaccounted refusal", () => {
    const [old, next] = arms();
    assert.throws(() => compare(old, [{ ...header, task_sha256: "other" }, ...next.slice(1)]));
    assert.throws(() => compare(old, [header, next[1], { ...next[2], typed_digest: {} }, next[3]]));
    for (const changed of [
        { table_get_attempts: null }, { request_sha256: "a".repeat(64) },
        { http_status: 503 }, { read_reconciliation: "unavailable" },
        { table_completed_body_bytes: old[2].leaf_bytes_fetched + 1 },
    ]) {
        assert.throws(() => compare([header, old[1], { ...old[2], ...changed }, old[3]], next));
    }
});

test("reports an unmet match when the tight band never succeeds or has no exact-read signature", () => {
    const [old, next] = arms();
    for (const middle of [old[2], { ...next[2], table_get_attempts: 3 }]) {
        const result = compare(old, [header, next[1], middle, next[3]]);
        assert.equal(result.qualification, "unmet");
        assert.match(result.unmet[0].reason, /exact-read signature/);
    }
});

test("requires the 16 MiB typed coalesced control to agree across arms", () => {
    const [old, next] = arms();
    const result = compare(old, [header, next[1], next[2], { ...next[3], table_get_attempts: 4 }]);
    assert.equal(result.qualification, "unmet");
    assert.match(result.unmet[0].reason, /16 MiB coalesced control/);
});

test("accepts an exact squash, rejects a rebase tail or different head", () => {
    assert.equal(landingMethod(["pre"], "both PR patches", "both PR patches"), "squash");
    assert.throws(() => landingMethod(["pre"], "both PR patches", "last PR patch"));
    assert.throws(() => landingMethod(["pre", "different head"], "clean tree", "clean tree"));
});

test("requires a clean merge tree matching the landing even with the right parents", () => {
    const parents = ["pre", "fdb6d7d669ef0ae4272098ac36ab6a3f69f7ba8c"];
    assert.equal(landingMethod(parents, "clean tree", "clean tree"), "merge");
    assert.throws(() => landingMethod(parents, "clean tree", "manual tree"), /differs from Git's clean merge/);
    assert.throws(() => landingMethod(parents, undefined, "manual tree"), /differs from Git's clean merge/);
});
