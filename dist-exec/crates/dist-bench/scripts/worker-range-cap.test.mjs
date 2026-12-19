import assert from "node:assert/strict";
import test from "node:test";
import { compare } from "./worker-range-cap.mjs";

const oracle = { rows: 1015, types: ["Int64", "Int64"], value: "fixture-digest" };
const header = {
    schema: "axon-worker-range-cap-v1",
    target: "local_workerd_miniflare_r2",
    fixture_sha256: "29f5fa0b90a83bba8e7d78d0126fce549235641cc35a5c9037d7a6241a69430b",
    native_oracle: oracle,
    caps_bytes: [131072, 327680, 16777216],
    iterations: 1,
    task_sha256: "task",
};
const counters = (cap, gets, bytes) => ({
    iteration: 1, cap_bytes: cap, get_attempts: gets, get_completed_bytes: bytes,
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
    assert.equal(result.avoided_refusals, 1);
    assert.deepEqual(result.cells.map(cell => cell.avoided_refusal), [false, true, false]);
});

test("rejects a changed task, wrong typed result, or an unaccounted refusal", () => {
    const [old, next] = arms();
    assert.throws(() => compare(old, [{ ...header, task_sha256: "other" }, ...next.slice(1)]));
    assert.throws(() => compare(old, [header, next[1], { ...next[2], typed_digest: {} }, next[3]]));
    assert.throws(() => compare([header, old[1], { ...old[2], get_attempts: null }, old[3]], next));
});

test("requires a tight-cap GET count distinct from the coalesced control", () => {
    const [old, next] = arms();
    assert.throws(() => compare(old, [header, next[1], { ...next[2], get_attempts: 3 }, next[3]]));
});
