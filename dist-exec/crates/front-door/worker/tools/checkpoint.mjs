// Exact persistent checkpoints for a handoff directory, and the invariant wrapper every tested action runs inside.
// checkedAction takes a snapshot, runs the action, then takes a second snapshot even if the action threw. Invariant
// failures (a changed tree or file, a handoff artifact, or a moved dispatch count) throw before the action's own error
// is returned, so an expected rejection can never bypass the checks.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { lstat, readFile, readdir } from "node:fs/promises";
import { join } from "node:path";

export const sha = bytes => createHash("sha256").update(bytes).digest("hex");

// Exact persistent checkpoint: every entry's path and kind, and each file's size and full content hash.
export async function snapshot(dir) {
  const out = {};
  for (const name of (await readdir(dir, { recursive: true })).sort()) {
    const info = await lstat(join(dir, name));
    if (info.isDirectory()) out[`${name}/`] = "dir";
    else if (info.isFile()) out[name] = `${info.size}:${sha(await readFile(join(dir, name)))}`;
    else out[name] = "non-regular";
  }
  return out;
}

// Exact equality. No allowance of any kind is made here.
export function assertUnchanged(before, after, label) {
  assert.deepEqual(after, before, `${label} changed the handoff directory`);
}

// Handoff artifacts that must be absent at every checkpoint: the query marker, the admitted-source directory, and any
// commit, log, or control record.
export function assertNoHandoffArtifacts(state, label, queryMarker) {
  assert.equal(state[queryMarker], undefined, `${label}: the query handoff marker exists`);
  for (const name of Object.keys(state)) {
    if (/(^|\/)(_delta_log|_ops|_control|missing-source)(\/|$)/.test(name)) {
      throw new Error(`${label}: handoff artifact ${name} exists`);
    }
  }
}

// ctx: { dir, queryMarker, dispatchCount() }. Returns { value } or { error }, plus the before and after snapshots and
// the dispatch counts. The caller decides what the outcome must be; the invariants above always run first.
export async function checkedAction(ctx, label, run) {
  const before = await snapshot(ctx.dir);
  const dispatchBefore = ctx.dispatchCount();
  let settled;
  try {
    settled = { value: await run() };
  } catch (error) {
    settled = { error };
  }
  const after = await snapshot(ctx.dir);
  assertUnchanged(before, after, label);
  assertNoHandoffArtifacts(after, label, ctx.queryMarker);
  const dispatchAfter = ctx.dispatchCount();
  assert.equal(dispatchAfter, dispatchBefore, `${label}: a dispatch spy observed a request`);
  return { ...settled, before, after, dispatchBefore, dispatchAfter };
}
