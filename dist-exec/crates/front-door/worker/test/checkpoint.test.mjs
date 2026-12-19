// Pure regression for the checkpoint wrapper. It needs no native binary and always runs. It proves that an action
// which throws (an expected rejection) cannot skip the invariant checks that run after it.
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { checkedAction } from "../tools/checkpoint.mjs";

const QUERY_MARKER = ".0000000000000000000000000000000000000000000000000000000000000000.used";

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), "axon-checkpoint-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  await writeFile(join(dir, "profile.json"), "{}");
  let dispatches = 0;
  return { dir, queryMarker: QUERY_MARKER, dispatchCount: () => dispatches, dispatch: () => { dispatches++; } };
}

test("a rejected action that wrote a file still fails on the invariant, not on its own error", async t => {
  const ctx = await fixture(t);
  await assert.rejects(
    checkedAction(ctx, "a refused probe", async () => {
      await writeFile(join(ctx.dir, "leaked.bin"), "written before the rejection");
      throw Object.assign(new Error("fetch failed"), { cause: { code: "ECONNREFUSED" } });
    }),
    /a refused probe changed the handoff directory/,
  );
});

test("a rejected action that created the query marker still fails on the invariant", async t => {
  const ctx = await fixture(t);
  await assert.rejects(
    checkedAction(ctx, "a refused query", async () => {
      await writeFile(join(ctx.dir, QUERY_MARKER), "");
      throw new Error("refused");
    }),
    /a refused query changed the handoff directory/,
  );
});

test("a rejected action that dispatched a request still fails on the dispatch check", async t => {
  const ctx = await fixture(t);
  await assert.rejects(
    checkedAction(ctx, "a refused dispatch", async () => {
      ctx.dispatch();
      throw new Error("refused");
    }),
    /a refused dispatch: a dispatch spy observed a request/,
  );
});

test("an action that rejects without any change returns its error, with both snapshots and counts recorded", async t => {
  const ctx = await fixture(t);
  const settled = await checkedAction(ctx, "a clean refusal", async () => {
    throw Object.assign(new Error("fetch failed"), { cause: { code: "ECONNREFUSED" } });
  });
  assert.equal(settled.error.cause.code, "ECONNREFUSED");
  assert.deepEqual(settled.before, settled.after);
  assert.equal(settled.dispatchBefore, 0);
  assert.equal(settled.dispatchAfter, 0);
});
