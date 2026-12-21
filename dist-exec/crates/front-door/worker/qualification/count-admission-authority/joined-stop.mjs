// shortcut: recover the first native part only, extend when other joined cut points need settlement.
import { executionJournal, executionKeys, executionUnknown } from "./execution-probe.mjs";
import { dispatchOperation, submit } from "./joined-dispatch.mjs";
import { bytes, exactSnapshot, exchangeEnabled, hex, parse, reject, sealKey, strongETag } from "./joined-exchange.mjs";
import { WRITE_REFUSED } from "./gate.js";

const encoder = new TextEncoder();
const bodyOf = doc => hex(encoder.encode(JSON.stringify(doc)));
export const settlementEnabled = env => exchangeEnabled(env) && env.COUNT_JOINED_STOP_SETTLEMENT === "1";

async function exactOperation(row, grant) {
  return row.identity === grant.identity && row.bucket_attempted === 1 && strongETag.test(row.etag) &&
    row.operation_id === await dispatchOperation(grant, row.seq, row.key, row.op, row.condition, bytes(row.body_hex));
}

// The published partial seal and its winning fence are immutable. Fence the unfinished final
// task and create its stage tombstone between the two execution-record CASes (the v3 close protocol).
function closure(scope, rows, stop) {
  const record = rows[5];
  const finalFence = rows[14];
  const running = parse(record.body_hex);
  const fence = parse(finalFence.body_hex);
  if (running.state !== "Running" || fence.closed !== null || fence.winner !== null) return null;
  const last = rows[16];
  const at = last ? parse(last.body_hex).state.Cancelled?.at_ms : Date.now();
  if (!Number.isSafeInteger(at) || at <= 0) return null;
  const cancelled = { at_ms: at, reason: `local COUNT STOP ${stop.request_id}`, fenced: false };
  return [
    { key: record.key, previous: record, doc: { ...running, state: { Cancelled: cancelled } } },
    { key: finalFence.key, previous: finalFence, doc: { ...fence, closed: "Cancelled" } },
    { key: scope.prefix + sealKey(scope.execution, "final"), doc: {
      contract_version: running.contract_version, execution_id: running.execution_id,
      plan_digest: running.plan_digest, stage_id: "final", closure: "Cancelled",
    } },
    { key: record.key, previous: last, doc: { ...running, state: { Cancelled: { ...cancelled, fenced: true } } } },
  ];
}

export async function fenceJoinedStop(ctx, env, scope, grant, stop, allowed) {
  const sql = ctx.storage.sql;
  const rows = executionJournal(sql);
  const part = rows[15];
  const recordKey = scope.prefix + executionKeys(scope.execution).record;
  if (!part || rows.length > 20 || !part.key.endsWith(".parquet") ||
      part.op !== "create" || part.condition !== "*" ||
      !["dispatched", "settled"].includes(part.state) ||
      rows[5].key !== recordKey || rows[13].key !== scope.prefix + sealKey(scope.execution, "partial") ||
      rows.slice(0, 15).some(row => row.state !== "settled" || row.identity !== grant.identity) ||
      !await exactOperation(part, grant)) return reject("settlement_unverified");
  const steps = closure(scope, rows, stop);
  if (!steps) return reject("settlement_unverified");
  for (const [index, row] of rows.slice(16).entries()) {
    const { key, previous, doc } = steps[index];
    if (!["settled", "dispatched"].includes(row.state) || row.key !== key || row.body_hex !== bodyOf(doc) ||
        row.op !== (previous ? "cas" : "create") || row.condition !== (previous?.etag ?? "*") ||
        !await exactOperation(row, grant)) return reject("settlement_unverified");
  }
  if (!await allowed.check() || !await exactSnapshot(env, scope, rows) || !allowed.current()) {
    return reject("settlement_unverified");
  }
  // Acknowledgements may have been interrupted after the durable ETag was journaled. Resolve by
  // exact point observation only. Missing objects, stale ETags and foreign metadata all stay held.
  sql.exec("UPDATE execution_effects SET state = 'settled' WHERE seq >= 16 AND state = 'dispatched'");
  await ctx.storage.sync();

  for (const { key, previous, doc } of steps.slice(rows.length - 16)) {
    const live = executionJournal(sql);
    const predecessor = doc.state?.Cancelled?.fenced ? live[16] : previous;
    const condition = predecessor?.etag ?? "*";
    const op = condition === "*" ? "create" : "cas";
    const body = encoder.encode(JSON.stringify(doc));
    const verdict = await env.STORE_COORDINATOR[op]({ key: key.slice(scope.prefix.length), body,
      ...(op === "cas" && { etag: condition }) });
    if (verdict.status !== "rejected" || verdict.reason !== WRITE_REFUSED ||
        !await exactSnapshot(env, scope, live)) return executionUnknown;
    const result = await submit(ctx, env, grant, allowed, live, env.CONTROL, key, op, condition, hex(body));
    if (result.status !== (op === "cas" ? "swapped" : "created")) return executionUnknown;
  }
  const fenced = executionJournal(sql);
  return fenced.length === 20 && fenced.every(row => row.state === "settled") &&
    await allowed.check() && await exactSnapshot(env, scope, fenced) && allowed.current()
    ? { status: "fenced", part, terminal: fenced.at(-1) } : executionUnknown;
}
