import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { isAbsolute } from 'node:path';

// Keep the broker-specific control plane outside the gate. The adapter's logs and raw
// evidence can contain grant IDs or object keys, so neither stream is inherited.
export function stagingCommand(path, input, env) {
  assert(isAbsolute(path));
  const output = execFileSync(path, {
    env,
    input: JSON.stringify(input),
    stdio: ['pipe', 'pipe', 'pipe'],
    timeout: 30_000,
    maxBuffer: 1024 * 1024,
    encoding: 'utf8',
  });
  return input.action === 'arm' ? undefined : JSON.parse(output);
}

export function verifyRenewal(ops, phase) {
  const plans = ops.filter((r) => r.action === 'plan');
  assert(
    plans.length === 2 &&
      plans[0].generation === 1 &&
      plans[0].status === 200 &&
      plans[1].generation === 2 &&
      plans[1].status === (phase === 'approved' ? 200 : 403),
  );
  const expired = ops.find(
    (r) =>
      r.action === 'range' && r.generation === 1 && r.status === 403 && r.code === 'grant_expired',
  );
  assert(
    expired &&
      typeof expired.path === 'string' &&
      !expired.path.startsWith('_delta_log/') &&
      Number.isSafeInteger(expired.start) &&
      expired.start >= 0 &&
      Number.isSafeInteger(expired.end) &&
      expired.end > expired.start,
  );
  const pos = ops.indexOf(expired);
  assert(ops.indexOf(plans[0]) < pos && pos < ops.indexOf(plans[1]));
  assert(
    ops
      .slice(ops.indexOf(plans[0]) + 1, pos)
      .some(
        (r) =>
          r.action === 'range' &&
          r.generation === 1 &&
          r.status === 206 &&
          !r.path.startsWith('_delta_log/'),
      ),
  );
  const after = ops.slice(ops.indexOf(plans[1]) + 1);
  if (phase === 'approved') {
    assert(
      after.some(
        (r) =>
          r.action === 'range' &&
          r.generation === 2 &&
          r.status === 206 &&
          r.path === expired.path &&
          r.start === expired.start &&
          r.end === expired.end,
      ),
      'approved renewal did not serve the same rejected expired range',
    );
  } else {
    assert(!after.some((r) => r.action === 'range' && r.status === 206));
  }
}

// Counters are optional per layer. Echo only validated numbers. A missing log is never zero.
export function phaseEvidence(input, evidence) {
  const ids = input.requestIds;
  assert(
    ids.length &&
      new Set(ids).size === ids.length &&
      Array.isArray(evidence.requestIds) &&
      evidence.requestIds.length === ids.length &&
      ids.every((id) => evidence.requestIds.includes(id)),
  );
  if (input.phase === 'approved' || input.phase === 'denied') {
    assert(
      ids.length === 1 &&
        evidence.operations.every((r) => r.requestId === ids[0] && r.snapshotVersion === 7),
    );
    verifyRenewal(evidence.operations, input.phase);
  }
  return Object.fromEntries(
    ['broker', 'storage', 'cdn'].map((layer) => {
      const counts = evidence.layers?.[layer];
      if (!counts) return [layer, null];
      const fields = ['requests', 'requestBodyBytes', 'responseBodyBytes'];
      assert(fields.every((k) => Number.isSafeInteger(counts[k]) && counts[k] >= 0));
      return [layer, Object.fromEntries(fields.map((k) => [k, counts[k]]))];
    }),
  );
}
