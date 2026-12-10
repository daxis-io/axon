// The shipping wasm session has to answer a query it cannot run correctly with a typed error, not
// with a dead module or with rows it should not have returned. These tests drive the generated
// glue through the same calls the sandbox child makes.
import { beforeAll, describe, expect, test } from 'vitest';
import { SandboxQuerySession } from './wasm/axon_web_wasm.js';
import { BROWSER_SAFE_RESULT_ROW_LIMIT } from './axon-browser-sdk.ts';
import {
  loadWasmQueryGlue,
  openEventIds,
  openProdLikeEvents,
  previewRows,
  runSqlStream,
} from './wasm-query-session-test-harness.ts';

beforeAll(() => {
  loadWasmQueryGlue();
});

describe('multi-partition plans', () => {
  // The SQL scope lets a set operation through inside an expression subquery. It plans a merge of
  // two partitions, which spawns onto a Tokio runtime that wasm32 does not have.
  test('a set operation inside a subquery is refused and the session keeps answering', async () => {
    const session = new SandboxQuerySession();
    const eventIds = await openEventIds(session);

    const refused = await runSqlStream(
      session,
      eventIds,
      'SELECT event_id FROM event_ids WHERE event_id IN ' +
        '(SELECT event_id FROM event_ids UNION ALL SELECT event_id FROM event_ids)',
    );

    expect(refused.status).toBe('failed');
    expect(refused.error).toMatchObject({
      code: 'fallback_required',
      fallback_reason: {
        capability_gate: {
          capability: 'multi_partition_execution',
          required_state: 'native_only',
        },
      },
    });

    const next = await runSqlStream(
      session,
      eventIds,
      'SELECT event_id FROM event_ids WHERE event_id < 3 ORDER BY event_id',
    );
    expect(previewRows(next).map((row) => Number(row[0]))).toEqual([0, 1, 2]);
  }, 60_000);
});

describe('descriptor capability reports', () => {
  test('required_capabilities stop a table whose browser_compatibility names other capabilities', async () => {
    const session = new SandboxQuerySession();
    const plain = await openProdLikeEvents(session, 'events');
    const readable = await runSqlStream(session, plain, 'SELECT COUNT(*) AS row_count FROM events');
    expect(readable.status).toBe('succeeded');

    const gated = await openProdLikeEvents(session, 'gated_events', {
      browser_compatibility: { capabilities: { signed_url_access: 'supported' } },
      required_capabilities: { capabilities: { deletion_vectors: 'native_only' } },
    });
    const refused = await runSqlStream(
      session,
      gated,
      'SELECT COUNT(*) AS row_count FROM gated_events',
    );

    expect(refused.status).toBe('failed');
    expect(refused.error).toMatchObject({
      code: 'fallback_required',
      fallback_reason: {
        capability_gate: { capability: 'deletion_vectors', required_state: 'native_only' },
      },
    });
  }, 60_000);
});

describe('result row count', () => {
  // The SDK calls a result complete only when this count is below the row limit it applied.
  test('the preview reports how many rows the result holds, capped by the page', async () => {
    const session = new SandboxQuerySession();
    const eventIds = await openEventIds(session);

    const capped = await runSqlStream(session, eventIds, 'SELECT event_id FROM event_ids');
    const whole = await runSqlStream(
      session,
      eventIds,
      'SELECT event_id FROM event_ids WHERE event_id < 3',
    );

    expect(Number(capped.preview?.row_count)).toBe(BROWSER_SAFE_RESULT_ROW_LIMIT);
    expect(Number(whole.preview?.row_count)).toBe(3);
  }, 60_000);
});
