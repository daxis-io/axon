import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { Route } from '@playwright/test';
import { describe, expect, it, vi } from 'vitest';
import {
  RangeScheduleController,
  canonicalRequestsByPhase,
  expectedSpillForcingRows,
  parseSingleRange,
  shortReadResponse,
} from '../tests/support/range-fault-schedule.ts';

function mockRoute(range: string | null) {
  const headers = range === null ? {} : { range };
  return {
    request: () => ({ headers: () => headers }),
    continue: vi.fn(async () => undefined),
    fulfill: vi.fn(async () => undefined),
    abort: vi.fn(async () => undefined),
  };
}

function asRoute(route: ReturnType<typeof mockRoute>): Route {
  return route as unknown as Route;
}

const OBJECT = Uint8Array.from({ length: 1000 }, (_, index) => index % 251);

describe('parseSingleRange', () => {
  it('reads bounded, open-ended and suffix ranges and clamps to the object', () => {
    expect(parseSingleRange('bytes=10-19', 1000)).toEqual({ start: 10, end: 19 });
    expect(parseSingleRange('bytes=990-', 1000)).toEqual({ start: 990, end: 999 });
    expect(parseSingleRange('bytes=-24', 1000)).toEqual({ start: 976, end: 999 });
    expect(parseSingleRange('bytes=900-5000', 1000)).toEqual({ start: 900, end: 999 });
    expect(parseSingleRange(null, 1000)).toEqual({ start: 0, end: 999 });
  });

  it('refuses ranges outside the object or malformed headers', () => {
    expect(parseSingleRange('bytes=1000-1001', 1000)).toBeUndefined();
    expect(parseSingleRange('bytes=20-10', 1000)).toBeUndefined();
    expect(parseSingleRange('items=0-1', 1000)).toBeUndefined();
    expect(parseSingleRange('bytes=-0', 1000)).toBeUndefined();
  });
});

describe('shortReadResponse', () => {
  it('declares the full window but delivers only the first half of its bytes', () => {
    const response = shortReadResponse(OBJECT, { start: 100, end: 199 });

    expect(response.status).toBe(206);
    expect(response.headers['content-range']).toBe('bytes 100-199/1000');
    expect(response.headers['content-length']).toBe('50');
    expect(response.body.byteLength).toBe(50);
    expect(Uint8Array.from(response.body)).toEqual(OBJECT.subarray(100, 150));
  });
});

describe('RangeScheduleController', () => {
  it('forwards requests unchanged in pass mode', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('open', 'pass');
    const route = mockRoute('bytes=0-9');

    await controller.handle(asRoute(route));

    expect(route.continue).toHaveBeenCalledTimes(1);
    expect(route.fulfill).not.toHaveBeenCalled();
    expect(controller.snapshotEvents()).toEqual([
      {
        seq: 1,
        phase: 'open',
        event: 'request',
        attempt: 1,
        range: 'bytes=0-9',
        repeats_range: false,
        declared_bytes: 10,
      },
    ]);
  });

  it('answers exactly the named attempt with a short response and forwards the rest', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('fault', 'short_read', 2);
    const first = mockRoute('bytes=0-9');
    const second = mockRoute('bytes=10-19');
    const third = mockRoute('bytes=20-29');

    await controller.handle(asRoute(first));
    await controller.handle(asRoute(second));
    await controller.handle(asRoute(third));

    expect(first.continue).toHaveBeenCalledTimes(1);
    expect(second.continue).not.toHaveBeenCalled();
    expect(second.fulfill).toHaveBeenCalledTimes(1);
    expect(third.continue).toHaveBeenCalledTimes(1);
    expect(controller.stats().fault).toMatchObject({ requests: 3, faults: 1 });
    expect(controller.snapshotEvents().find((event) => event.event === 'short_read')).toMatchObject(
      { attempt: 2, declared_bytes: 10, delivered_bytes: 5 },
    );
  });

  it('parks requests in arrival order and releases them FIFO only on request', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    const a = mockRoute('bytes=0-9');
    const b = mockRoute('bytes=10-19');

    await controller.handle(asRoute(a));
    await controller.handle(asRoute(b));
    expect(a.continue).not.toHaveBeenCalled();
    expect(controller.heldCount()).toBe(2);
    expect(await controller.waitForArrivalAfter(0)).toBe('arrival');

    expect(await controller.releaseOldest()).toBe(1);
    expect(a.continue).toHaveBeenCalledTimes(1);
    expect(b.continue).not.toHaveBeenCalled();
    expect(controller.heldCount()).toBe(1);
    expect(controller.stats().interrupt.high_water_held).toBe(2);
  });

  it('answers a whole parked batch in arrival order and waits only for a later arrival', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    const a = mockRoute('bytes=0-9');
    const b = mockRoute('bytes=10-19');
    await controller.handle(asRoute(a));
    await controller.handle(asRoute(b));

    expect(await controller.releaseAll()).toEqual([1, 2]);
    expect(a.continue).toHaveBeenCalledTimes(1);
    expect(b.continue).toHaveBeenCalledTimes(1);
    expect(controller.heldCount()).toBe(0);

    const quiescent = controller.arrivalCount();
    const next = controller.waitForArrivalAfter(quiescent);
    await controller.handle(asRoute(mockRoute('bytes=20-29')));
    expect(await next).toBe('arrival');
    expect(controller.snapshotEvents().filter((event) => event.event === 'release')).toHaveLength(
      2,
    );
  });

  it('wakes a waiter on a new arrival and resolves done only for the expected query', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    controller.expectQuery('query-current');

    const waiting = controller.waitForArrivalAfter(0);
    controller.markQueryDone('query-earlier');
    await controller.handle(asRoute(mockRoute('bytes=0-9')));
    expect(await waiting).toBe('arrival');

    await controller.releaseAll();
    const done = controller.waitForArrivalAfter(controller.arrivalCount());
    controller.markQueryDone('query-current');
    expect(await done).toBe('done');
  });

  it('counts a repeated range as a retry and aborts parked requests on abandon', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('fresh', 'hold');
    const parked = mockRoute('bytes=0-9');
    await controller.handle(asRoute(parked));
    await controller.handle(asRoute(mockRoute('bytes=0-9')));

    expect(controller.stats().fresh).toMatchObject({ requests: 2, retries: 1 });
    expect(controller.stats().fresh.declared_bytes_requested).toBe(20);
    expect(await controller.abandonHeld()).toBe(2);
    expect(controller.heldCount()).toBe(0);
    expect(controller.snapshotEvents().at(-1)).toMatchObject({ event: 'abandon', count: 2 });
    expect(parked.abort).toHaveBeenCalledTimes(1);
  });

  it('rejects a release with nothing parked', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    await expect(controller.releaseOldest()).rejects.toThrow('no held request to release');
  });
});

describe('canonicalRequestsByPhase', () => {
  it('sorts each phase request multiset, counts faults, and drops excluded phases', () => {
    const events = [
      {
        seq: 1,
        phase: 'fresh',
        event: 'request' as const,
        attempt: 2,
        range: 'bytes=10-19',
        repeats_range: false,
        declared_bytes: 10,
      },
      {
        seq: 2,
        phase: 'fresh',
        event: 'request' as const,
        attempt: 1,
        range: 'bytes=0-9',
        repeats_range: false,
        declared_bytes: 10,
      },
      {
        seq: 3,
        phase: 'fault',
        event: 'short_read' as const,
        attempt: 1,
        range: 'bytes=0-9',
        declared_bytes: 10,
        delivered_bytes: 5,
      },
      {
        seq: 4,
        phase: 'interrupt',
        event: 'request' as const,
        attempt: 1,
        range: 'bytes=20-29',
        repeats_range: false,
        declared_bytes: 10,
      },
    ];

    const summary = canonicalRequestsByPhase(events, ['interrupt']);

    expect(summary).toEqual({
      fresh: {
        requests: ['bytes=0-9|declared=10|repeats=false', 'bytes=10-19|declared=10|repeats=false'],
        faults: 0,
      },
      fault: { requests: [], faults: 1 },
    });
  });

  it('is independent of arrival order, which is why the ordered trace is evidence only', () => {
    const request = (seq: number, range: string) => ({
      seq,
      phase: 'fresh',
      event: 'request' as const,
      attempt: seq,
      range,
      repeats_range: false,
      declared_bytes: 10,
    });
    const forward = [request(1, 'bytes=0-9'), request(2, 'bytes=10-19')];
    const reversed = [request(1, 'bytes=10-19'), request(2, 'bytes=0-9')];

    expect(canonicalRequestsByPhase(reversed)).toEqual(canonicalRequestsByPhase(forward));
  });
});

describe('expectedSpillForcingRows', () => {
  it('covers every row of every union segment exactly once', () => {
    const rows = expectedSpillForcingRows(65_536, 16);

    expect(rows).toHaveLength(500);
    // 16 * 65536 = 1048576 rows; 1048576 % 500 = 76, so groups 0..75 hold 2098 rows each.
    expect(rows[0]).toEqual([
      '0',
      '1099876500',
      '2199753000',
      '2098',
      '0',
      '1048500',
      '1099876500',
    ]);
    const totalRows = rows.reduce((sum, row) => sum + Number(row[3]), 0);
    expect(totalRows).toBe(65_536 * 16);
  });
});

describe('CI wiring', () => {
  it('runs the replay lane in the artifact job after the build and before the 10-run qualification', () => {
    const ci = readFileSync(
      resolve(import.meta.dirname, '../../../.github/workflows/ci.yml'),
      'utf8',
    );
    const job = ci.slice(
      ci.indexOf('  browser-external-memory-artifact:'),
      ci.indexOf('  browser-datafusion-wasm-size:'),
    );
    const build = job.indexOf('run: npm run build\n');
    const replay = job.indexOf('run: npm run test:browser:storage-fault-replay');
    const qualification = job.indexOf('run: npm run test:browser:external-memory:qualification');

    expect(build).toBeGreaterThanOrEqual(0);
    expect(replay).toBeGreaterThan(build);
    expect(qualification).toBeGreaterThan(replay);
  });
});
