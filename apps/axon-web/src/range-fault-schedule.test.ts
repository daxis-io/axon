import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { Route } from '@playwright/test';
import { describe, expect, it, vi } from 'vitest';
import {
  descriptorFromDeltaCommit,
  parseDeltaCommit,
  snapshotIdentity,
} from '../tests/support/delta-log-descriptor.ts';
import {
  RangeScheduleController,
  canonicalRequestsByPhase,
  expectedSpillForcingRows,
  parseSingleRange,
  runGatedSteps,
  shortReadResponse,
  withDeadline,
} from '../tests/support/range-fault-schedule.ts';
import { STORAGE_FAULT_REPLAY_PINS as PINS } from '../tests/support/storage-fault-replay-pins.ts';

const OBJECT_PATH = '/fixtures/prod-like/page-index-ab/event-id.parquet';
const OBJECT = Uint8Array.from({ length: 1000 }, (_, index) => index % 251);

type MockRoute = ReturnType<typeof mockRoute>;

function mockRoute(range: string | null, path = OBJECT_PATH, onContinue?: () => Promise<void>) {
  const headers = range === null ? {} : { range };
  return {
    request: () => ({ url: () => `https://127.0.0.1:5180${path}`, headers: () => headers }),
    continue: vi.fn(async () => {
      await onContinue?.();
    }),
    fulfill: vi.fn(async () => undefined),
    abort: vi.fn(async () => undefined),
  };
}

function asRoute(route: MockRoute): Route {
  return route as unknown as Route;
}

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

describe('RangeScheduleController faults', () => {
  it('fires exactly one fault for the named object, range and occurrence', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('fault', 'short_read', {
      object: OBJECT_PATH,
      range: 'bytes=0-9',
      occurrence: 2,
    });
    const first = mockRoute('bytes=0-9');
    const second = mockRoute('bytes=0-9');
    const third = mockRoute('bytes=0-9');
    const otherObject = mockRoute('bytes=0-9', '/fixtures/other.parquet');
    const otherRange = mockRoute('bytes=10-19');

    for (const route of [first, otherObject, second, otherRange, third]) {
      await controller.handle(asRoute(route));
    }

    expect(first.continue).toHaveBeenCalledTimes(1);
    expect(second.fulfill).toHaveBeenCalledTimes(1);
    expect(second.continue).not.toHaveBeenCalled();
    expect(third.continue).toHaveBeenCalledTimes(1);
    expect(otherObject.continue).toHaveBeenCalledTimes(1);
    expect(otherRange.continue).toHaveBeenCalledTimes(1);
    expect(controller.stats().fault).toMatchObject({
      requests: 5,
      faults_fired: 1,
      rule_matches_seen: 3,
      repeated_range_requests: 2,
    });
    const shortReads = controller.snapshotEvents().filter((event) => event.event === 'short_read');
    expect(shortReads).toEqual([
      expect.objectContaining({
        object: OBJECT_PATH,
        range: 'bytes=0-9',
        occurrence: 2,
        requested_bytes: 10,
        declared_bytes: 10,
        delivered_bytes: 5,
      }),
    ]);
  });

  it('does not fire a rule that never reaches its occurrence', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('fault', 'short_read', {
      object: OBJECT_PATH,
      range: 'bytes=0-9',
      occurrence: 3,
    });
    await controller.handle(asRoute(mockRoute('bytes=0-9')));
    await controller.handle(asRoute(mockRoute('bytes=0-9')));

    expect(controller.stats().fault).toMatchObject({ faults_fired: 0, rule_matches_seen: 2 });
  });
});

describe('RangeScheduleController parked release', () => {
  it('releases only the snapshot taken at the start; a request arriving during the release stays parked', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    const late = mockRoute('bytes=20-29');
    const a = mockRoute('bytes=0-9', OBJECT_PATH, async () => {
      // A new storage request arrives while the snapshot is being answered.
      await controller.handle(asRoute(late));
    });
    const b = mockRoute('bytes=10-19');
    await controller.handle(asRoute(a));
    await controller.handle(asRoute(b));

    expect(await controller.releaseParkedSnapshot()).toBe(2);
    expect(a.continue).toHaveBeenCalledTimes(1);
    expect(b.continue).toHaveBeenCalledTimes(1);
    expect(late.continue).not.toHaveBeenCalled();
    expect(controller.heldCount()).toBe(1);
    expect(controller.arrivalCount()).toBe(3);
  });

  it('wakes a waiter on a new arrival and resolves done only for the expected query', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    controller.expectQuery('query-current');

    const waiting = controller.waitForArrivalAfter(0, 1_000);
    controller.markQueryDone('query-earlier');
    await controller.handle(asRoute(mockRoute('bytes=0-9')));
    expect(await waiting).toBe('arrival');

    await controller.releaseParkedSnapshot();
    const done = controller.waitForArrivalAfter(controller.arrivalCount(), 1_000);
    controller.markQueryDone('query-current');
    expect(await done).toBe('done');
  });

  it('rejects a bounded wait that nothing satisfies, and a later arrival is still observed', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    await expect(controller.waitForArrivalAfter(0, 5)).rejects.toThrow(/timed out after 5ms/);

    await controller.handle(asRoute(mockRoute('bytes=0-9')));
    await expect(controller.waitForArrivalAfter(0, 1_000)).resolves.toBe('arrival');
  });

  it('counts repeated ranges and aborts parked requests on abandon', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('fresh', 'hold');
    const parked = mockRoute('bytes=0-9');
    await controller.handle(asRoute(parked));
    await controller.handle(asRoute(mockRoute('bytes=0-9')));

    expect(controller.stats().fresh).toMatchObject({ requests: 2, repeated_range_requests: 1 });
    expect(controller.stats().fresh?.declared_bytes_requested).toBe(20);
    expect(await controller.abandonParked(1_000)).toBe(2);
    expect(controller.heldCount()).toBe(0);
    expect(controller.snapshotEvents().at(-1)).toMatchObject({ event: 'abandon', count: 2 });
    expect(parked.abort).toHaveBeenCalledTimes(1);
  });
});

describe('withDeadline', () => {
  it('returns the work result, or rejects when the work does not settle in time', async () => {
    await expect(withDeadline(Promise.resolve(7), 1_000, 'quick')).resolves.toBe(7);
    await expect(withDeadline(new Promise(() => undefined), 5, 'stuck')).rejects.toThrow(
      'stuck exceeded 5ms',
    );
  });
});

describe('canonicalRequestsByPhase', () => {
  it('sorts each phase request multiset, records fault shape, and drops excluded phases', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('fault', 'short_read', {
      object: OBJECT_PATH,
      range: 'bytes=0-9',
      occurrence: 1,
    });
    await controller.handle(asRoute(mockRoute('bytes=0-9')));
    controller.beginPhase('interrupt', 'hold');
    await controller.handle(asRoute(mockRoute('bytes=20-29')));

    const summary = canonicalRequestsByPhase(controller.snapshotEvents(), ['interrupt']);

    expect(summary).toEqual({
      fault: {
        requests: [`${OBJECT_PATH}|bytes=0-9|requested=10`],
        faults: [
          `object=${OBJECT_PATH}|range=bytes=0-9|occurrence=1|requested=10|declared=10|delivered=5`,
        ],
      },
    });
  });

  it('is independent of arrival order', () => {
    const request = (seq: number, range: string) => ({
      seq,
      phase: 'fresh',
      event: 'request' as const,
      attempt: seq,
      object: OBJECT_PATH,
      range,
      occurrence: 1,
      repeats_range: false,
      requested_bytes: 10,
    });
    const forward = [request(1, 'bytes=0-9'), request(2, 'bytes=10-19')];
    const reversed = [request(1, 'bytes=10-19'), request(2, 'bytes=0-9')];

    expect(canonicalRequestsByPhase(reversed)).toEqual(canonicalRequestsByPhase(forward));
  });
});

describe('pinned Delta snapshot', () => {
  const app = resolve(import.meta.dirname, '..');
  const fixtureDir = resolve(app, 'public/fixtures/storage-fault-replay');
  const manifestText = readFileSync(resolve(fixtureDir, 'delta-log-manifest.json'), 'utf8');
  const commitText = readFileSync(
    resolve(fixtureDir, '_delta_log/00000000000000000000.json'),
    'utf8',
  );
  const manifest = JSON.parse(manifestText) as {
    expected_version: number;
    partition_column_types: Record<string, string>;
    data_object: { url_path: string; size_bytes: number; sha256: string };
    log_object: { sha256: string };
  };

  function resolveFor(origin: string) {
    return descriptorFromDeltaCommit({
      tableUri: `${origin}${PINS.tableRootUrlPath}`,
      objectUrl: `${origin}${manifest.data_object.url_path}`,
      objectSizeBytes: manifest.data_object.size_bytes,
      requestedVersion: PINS.snapshotVersion,
      logVersion: manifest.expected_version,
      commitText,
      partitionColumnTypes: manifest.partition_column_types as Record<string, 'int64'>,
    });
  }

  it('matches the pinned manifest, commit and data object hashes', () => {
    expect(createHash('sha256').update(manifestText).digest('hex')).toBe(PINS.deltaManifestSha256);
    expect(createHash('sha256').update(commitText).digest('hex')).toBe(PINS.deltaLogSha256);
    expect(manifest.log_object.sha256).toBe(PINS.deltaLogSha256);
    expect(manifest.data_object.sha256).toBe(PINS.dataObjectSha256);
    expect(manifest.data_object.size_bytes).toBe(PINS.dataObjectBytes);
  });

  it('resolves version 0 with 16 active files over the pinned object, and refuses another version', () => {
    const descriptor = resolveFor('https://127.0.0.1:5180');

    expect(descriptor.snapshot_version).toBe(PINS.snapshotVersion);
    expect(descriptor.active_files).toHaveLength(PINS.activeFileCount);
    expect(descriptor.active_files[3]).toEqual({
      path: 'segment=3/event-id.parquet',
      url: `https://127.0.0.1:5180${PINS.dataObjectUrlPath}`,
      size_bytes: PINS.dataObjectBytes,
      partition_values: { segment: '3' },
    });
    expect(() =>
      descriptorFromDeltaCommit({
        tableUri: 'https://127.0.0.1:5180/fixtures/storage-fault-replay/',
        objectUrl: `https://127.0.0.1:5180${PINS.dataObjectUrlPath}`,
        objectSizeBytes: PINS.dataObjectBytes,
        requestedVersion: 1,
        logVersion: 0,
        commitText,
        partitionColumnTypes: { segment: 'int64' },
      }),
    ).toThrow(/snapshot_version_not_found/);
  });

  it('pins the resolved identity, independent of the server origin', () => {
    const identityHash = (origin: string) =>
      createHash('sha256')
        .update(JSON.stringify(snapshotIdentity(resolveFor(origin), origin)))
        .digest('hex');

    expect(identityHash('https://127.0.0.1:5180')).toBe(PINS.snapshotIdentitySha256);
    expect(identityHash('https://127.0.0.1:9999')).toBe(PINS.snapshotIdentitySha256);
  });

  it('refuses unsupported Delta actions and partition metadata that does not match', () => {
    expect(() => parseDeltaCommit('{"remove":{"path":"x"}}\n')).toThrow(
      /unsupported delta action 'remove'/,
    );
    expect(() =>
      descriptorFromDeltaCommit({
        tableUri: 'https://127.0.0.1:5180/fixtures/storage-fault-replay/',
        objectUrl: 'https://127.0.0.1:5180/x.parquet',
        objectSizeBytes: PINS.dataObjectBytes,
        requestedVersion: 0,
        logVersion: 0,
        commitText,
        partitionColumnTypes: { other: 'int64' },
      }),
    ).toThrow(/partition column types do not match/);
  });
});

describe('storage fault replay Delta generator', () => {
  it('regenerates the checked-in commit and manifest byte for byte from the pinned object', async () => {
    const generator = await import(
      new URL('../scripts/storage-fault-replay-delta-fixture.mjs', import.meta.url).href
    );
    const built = generator.buildStorageFaultReplayFixture(
      readFileSync(generator.DATA_OBJECT_FILE),
    ) as { commitText: string; manifestText: string };
    const fixtureDir = resolve(import.meta.dirname, '../public/fixtures/storage-fault-replay');

    expect(built.commitText).toBe(
      readFileSync(resolve(fixtureDir, '_delta_log/00000000000000000000.json'), 'utf8'),
    );
    expect(built.manifestText).toBe(
      readFileSync(resolve(fixtureDir, 'delta-log-manifest.json'), 'utf8'),
    );
  });

  it('refuses a data object whose bytes do not match the pin', async () => {
    const generator = await import(
      new URL('../scripts/storage-fault-replay-delta-fixture.mjs', import.meta.url).href
    );
    const wrong = Buffer.alloc(generator.DATA_OBJECT_BYTES, 1);

    expect(() => generator.buildStorageFaultReplayFixture(wrong)).toThrow(/sha256 .* expected/);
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
  const ci = readFileSync(
    resolve(import.meta.dirname, '../../../.github/workflows/ci.yml'),
    'utf8',
  );
  const job = ci.slice(
    ci.indexOf('  browser-external-memory-artifact:'),
    ci.indexOf('  browser-datafusion-wasm-size:'),
  );

  it('runs the replay in the artifact job after the build and before the 10-run qualification', () => {
    const build = job.indexOf('run: npm run build\n');
    const replay = job.indexOf('run: npm run test:browser:storage-fault-replay');
    const qualification = job.indexOf('run: npm run test:browser:external-memory:qualification');

    expect(build).toBeGreaterThanOrEqual(0);
    expect(replay).toBeGreaterThan(build);
    expect(qualification).toBeGreaterThan(replay);
  });

  it('gives the replay a step id and uploads its evidence only when the step executed', () => {
    const replayStep = job.slice(
      job.indexOf('      - name: Replay storage faults'),
      job.indexOf('      - name: Upload storage fault replay evidence'),
    );
    expect(replayStep).toContain('id: storage-fault-replay');
    const upload = job.slice(
      job.indexOf('      - name: Upload storage fault replay evidence'),
      job.indexOf('      - name: Run the ten-spill memory qualification'),
    );
    expect(upload).toContain("steps.storage-fault-replay.outcome == 'success'");
    expect(upload).toContain("steps.storage-fault-replay.outcome == 'failure'");
    expect(upload).toContain('path: apps/axon-web/test-results-storage-fault-replay');
  });

  it('invokes the lockfile-installed Playwright CLI and checks its version first', () => {
    const scripts = JSON.parse(
      readFileSync(resolve(import.meta.dirname, '../package.json'), 'utf8'),
    ) as {
      scripts: Record<string, string>;
    };
    expect(scripts.scripts['test:browser:storage-fault-replay']).toBe(
      'npx --no-install playwright --version && npx --no-install playwright test --config=playwright.storage-fault-replay.config.ts',
    );
  });
});

describe('runGatedSteps', () => {
  it('samples a request that arrives while the snapshot is being answered, and reaches completion', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('fresh', 'hold');
    controller.expectQuery('q');
    // The simulated query issues its next range read from inside each release, and completes after the
    // third read is answered. That is the arrival-during-release shape that a stale watermark misses.
    let issued = 0;
    const issue = async (): Promise<void> => {
      issued += 1;
      const start = issued * 10;
      const route = mockRoute(`bytes=${start}-${start + 9}`, OBJECT_PATH, async () => {
        if (issued < 3) await issue();
        else controller.markQueryDone('q');
      });
      await controller.handle(asRoute(route));
    };
    await issue();

    const result = await runGatedSteps(controller, {
      startWatermark: 0,
      stallTimeoutMs: 1_000,
      sample: async () => ({ bytes: 0 }),
      onSample: () => undefined,
      stopWhen: () => false,
    });

    expect(result.stopped).toBe('done');
    // One sample per arrival (three reads), then the completion sample.
    expect(result.samples).toHaveLength(4);
    expect(controller.heldCount()).toBe(0);
  });

  it('starts from the phase watermark, so arrivals from an earlier phase do not trigger a sample', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    await controller.handle(asRoute(mockRoute('bytes=0-9')));
    await controller.releaseParkedSnapshot();

    controller.beginPhase('fresh', 'hold');
    const sample = vi.fn(async () => ({ bytes: 0 }));
    await expect(
      runGatedSteps(controller, {
        startWatermark: controller.arrivalCount(),
        stallTimeoutMs: 20,
        sample,
        onSample: () => undefined,
        stopWhen: () => false,
      }),
    ).rejects.toThrow(/timed out after 20ms/);
    expect(sample).not.toHaveBeenCalled();
  });
});
