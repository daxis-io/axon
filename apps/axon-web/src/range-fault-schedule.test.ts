import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import type { Route } from '@playwright/test';
import { describe, expect, it, vi } from 'vitest';
import {
  assertPinnedSnapshotVersion,
  descriptorFromDeltaCommit,
  parseDeltaCommit,
  snapshotIdentity,
  verifyPinnedBytes,
} from '../tests/support/delta-log-descriptor.ts';
import {
  RangeScheduleController,
  canonicalRequestsByPhase,
  expectedSpillForcingRows,
  forbiddenSpillViolations,
  parseSingleRange,
  positiveFreshWrites,
  runGatedSteps,
  settleTeardown,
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

    expect(await controller.releaseParkedSnapshot(1_000)).toBe(2);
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

    await controller.releaseParkedSnapshot(1_000);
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
    const abandonEvents = controller
      .snapshotEvents()
      .filter((event) => event.event.startsWith('abandon'));
    expect(abandonEvents).toEqual([
      expect.objectContaining({
        event: 'abandon',
        attempt: 1,
        object: OBJECT_PATH,
        range: 'bytes=0-9',
      }),
      expect.objectContaining({
        event: 'abandon',
        attempt: 2,
        object: OBJECT_PATH,
        range: 'bytes=0-9',
        occurrence: 2,
      }),
    ]);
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
    expect(upload).toContain('if-no-files-found: error');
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
      releaseTimeoutMs: 1_000,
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
    await controller.releaseParkedSnapshot(1_000);

    controller.beginPhase('fresh', 'hold');
    const sample = vi.fn(async () => ({ bytes: 0 }));
    await expect(
      runGatedSteps(controller, {
        startWatermark: controller.arrivalCount(),
        stallTimeoutMs: 20,
        releaseTimeoutMs: 1_000,
        sample,
        onSample: () => undefined,
        stopWhen: () => false,
      }),
    ).rejects.toThrow(/timed out after 20ms/);
    expect(sample).not.toHaveBeenCalled();
  });
});

describe('pinned snapshot version and raw-byte pins', () => {
  it('refuses an omitted, non-integer or mismatched version, and accepts the pinned one', () => {
    expect(() => assertPinnedSnapshotVersion(undefined, 0)).toThrow(/snapshot version is required/);
    expect(() => assertPinnedSnapshotVersion(null, 0)).toThrow(/snapshot version is required/);
    expect(() => assertPinnedSnapshotVersion('0', 0)).toThrow(/must be an integer/);
    expect(() => assertPinnedSnapshotVersion(1, 0)).toThrow(
      /snapshot_version_not_found: requested 1, pinned 0/,
    );
    expect(() => assertPinnedSnapshotVersion(0, 0)).not.toThrow();
  });

  it('refuses an omitted version when resolving the descriptor from the pinned commit', () => {
    const commit = readFileSync(
      resolve(
        import.meta.dirname,
        '../public/fixtures/storage-fault-replay/_delta_log/00000000000000000000.json',
      ),
      'utf8',
    );
    const base = {
      tableUri: 'https://127.0.0.1:5180/fixtures/storage-fault-replay/',
      objectUrl: 'https://127.0.0.1:5180/fixtures/prod-like/page-index-ab/event-id.parquet',
      objectSizeBytes: PINS.dataObjectBytes,
      logVersion: 0,
      commitText: commit,
      partitionColumnTypes: { segment: 'int64' as const },
    };
    expect(() =>
      descriptorFromDeltaCommit({ ...base, requestedVersion: undefined as unknown as number }),
    ).toThrow(/snapshot version is required/);
    expect(() => descriptorFromDeltaCommit({ ...base, requestedVersion: 2 })).toThrow(
      /requested 2, pinned 0/,
    );
  });

  it('hashes the raw fetched bytes, so a byte order mark that decoding drops is still covered by the pin', async () => {
    const text = '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}\n';
    const raw = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from(text, 'utf8')]);
    const rawSha = createHash('sha256').update(raw).digest('hex');
    const decodedSha = createHash('sha256').update(Buffer.from(text, 'utf8')).digest('hex');
    const arrayBuffer = raw.buffer.slice(raw.byteOffset, raw.byteOffset + raw.byteLength);

    await expect(verifyPinnedBytes(arrayBuffer, rawSha)).resolves.toBe(text);
    // Re-encoding the decoded text would hash differently; the pin does not accept that.
    await expect(verifyPinnedBytes(arrayBuffer, decodedSha)).rejects.toThrow(
      /does not match the pin/,
    );
  });
});

describe('positive fresh writes', () => {
  const stale = { namespace: 'ns-old', file: 'spill-1', size: 8572128, last_modified: 100 };
  const fresh = { namespace: 'ns-fresh', file: 'spill-1', size: 4096, last_modified: 200 };

  it('counts no positive write for a stale file that reappears when the baseline omitted its namespace', () => {
    // The baseline was partial: it did not list the forbidden namespace. The stale file reappears during
    // the fresh run and must not be counted as fresh-spill evidence.
    expect(
      positiveFreshWrites({
        baseline: [],
        forbidden: [stale],
        observed: [{ label: 'fresh sample 1', identities: [stale] }],
      }),
    ).toEqual([]);
  });

  it('counts no positive write when a reappearing forbidden namespace holds a different file name', () => {
    const newFileInForbidden = { ...stale, file: 'spill-7' };
    expect(
      positiveFreshWrites({
        baseline: [],
        forbidden: [stale],
        observed: [{ label: 'fresh sample 2', identities: [newFileInForbidden] }],
      }),
    ).toEqual([]);
  });

  it('counts a distinct namespace that was not in the baseline or the forbidden set', () => {
    expect(
      positiveFreshWrites({
        baseline: [],
        forbidden: [stale],
        observed: [
          { label: 'fresh sample 1', identities: [stale] },
          { label: 'fresh sample 2', identities: [fresh] },
        ],
      }),
    ).toEqual([fresh]);
  });
});

describe('forbiddenSpillViolations', () => {
  const stale = { namespace: 'ns-old', file: 'spill-1', size: 8572128, last_modified: 100 };
  const other = { namespace: 'ns-fresh', file: 'spill-1', size: 1024, last_modified: 200 };

  it('allows a stale file to disappear, and a stale file that remains unchanged', () => {
    expect(
      forbiddenSpillViolations({
        forbidden: [stale],
        observed: [
          { label: 'fresh sample 1', identities: [other] },
          { label: 'fresh terminal probe', identities: [] },
        ],
      }),
    ).toEqual([]);
    expect(
      forbiddenSpillViolations({
        forbidden: [stale],
        observed: [{ label: 'fresh terminal probe', identities: [stale] }],
      }),
    ).toEqual([]);
  });

  it('flags a new file that appears in a forbidden namespace, including after the stale file disappeared', () => {
    const newFile = { namespace: 'ns-old', file: 'spill-2', size: 4096, last_modified: 300 };
    expect(
      forbiddenSpillViolations({
        forbidden: [stale],
        observed: [{ label: 'fresh sample 2', identities: [newFile] }],
      }),
    ).toEqual(['fresh sample 2: new spill file spill-2 appeared in a forbidden namespace']);
  });

  it('keeps a file forbidden after the post-termination probe drops it, so reuse is still caught', () => {
    // The termination probe saw the stale file; the post-termination probe no longer lists it. A later
    // fresh observation that reuses the same namespace and file name with a new mtime must be flagged.
    const reused = { ...stale, last_modified: 999 };
    expect(
      forbiddenSpillViolations({
        forbidden: [stale],
        observed: [{ label: 'fresh terminal probe', identities: [reused] }],
      }),
    ).toEqual([
      'fresh terminal probe: spill file spill-1 in a forbidden namespace changed (size 8572128 -> 8572128, lastModified 100 -> 999)',
    ]);
  });

  it('compares against the latest forbidden stamp for a file seen twice', () => {
    const grownAfterTermination = { ...stale, size: 9000000 };
    expect(
      forbiddenSpillViolations({
        forbidden: [stale, grownAfterTermination],
        observed: [{ label: 'fresh terminal probe', identities: [grownAfterTermination] }],
      }),
    ).toEqual([]);
    expect(
      forbiddenSpillViolations({
        forbidden: [stale, grownAfterTermination],
        observed: [{ label: 'fresh terminal probe', identities: [stale] }],
      }),
    ).toHaveLength(1);
  });
});

describe('bounded continuation and teardown', () => {
  it('records the timed-out route identity and rethrows when a parked continuation never settles', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    const stuck = mockRoute('bytes=10-19', OBJECT_PATH, () => new Promise<void>(() => undefined));
    await controller.handle(asRoute(stuck));

    await expect(controller.releaseParkedSnapshot(20)).rejects.toThrow(
      /continuing parked request 1 .* exceeded 20ms/,
    );
    expect(controller.snapshotEvents().at(-1)).toMatchObject({
      event: 'release_failed',
      attempt: 1,
      object: OBJECT_PATH,
      range: 'bytes=10-19',
      occurrence: 1,
      held: 0,
    });
    // The snapshot is still fixed: nothing parked after it was released, and the watermark is unchanged.
    expect(controller.heldCount()).toBe(0);
  });

  it('records a fulfilled, a rejected and a stalled abort per route, and never throws', async () => {
    const controller = new RangeScheduleController(OBJECT);
    controller.beginPhase('interrupt', 'hold');
    const fulfilled = mockRoute('bytes=0-9');
    const rejected = mockRoute('bytes=10-19');
    const stalled = mockRoute('bytes=20-29');
    (rejected as unknown as { abort: () => Promise<void> }).abort = () =>
      Promise.reject(new Error('route already closed'));
    (stalled as unknown as { abort: () => Promise<void> }).abort = () =>
      new Promise<void>(() => undefined);
    for (const route of [fulfilled, rejected, stalled]) await controller.handle(asRoute(route));

    await expect(controller.abandonParked(20)).resolves.toBe(3);

    const events = controller.snapshotEvents().filter((event) => event.event.startsWith('abandon'));
    expect(events).toEqual([
      expect.objectContaining({ event: 'abandon', attempt: 1, range: 'bytes=0-9', occurrence: 1 }),
      expect.objectContaining({
        event: 'abandon_failed',
        attempt: 2,
        range: 'bytes=10-19',
        occurrence: 1,
        detail: 'rejected: route already closed',
      }),
      expect.objectContaining({
        event: 'abandon_failed',
        attempt: 3,
        range: 'bytes=20-29',
        occurrence: 1,
        detail: expect.stringMatching(/^stalled: aborting parked request 3 exceeded 20ms$/),
      }),
    ]);
    expect(controller.heldCount()).toBe(0);
  });

  it('settles a teardown without throwing, whether it succeeds, rejects, throws synchronously, or never settles', async () => {
    await expect(settleTeardown('ok step', async () => undefined, 50)).resolves.toBeUndefined();
    await expect(
      settleTeardown(
        'reject step',
        async () => {
          throw new Error('boom');
        },
        50,
      ),
    ).resolves.toBe('boom');
    await expect(
      settleTeardown(
        'sync step',
        () => {
          throw new Error('sync boom');
        },
        50,
      ),
    ).resolves.toBe('sync boom');
    await expect(
      settleTeardown('close browser context', () => new Promise(() => undefined), 20),
    ).resolves.toBe('close browser context exceeded 20ms');
  });
});
