import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { mkdir, writeFile } from 'node:fs/promises';
import { expect, test, type Browser, type Page } from '@playwright/test';
import {
  RangeScheduleController,
  canonicalRequestsByPhase,
  expectedSpillForcingRows,
  type PhaseStats,
  type ScheduleEvent,
} from './support/range-fault-schedule.ts';

// Deterministic storage fault replay on the shipping query worker, in real Chromium with real OPFS.
//
// One repetition, in a fresh browser context:
//   1. fault: a short range response at request attempt 1 fails the query with a typed error and
//      leaves no spill behind;
//   2. interrupt: every range request is parked. The replay releases one request at a time and
//      probes OPFS at each arrival. Once a spill file holds bytes, the page-side client is
//      terminated and the page reloads on the same origin with OPFS retained;
//   3. fresh: a new worker reopens the same pinned object and runs the same query without faults.
//
// The whole repetition runs twice. The ordered event trace, the request stats and the fresh spill
// accounting must match across the two runs.

const FIXTURE_DIR = new URL('../public/fixtures/prod-like/page-index-ab/', import.meta.url);
// Matches outputDir in playwright.storage-fault-replay.config.ts; the CI artifact step uploads it.
const EVIDENCE_DIR = new URL('../test-results-storage-fault-replay/', import.meta.url);
const PINNED_OBJECT_SHA256 = '27c03fe1530ad0de3da608192d3a7742ad0c07884e9176daec98ec098ec66a2e';
const FIXTURE_ROUTE = /\/fixtures\/prod-like\/page-index-ab\/event-id\.parquet$/;
const UNION_SEGMENTS = 16;
const MEMORY_PROFILE_MIB = '64';
const FAULT_ATTEMPT = 1;
// Failure guard only: a healthy step ends on an event (an arrival or completion), never on time.
const STEP_STALL_TIMEOUT_MS = 120_000;

async function withWatchdog<T>(work: Promise<T>, ms: number, message: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(message)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}
const SPILL_FORCING_SQL = `SELECT
  event_id % 500 AS group_id,
  SUM(quantity_sum) AS quantity_sum,
  SUM(score_sum) AS score_sum,
  COUNT(*) AS row_count,
  MIN(event_id) AS min_event_id,
  MAX(event_id) AS max_event_id,
  SUM(event_id) AS event_id_sum
FROM (
  SELECT
    MIN(expanded_event_id) AS event_id,
    SUM(expanded_event_id) AS quantity_sum,
    SUM(expanded_event_id * 2) AS score_sum
  FROM (
    SELECT event_id + segment * 65536 AS expanded_event_id
    FROM spill_forcing_events
  ) AS expanded
  GROUP BY (expanded_event_id * 17) % 1048583
) AS grouped
GROUP BY event_id % 500
ORDER BY group_id`;

const manifest = JSON.parse(readFileSync(new URL('manifest.json', FIXTURE_DIR), 'utf8')) as {
  url_path: string;
  size_bytes: number;
  row_count: number;
};
const pinnedObject = readFileSync(new URL('event-id.parquet', FIXTURE_DIR));

type SpillMetrics = {
  bytes_written: number | null;
  bytes_read: number | null;
  files_created: number | null;
  active_files: number | null;
  cleanup_count: number | null;
  peak_reservation_bytes: number | null;
  working_set_limit_bytes: number | null;
};

type QueryOutcome =
  | {
      status: 'completed';
      columns: string[];
      rows: string[][];
      row_count: number | null;
      spill: SpillMetrics;
    }
  | { status: 'failed'; name: string; message: string; code: string | null };

type SpillProbe = { files: number; bytes: number };

type ReplayEvidence = {
  events: ScheduleEvent[];
  stats: Record<string, PhaseStats>;
  faulted: QueryOutcome;
  interrupted: QueryOutcome;
  fresh: Extract<QueryOutcome, { status: 'completed' }>;
  freshSpillAfter: SpillProbe;
};

// Page-side globals the replay reads and writes. Set by the functions below, never by product code.
interface FaultReplayGlobals {
  __axonStorageFaultClient?: {
    terminate(): void;
    query(name: string, sql: string, options: Record<string, unknown>): Promise<unknown>;
  };
  __axonStorageFaultPromise?: Promise<QueryOutcome>;
  __axonStorageFaultTerminated?: boolean;
  __axonStorageFaultQueryDone?: (requestId: string) => unknown;
}

async function openStoredClient(page: Page, label: string): Promise<void> {
  await page.evaluate(
    async (input) => {
      const globals = window as unknown as FaultReplayGlobals;
      const sdk = await import(new URL('/src/axon-browser-sdk.ts', location.href).href);
      const workerUrl = new URL('/src/sandbox-query-worker.ts', location.href);
      workerUrl.searchParams.set('datafusion_memory_profile_mib', input.memoryProfileMiB);
      globals.__axonStorageFaultTerminated = false;
      const client = sdk.createAxonBrowserClient({
        worker: new Worker(workerUrl, { type: 'module', name: `storage-fault-${input.label}` }),
      });
      await client.openParquetDataset(
        'spill_forcing_events',
        {
          table_uri: new URL('/fixtures/prod-like/page-index-ab', location.href).href,
          partition_column_types: { segment: 'int64' },
          browser_compatibility: { capabilities: {} },
          required_capabilities: { capabilities: {} },
          files: Array.from({ length: input.unionSegments }, (_, segment) => ({
            path: `segment=${segment}/event-id.parquet`,
            url: new URL(input.urlPath, location.href).href,
            size_bytes: input.sizeBytes,
            partition_values: { segment: String(segment) },
          })),
        },
        { requestId: `open-${input.label}` },
      );
      globals.__axonStorageFaultClient = client;
    },
    {
      label,
      memoryProfileMiB: MEMORY_PROFILE_MIB,
      unionSegments: UNION_SEGMENTS,
      urlPath: manifest.url_path,
      sizeBytes: manifest.size_bytes,
    },
  );
}

// Starts the query without awaiting it, so the Node side can drive storage between page steps.
// The request id is the only key the completion hook carries back to the schedule controller.
async function startStoredQuery(
  page: Page,
  controller: RangeScheduleController,
  label: string,
): Promise<void> {
  const requestId = `query-${label}`;
  controller.expectQuery(requestId);
  await page.evaluate(
    (input) => {
      const globals = window as unknown as FaultReplayGlobals;
      const client = globals.__axonStorageFaultClient;
      if (client === undefined) throw new Error('no stored client to query');
      globals.__axonStorageFaultPromise = client
        .query('spill_forcing_events', input.sql, {
          requestId: input.requestId,
          preferredTarget: 'browser_wasm',
          delivery: 'chunked_buffers',
          queryOptions: { collect_metrics: true, result_page: { limit: 501, offset: 0 } },
        })
        .then(
          (value) => {
            if (globals.__axonStorageFaultTerminated !== true) {
              void globals.__axonStorageFaultQueryDone?.(input.requestId);
            }
            const result = value as {
              preview?: { columns: string[]; rows: unknown[][]; row_count?: unknown };
              response: { metrics: Record<string, unknown> };
            };
            const metrics = result.response.metrics;
            const metric = (key: string): number | null =>
              typeof metrics[key] === 'number' ? (metrics[key] as number) : null;
            return {
              status: 'completed' as const,
              columns: result.preview?.columns ?? [],
              rows: (result.preview?.rows ?? []).map((row) => row.map((cell) => String(cell))),
              row_count:
                typeof result.preview?.row_count === 'number' ? result.preview.row_count : null,
              spill: {
                bytes_written: metric('spill_bytes_written'),
                bytes_read: metric('spill_bytes_read'),
                files_created: metric('spill_files_created'),
                active_files: metric('spill_active_files'),
                cleanup_count: metric('spill_cleanup_count'),
                peak_reservation_bytes: metric('spill_peak_reservation_bytes'),
                working_set_limit_bytes: metric('spill_working_set_limit_bytes'),
              },
            };
          },
          (error: unknown) => {
            if (globals.__axonStorageFaultTerminated !== true) {
              void globals.__axonStorageFaultQueryDone?.(input.requestId);
            }
            const failure = error as {
              name?: string;
              message?: string;
              queryError?: { code?: string };
            };
            return {
              status: 'failed' as const,
              name: failure.name ?? 'Error',
              message: failure.message ?? String(error),
              code: failure.queryError?.code ?? null,
            };
          },
        );
    },
    { requestId, sql: SPILL_FORCING_SQL },
  );
}

async function awaitStoredQuery(page: Page): Promise<QueryOutcome> {
  return page.evaluate(async () => {
    const globals = window as unknown as FaultReplayGlobals;
    if (globals.__axonStorageFaultPromise === undefined) throw new Error('no stored query');
    return globals.__axonStorageFaultPromise;
  });
}

async function terminateStoredClient(page: Page): Promise<void> {
  await page.evaluate(async () => {
    const globals = window as unknown as FaultReplayGlobals;
    globals.__axonStorageFaultTerminated = true;
    globals.__axonStorageFaultClient?.terminate();
    await globals.__axonStorageFaultPromise;
  });
}

// Reads the scratch spill files under the OPFS namespace root. Probe directories are excluded.
async function probeSpill(page: Page): Promise<SpillProbe> {
  return page.evaluate(async () => {
    type Entries = {
      entries(): AsyncIterable<[string, { kind: string; getFile?: () => Promise<File> }]>;
    };
    let files = 0;
    let bytes = 0;
    try {
      const root = await navigator.storage.getDirectory();
      const axon = await root.getDirectoryHandle('axon-spill');
      const versions = await axon.getDirectoryHandle('v1');
      for await (const [namespace, handle] of (versions as unknown as Entries).entries()) {
        if (handle.kind !== 'directory' || namespace.startsWith('probe-')) continue;
        for await (const [name, entry] of (handle as unknown as Entries).entries()) {
          if (entry.kind !== 'file' || !name.startsWith('spill-') || entry.getFile === undefined) {
            continue;
          }
          files += 1;
          bytes += (await entry.getFile()).size;
        }
      }
    } catch (error) {
      if (!(error instanceof DOMException && error.name === 'NotFoundError')) throw error;
    }
    return { files, bytes };
  });
}

async function runReplay(
  browser: Browser,
  baseURL: string,
  label: string,
): Promise<ReplayEvidence> {
  const context = await browser.newContext({ baseURL, ignoreHTTPSErrors: true });
  const page = await context.newPage();
  try {
    const controller = new RangeScheduleController(pinnedObject);
    await page.route(FIXTURE_ROUTE, (route) => controller.handle(route));
    await page.exposeFunction('__axonStorageFaultQueryDone', (requestId: string) =>
      controller.markQueryDone(requestId),
    );
    await page.goto('/');

    // 1. Short range response at a named attempt: a typed failure, no partial spill left behind.
    controller.beginPhase('fault-open', 'pass');
    await openStoredClient(page, `${label}-fault`);
    controller.beginPhase('fault', 'short_read', FAULT_ATTEMPT);
    await startStoredQuery(page, controller, `${label}-fault`);
    const faulted = await awaitStoredQuery(page);
    await terminateStoredClient(page);
    expect(faulted).toMatchObject({ status: 'failed' });
    await expect.poll(() => probeSpill(page)).toEqual({ files: 0, bytes: 0 });

    // 2. Park every range request and terminate while a spill file holds bytes.
    controller.beginPhase('interrupt-open', 'pass');
    await openStoredClient(page, `${label}-interrupt`);
    controller.beginPhase('interrupt', 'hold');
    await startStoredQuery(page, controller, `${label}-interrupt`);
    // Each step waits for a request parked after the last quiescent point, probes OPFS, and then
    // answers the parked batch. The query is blocked on that batch whenever the probe runs.
    let quiescentAfter = 0;
    for (;;) {
      const step = await withWatchdog(
        controller.waitForArrivalAfter(quiescentAfter),
        STEP_STALL_TIMEOUT_MS,
        'interrupted query stalled with no storage request and no completion',
      );
      if (step === 'done') {
        throw new Error('interrupted query finished before an OPFS spill write was observed');
      }
      const probe = await probeSpill(page);
      controller.recordSpillProbe(probe.files, probe.bytes);
      if (probe.bytes > 0) break;
      await controller.releaseAll();
      quiescentAfter = controller.arrivalCount();
    }
    // Interruption happens while a spill write is active: bytes are on disk in an open spill file,
    // and the query is still blocked on parked storage requests.
    expect(controller.heldCount()).toBeGreaterThan(0);
    expect(
      controller
        .snapshotEvents()
        .filter((event) => event.event === 'spill_probe')
        .at(-1),
    ).toMatchObject({ spill_files: expect.any(Number), spill_bytes: expect.any(Number) });
    expect(
      controller
        .snapshotEvents()
        .filter((event) => event.event === 'spill_probe')
        .at(-1)?.spill_bytes,
    ).toBeGreaterThan(0);
    controller.recordTerminate();
    await terminateStoredClient(page);
    const interrupted = await awaitStoredQuery(page);
    await controller.abandonHeld();
    await page.reload();
    controller.recordReload();

    // 3. Reopen on the same origin with OPFS retained and run the same query fault-free.
    controller.beginPhase('fresh-open', 'pass');
    await openStoredClient(page, `${label}-fresh`);
    controller.beginPhase('fresh', 'pass');
    await startStoredQuery(page, controller, `${label}-fresh`);
    const fresh = await awaitStoredQuery(page);
    const freshSpillAfter = await probeSpill(page);
    controller.recordSpillProbe(freshSpillAfter.files, freshSpillAfter.bytes);
    await terminateStoredClient(page);

    expect(interrupted).toMatchObject({
      status: 'failed',
      message: expect.stringContaining('client was terminated'),
    });
    expect(fresh.status).toBe('completed');
    if (fresh.status !== 'completed') throw new Error('fresh query did not complete');
    expect(fresh.columns).toEqual([
      'group_id',
      'quantity_sum',
      'score_sum',
      'row_count',
      'min_event_id',
      'max_event_id',
      'event_id_sum',
    ]);
    expect(fresh.rows).toEqual(expectedSpillForcingRows(manifest.row_count, UNION_SEGMENTS));
    expect(fresh.row_count).toBe(500);
    expect(fresh.spill.bytes_written).toBeGreaterThan(0);
    expect(fresh.spill.bytes_read).toBe(fresh.spill.bytes_written);
    expect(fresh.spill.active_files).toBe(0);

    return {
      events: controller.snapshotEvents(),
      stats: controller.stats(),
      faulted,
      interrupted,
      fresh,
      freshSpillAfter,
    };
  } finally {
    await context.close();
  }
}

test('a short range read fails typed, and termination during an OPFS spill replays to the same fresh rows twice', async ({
  browser,
  baseURL,
}, testInfo) => {
  test.setTimeout(10 * 60_000);
  if (typeof baseURL !== 'string') throw new Error('Playwright baseURL is required');
  expect(createHash('sha256').update(pinnedObject).digest('hex')).toBe(PINNED_OBJECT_SHA256);
  expect(pinnedObject.byteLength).toBe(manifest.size_bytes);
  expect(manifest.row_count).toBe(65_536);

  const first = await runReplay(browser, baseURL, 'run-1');
  const second = await runReplay(browser, baseURL, 'run-2');

  // The short read is typed: the wasm object store refuses a body shorter than its Content-Range.
  expect(first.faulted).toMatchObject({ status: 'failed' });
  expect(first.faulted).toHaveProperty(
    'message',
    expect.stringMatching(/returned \d+ bytes, but Content-Range declared \d+/),
  );
  // Evidence is attached before the cross-run comparisons, so a failing comparison still leaves
  // the ordered traces behind for inspection.
  const orderedTraceMatches = JSON.stringify(second.events) === JSON.stringify(first.events);
  // One summary line per run in the CI step log, so the counts survive even without the artifact.
  for (const [index, run] of [first, second].entries()) {
    // Only interrupt-phase probes describe the termination; the fresh phase probes after completion.
    const probes = run.events.filter(
      (event) => event.phase === 'interrupt' && event.event === 'spill_probe',
    );
    const termination = probes.at(-1);
    console.log(
      `storage-fault-replay run-${index + 1}: ${JSON.stringify({
        interrupt_probes: probes.length,
        spill_bytes_at_termination: termination?.spill_bytes,
        spill_files_at_termination: termination?.spill_files,
        held_at_termination: termination?.held,
        interrupt_requests: run.stats.interrupt?.requests,
        interrupt_high_water_held: run.stats.interrupt?.high_water_held,
        fresh_requests: run.stats.fresh?.requests,
        fresh_spill_bytes_written: run.fresh.spill.bytes_written,
        fresh_spill_bytes_read: run.fresh.spill.bytes_read,
        spill_files_after_fresh: run.freshSpillAfter.files,
        spill_bytes_after_fresh: run.freshSpillAfter.bytes,
        fault_message: run.faulted.status === 'failed' ? run.faulted.message : null,
        ordered_trace_matches: orderedTraceMatches,
      })}`,
    );
  }
  // Written directly rather than through testInfo.attach: the CI artifact step reads this path.
  const evidence = JSON.stringify(
    {
      pinned_object_sha256: PINNED_OBJECT_SHA256,
      fixture_revision: 'local-page-index-ab-v1',
      union_segments: UNION_SEGMENTS,
      memory_profile_mib: Number(MEMORY_PROFILE_MIB),
      fault_attempt: FAULT_ATTEMPT,
      ordered_trace_matches: orderedTraceMatches,
      runs: [first, second],
    },
    null,
    2,
  );
  await mkdir(EVIDENCE_DIR, { recursive: true });
  await writeFile(new URL('storage-fault-replay-evidence.json', EVIDENCE_DIR), `${evidence}\n`);
  await testInfo.attach('storage-fault-replay-evidence', {
    body: evidence,
    contentType: 'application/json',
  });

  // Phase-level request multisets, faults and retries must repeat exactly. The interrupt phase is
  // excluded: where it terminates depends on how the parked batch interleaves with the spill
  // writes. Its own invariants (a spill byte observed, requests still parked) are asserted per run.
  expect(canonicalRequestsByPhase(second.events, ['interrupt'])).toEqual(
    canonicalRequestsByPhase(first.events, ['interrupt']),
  );
  expect(second.stats.fresh).toEqual(first.stats.fresh);
  expect(second.fresh.rows).toEqual(first.fresh.rows);
  expect(second.fresh.spill).toEqual(first.fresh.spill);
});
