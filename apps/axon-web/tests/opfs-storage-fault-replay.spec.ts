import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { mkdir, writeFile } from 'node:fs/promises';
import { expect, test, type Browser, type Page } from '@playwright/test';
import type {
  BrowserSnapshotResolver,
  BrowserWorkerExternalMemoryMetrics,
  QueryError,
} from '../src/axon-browser-sdk.ts';
import { QUOTA_SAMPLE_PATH, type QuotaBoundary } from './support/opfs-quota-fault.ts';
import { STORAGE_FAULT_REPLAY_PINS as PINS } from './support/storage-fault-replay-pins.ts';
import {
  RangeScheduleController,
  canonicalRequestsByPhase,
  expectedSpillForcingRows,
  forbiddenSpillViolations,
  positiveFreshWrites,
  runGatedSteps,
  settleTeardown,
  withDeadline,
  type PhaseStats,
  type ScheduleEvent,
} from './support/range-fault-schedule.ts';

// Deterministic storage fault replay on the shipping browser query worker, in real Chromium with real
// OPFS. The table is the pinned Delta snapshot in tests/support/storage-fault-replay-pins.ts, opened
// through the SDK's openDeltaLocation(cors_http_table) path, with the dev-server sources of the
// shipping coordinator and child worker. Scope: the replay does not exercise browser-side Delta log
// replay (the SDK requires a caller resolver on main). The test resolver builds the descriptor from the
// pinned commit, and the snapshot version and identity are pinned and checked. Built-asset coverage is
// the production-bundle lane, not this one.
//
// One repetition, in a fresh browser context:
//   1. fault: the first query-time read of the object's data range (bytes=4-3311) is answered short.
//      The query fails with object_store_protocol and leaves no spill behind. Opening the snapshot
//      reads the footers during bootstrap, so the open is outside the fault phase.
//   2. interrupt: every range request is parked. Each step waits for a request parked after the last
//      quiescent point, probes OPFS spill files, and releases only the parked snapshot. When a spill
//      file holds bytes, the client is terminated while requests are still parked, and the page
//      reloads on the same origin.
//   3. fresh: a new worker reopens the same snapshot and runs the same query under the same gating.
//      Its spill writes must land in namespaces that did not exist before it started, and the
//      interrupted spill file must not change.
//
// Scope of the OPFS claim: the page observes spill files by name, size and lastModified. It does not
// observe sync access handles or writer finalization, so the claim is that bytes were observed in a
// spill file while the query was pending, not that a write was live.

const PUBLIC_DIR = new URL('../public/', import.meta.url);
// Matches outputDir in playwright.storage-fault-replay.config.ts; the CI evidence step uploads it.
const EVIDENCE_DIR = new URL('../test-results-storage-fault-replay/', import.meta.url);
const DATA_ROUTE = /\/fixtures\/prod-like\/page-index-ab\/event-id\.parquet$/;

// Each wait and each cleanup is bounded. A healthy step ends on an event (an arrival, a completion, or
// a settled page call), never on time. The timeouts are failure guards.
const STEP_STALL_TIMEOUT_MS = 120_000;
const OPEN_TIMEOUT_MS = 120_000;
const QUERY_OUTCOME_TIMEOUT_MS = 240_000;
const PROBE_TIMEOUT_MS = 30_000;
// Step deadlines, distinct from Playwright's outer test timeout: a parked continuation or a context close
// that never settles fails here, with the route identity recorded, instead of consuming the test budget.
const ROUTE_CONTINUE_TIMEOUT_MS = 30_000;
const CONTEXT_CLOSE_TIMEOUT_MS = 30_000;
const TERMINATE_TIMEOUT_MS = 30_000;
const ABANDON_TIMEOUT_MS = 10_000;
const RELOAD_TIMEOUT_MS = 60_000;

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

const EXPECTED_FAULT_SIGNATURE =
  [
    `object=${PINS.dataObjectUrlPath}`,
    `range=${PINS.faultRange}`,
    `occurrence=${PINS.faultOccurrence}`,
    `requested=${PINS.faultRequestedBytes}`,
    `declared=${PINS.faultRequestedBytes}`,
    `delivered=${PINS.faultDeliveredBytes}`,
  ].join('|') + `|code=${PINS.faultCode}`;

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
  | {
      status: 'failed';
      name: string;
      message: string;
      code: string | null;
      query_error: QueryError | null;
      spill: BrowserWorkerExternalMemoryMetrics | null;
    };

type SpillIdentity = { namespace: string; file: string; size: number; last_modified: number };
type SpillProbe = {
  files: number;
  bytes: number;
  namespaces: string[];
  identities: SpillIdentity[];
};

type OpenEvidence = {
  source_kind: string;
  resolution_mode: string;
  table_uri: string;
  resolved_snapshot_version: number;
  manifest_sha256: string;
  log_sha256: string;
  identity_sha256: string;
  active_file_count: number;
};

type RunEvidence = {
  label: string;
  status: 'running' | 'passed' | 'failed' | 'teardown_failed';
  error?: string;
  opens: Partial<Record<'fault' | 'interrupt' | 'quota' | 'fresh', OpenEvidence>>;
  quota?: {
    injection: 'simulated_native_write_quota';
    boundaries: QuotaBoundary[];
    boundary_probe?: SpillProbe;
    sample_error?: string;
    post_failure_probe?: SpillProbe;
    outcome?: QueryOutcome;
  };
  fault?: { outcome: QueryOutcome; signature: string; stats: PhaseStats };
  interrupt?: {
    outcome: QueryOutcome;
    termination_probe: SpillProbe;
    post_termination_probe: SpillProbe;
    held_at_termination: number;
  };
  fresh?: {
    outcome: Extract<QueryOutcome, { status: 'completed' }>;
    baseline_namespaces: number;
    fresh_namespaces: number;
    interrupted_scratch: Array<{
      file: string;
      size: number;
      after: 'removed' | 'unchanged' | 'changed';
    }>;
    forbidden_violations: string[];
  };
  fresh_outcome?: QueryOutcome;
  teardown_error?: string;
  probes: Array<SpillProbe & { phase: string; held: number }>;
  events: ScheduleEvent[];
  stats: Record<string, PhaseStats>;
};

// Page-side globals the replay reads and writes. They are set only by the functions below.
interface FaultReplayGlobals {
  __axonStorageFaultClient?: {
    terminate(): void;
    query(name: string, sql: string, options: Record<string, unknown>): Promise<unknown>;
  };
  __axonStorageFaultPromise?: Promise<QueryOutcome>;
  __axonStorageFaultTerminated?: boolean;
  __axonStorageFaultSpill?: BrowserWorkerExternalMemoryMetrics;
  __axonStorageFaultQueryDone?: (requestId: string) => unknown;
}

const sha256Hex = (bytes: Uint8Array): string => createHash('sha256').update(bytes).digest('hex');

// Opens the pinned snapshot through the shipping SDK path. The resolver runs in the page: it fetches
// the pinned manifest and commit, verifies both SHA-256 pins, and builds the descriptor. Worker
// dev-server sources are the coverage here.
async function openDeltaStoredClient(page: Page, label: string): Promise<OpenEvidence> {
  return withDeadline(
    page.evaluate(
      async (input) => {
        const globals = window as unknown as FaultReplayGlobals;
        const sdk: typeof import('../src/axon-browser-sdk.ts') = await import(
          new URL('/src/axon-browser-sdk.ts', location.href).href
        );
        const delta = await import(
          new URL('/tests/support/delta-log-descriptor.ts', location.href).href
        );
        const pins = input.pins;
        const digestHex = async (text: string): Promise<string> => {
          const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text));
          return Array.from(new Uint8Array(digest), (byte) =>
            byte.toString(16).padStart(2, '0'),
          ).join('');
        };
        // The pin covers the raw bytes: the digest is taken from the fetched ArrayBuffer before decoding.
        const fetchPinned = async (path: string, expectedSha256: string): Promise<string> => {
          const response = await fetch(new URL(path, location.href), { cache: 'no-store' });
          if (!response.ok) throw new Error(`fixture ${path} returned HTTP ${response.status}`);
          return delta.verifyPinnedBytes(await response.arrayBuffer(), expectedSha256);
        };

        // A holder, not a `let`: TypeScript does not track assignments made inside the resolver.
        const captured: {
          resolved?: {
            manifest_sha256: string;
            log_sha256: string;
            identity_sha256: string;
            active_file_count: number;
          };
        } = {};
        // The resolver computes the snapshot identity itself and returns it; the Node side compares it
        // to the pin. The version is required: the pinned version is checked against what the SDK passes.
        const resolveBrowserSnapshot: BrowserSnapshotResolver = async (source, options) => {
          if (source.kind !== 'cors_http_table') throw new Error('expected the pinned HTTP table');
          delta.assertPinnedSnapshotVersion(options.snapshotVersion, pins.snapshotVersion);
          const manifestText = await fetchPinned(
            pins.deltaManifestUrlPath,
            pins.deltaManifestSha256,
          );
          const manifest = JSON.parse(manifestText) as {
            expected_version: number;
            partition_column_types: Record<string, string>;
            data_object: { url_path: string; size_bytes: number };
            log_object: { url_path: string; sha256: string };
          };
          if (manifest.log_object.sha256 !== pins.deltaLogSha256) {
            throw new Error('delta manifest does not name the pinned commit');
          }
          const logText = await fetchPinned(manifest.log_object.url_path, pins.deltaLogSha256);
          const descriptor = delta.descriptorFromDeltaCommit({
            tableUri: source.tableRootUrl,
            objectUrl: new URL(manifest.data_object.url_path, location.href).href,
            objectSizeBytes: manifest.data_object.size_bytes,
            requestedVersion: options.snapshotVersion as number,
            logVersion: manifest.expected_version,
            commitText: logText,
            partitionColumnTypes: manifest.partition_column_types,
          });
          const identity = delta.snapshotIdentity(descriptor, location.origin);
          captured.resolved = {
            manifest_sha256: pins.deltaManifestSha256,
            log_sha256: pins.deltaLogSha256,
            identity_sha256: await digestHex(JSON.stringify(identity)),
            active_file_count: descriptor.active_files.length,
          };
          return descriptor;
        };

        const workerUrl = new URL('/src/sandbox-query-worker.ts', location.href);
        workerUrl.searchParams.set('datafusion_memory_profile_mib', pins.memoryProfileMiB);
        globals.__axonStorageFaultTerminated = false;
        const client = sdk.createAxonBrowserClient({
          worker: new Worker(workerUrl, { type: 'module', name: `storage-fault-${input.label}` }),
          onEvent: (event) => {
            if ('owned_memory_metrics' in event) {
              globals.__axonStorageFaultSpill = event.owned_memory_metrics.external_memory;
            }
          },
        });
        const opened = await client.openDeltaLocation('spill_forcing_events', {
          source: {
            kind: 'cors_http_table',
            tableRootUrl: new URL(pins.tableRootUrlPath, location.href).href,
            capabilities: { list: true, head: true, get: true, rangeGet: true },
          },
          snapshotVersion: pins.snapshotVersion,
          resolveBrowserSnapshot,
          requestId: `open-${input.label}`,
        });
        const resolved = captured.resolved;
        if (resolved === undefined) throw new Error('snapshot resolver did not run');
        globals.__axonStorageFaultClient = client;
        return {
          source_kind: opened.location.source_kind,
          resolution_mode: opened.location.resolution_mode,
          table_uri: opened.location.table_uri,
          resolved_snapshot_version: opened.location.resolved_snapshot_version,
          ...resolved,
        };
      },
      { label, pins: PINS },
    ),
    OPEN_TIMEOUT_MS,
    `open ${label}`,
  );
}

// Starts the query without awaiting it, so the Node side can drive storage between page steps. The
// request id is the only key the completion hook carries back to the schedule controller.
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
      globals.__axonStorageFaultSpill = undefined;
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
              queryError?: QueryError;
            };
            return {
              status: 'failed' as const,
              name: failure.name ?? 'Error',
              message: failure.message ?? String(error),
              code: failure.queryError?.code ?? null,
              query_error: failure.queryError ?? null,
              spill: globals.__axonStorageFaultSpill ?? null,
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

// Lists the spill files under the OPFS namespace root, with each file's name, size and lastModified.
// Probe directories are excluded. Namespace names are random per execution.
async function probeSpill(page: Page): Promise<SpillProbe> {
  return page.evaluate(async () => {
    type Entries = {
      entries(): AsyncIterable<[string, { kind: string; getFile?: () => Promise<File> }]>;
    };
    const namespaces: string[] = [];
    const identities: Array<{
      namespace: string;
      file: string;
      size: number;
      last_modified: number;
    }> = [];
    try {
      const root = await navigator.storage.getDirectory();
      const axon = await root.getDirectoryHandle('axon-spill');
      const versions = await axon.getDirectoryHandle('v1');
      for await (const [namespace, handle] of (versions as unknown as Entries).entries()) {
        if (handle.kind !== 'directory' || namespace.startsWith('probe-')) continue;
        namespaces.push(namespace);
        for await (const [name, entry] of (handle as unknown as Entries).entries()) {
          if (entry.kind !== 'file' || !name.startsWith('spill-') || entry.getFile === undefined) {
            continue;
          }
          const file = await entry.getFile();
          identities.push({
            namespace,
            file: name,
            size: file.size,
            last_modified: file.lastModified,
          });
        }
      }
    } catch (error) {
      if (!(error instanceof DOMException && error.name === 'NotFoundError')) throw error;
    }
    identities.sort((a, b) =>
      a.namespace !== b.namespace
        ? a.namespace < b.namespace
          ? -1
          : 1
        : a.file < b.file
          ? -1
          : a.file > b.file
            ? 1
            : 0,
    );
    return {
      files: identities.length,
      namespaces: namespaces.sort(),
      bytes: identities.reduce((total, identity) => total + identity.size, 0),
      identities,
    };
  });
}

function faultSignature(events: ScheduleEvent[], code: string | null): string {
  const faults = canonicalRequestsByPhase(events).fault?.faults ?? [];
  return `${faults.join(';')}|code=${code ?? 'none'}`;
}

function assertOpenPinned(open: OpenEvidence): void {
  expect(open).toMatchObject({
    source_kind: 'cors_http_table',
    resolution_mode: 'browser_local',
    resolved_snapshot_version: PINS.snapshotVersion,
    manifest_sha256: PINS.deltaManifestSha256,
    log_sha256: PINS.deltaLogSha256,
    identity_sha256: PINS.snapshotIdentitySha256,
    active_file_count: PINS.activeFileCount,
  });
  expect(new URL(open.table_uri).pathname).toBe(PINS.tableRootUrlPath);
}

async function writeRunEvidence(label: string, body: unknown): Promise<void> {
  await mkdir(EVIDENCE_DIR, { recursive: true });
  await writeFile(new URL(`run-${label}.json`, EVIDENCE_DIR), `${JSON.stringify(body, null, 2)}\n`);
}

async function runQuotaFault(
  page: Page,
  controller: RangeScheduleController,
  label: string,
  evidence: RunEvidence,
  persist: () => Promise<void>,
): Promise<QuotaBoundary> {
  const quota: NonNullable<RunEvidence['quota']> = {
    injection: 'simulated_native_write_quota',
    boundaries: [],
  };
  evidence.quota = quota;
  const sampleRoute = `**${QUOTA_SAMPLE_PATH}?*`;
  const context = page.context();
  await context.route(sampleRoute, async (route) => {
    try {
      const boundary = new URL(route.request().url()).searchParams.get('boundary');
      if (boundary === null) throw new Error('quota boundary missing from sample request');
      quota.boundaries.push(JSON.parse(boundary) as QuotaBoundary);
      quota.boundary_probe = await withDeadline(
        probeSpill(page),
        ABANDON_TIMEOUT_MS,
        'quota boundary spill probe',
      );
      await route.fulfill({ status: 204 });
    } catch (error) {
      quota.sample_error = String(error);
      await route.abort();
    }
  });
  // The existing external-memory test intercepts the same real child entry point.
  const childRoute = '**/src/sandbox-query-child-worker.ts*';
  await context.route(childRoute, async (route) => {
    const response = await route.fetch();
    await route.fulfill({
      response,
      body:
        "import { injectOpfsQuotaFault } from '/tests/support/opfs-quota-fault.ts';\n" +
        `injectOpfsQuotaFault();\n${await response.text()}`,
    });
  });

  controller.beginPhase('quota-open', 'pass');
  evidence.opens.quota = await openDeltaStoredClient(page, `${label}-quota`);
  assertOpenPinned(evidence.opens.quota);
  await persist();

  controller.beginPhase('quota', 'hold');
  const startWatermark = controller.arrivalCount();
  await startStoredQuery(page, controller, `${label}-quota`);
  await runGatedSteps(controller, {
    startWatermark,
    stallTimeoutMs: STEP_STALL_TIMEOUT_MS,
    releaseTimeoutMs: ROUTE_CONTINUE_TIMEOUT_MS,
    sample: () => withDeadline(probeSpill(page), PROBE_TIMEOUT_MS, 'quota spill probe'),
    onSample: async (probe) => {
      controller.recordSpillProbe(probe.files, probe.bytes);
      evidence.probes.push({ phase: 'quota', held: controller.heldCount(), ...probe });
      await persist();
    },
    stopWhen: () => false,
  });
  quota.outcome = await withDeadline(
    awaitStoredQuery(page),
    QUERY_OUTCOME_TIMEOUT_MS,
    'quota query',
  );
  await controller.abandonParked(ABANDON_TIMEOUT_MS);
  quota.post_failure_probe = await withDeadline(
    probeSpill(page),
    PROBE_TIMEOUT_MS,
    'quota cleanup probe',
  );
  await persist();

  expect(quota.outcome).toMatchObject({
    status: 'failed',
    name: 'AxonWorkerError',
    code: 'resource_exhausted',
    spill: { backend: 'opfs', error_reason: 'quota_exceeded', active_files: 0 },
  });
  expect(quota.outcome).toHaveProperty('query_error', {
    code: 'resource_exhausted',
    message: 'browser aggregate spill storage quota was exceeded',
    target: 'browser_wasm',
    resource_details: { resource: 'spill_storage', reason: 'quota_exceeded' },
  });
  expect(quota.outcome.spill?.bytes_written).toBeGreaterThan(0);
  expect(quota.boundaries).toHaveLength(1);
  const boundary = quota.boundaries[0];
  expect(boundary.at).toBe(boundary.native_size_before);
  expect(boundary.native_size_before).toBeGreaterThan(0);
  expect(boundary.attempted_bytes).toBeGreaterThan(0);
  expect(quota.boundary_probe?.identities).toContainEqual(
    expect.objectContaining({
      namespace: boundary.namespace,
      file: boundary.file,
      size: boundary.native_size_before,
    }),
  );
  expect(quota.post_failure_probe.namespaces).not.toContain(boundary.namespace);
  expect(quota.post_failure_probe.identities).toEqual([]);
  await withDeadline(terminateStoredClient(page), TERMINATE_TIMEOUT_MS, 'terminate quota client');
  await context.unroute(childRoute);
  await context.unroute(sampleRoute);
  return boundary;
}

function quotaRuntimePins(browser: Browser) {
  const wasm = new URL('../src/wasm/axon_web_wasm_bg.wasm', import.meta.url);
  const manifest = new URL('../dist/axon-runtime-build.json', import.meta.url);
  const playwright = JSON.parse(
    readFileSync(new URL('../node_modules/@playwright/test/package.json', import.meta.url), 'utf8'),
  ) as { version: string };
  const browsers = JSON.parse(
    readFileSync(new URL('../node_modules/playwright-core/browsers.json', import.meta.url), 'utf8'),
  ) as { browsers: Array<{ name: string; revision: string; browserVersion: string }> };
  return {
    workflow_commit: process.env.GITHUB_SHA ?? null,
    build: existsSync(manifest) ? JSON.parse(readFileSync(manifest, 'utf8')) : null,
    served_wasm_sha256: existsSync(wasm) ? sha256Hex(readFileSync(wasm)) : null,
    playwright: playwright.version,
    chromium_pin: browsers.browsers.find((entry) => entry.name === 'chromium'),
    browser_version: browser.version(),
    browser_executable: browser.browserType().executablePath(),
  };
}

async function runReplay(
  browser: Browser,
  baseURL: string,
  label: string,
  pinnedObject: Buffer,
  quotaRuntime?: ReturnType<typeof quotaRuntimePins>,
): Promise<RunEvidence> {
  const controller = new RangeScheduleController(pinnedObject);
  const evidence: RunEvidence = {
    label,
    status: 'running',
    opens: {},
    probes: [],
    events: [],
    stats: {},
  };
  // Progressive: every step persists the trace so far, including after a failure.
  const persist = (): Promise<void> =>
    writeRunEvidence(label, {
      ...evidence,
      ...(quotaRuntime ? { runtime: quotaRuntime, pins: PINS } : {}),
      events: controller.snapshotEvents(),
      stats: controller.stats(),
    });

  const context = await browser.newContext({ baseURL, ignoreHTTPSErrors: true });
  const page = await context.newPage();
  try {
    await persist();
    await page.route(DATA_ROUTE, (route) => controller.handle(route));
    await page.exposeFunction('__axonStorageFaultQueryDone', (requestId: string) =>
      controller.markQueryDone(requestId),
    );
    await page.goto('/');

    let forbidden: SpillIdentity[];
    let failedQuotaNamespace: string | undefined;
    let interruptedScratchBefore: SpillIdentity[] = [];
    if (quotaRuntime) {
      const boundary = await runQuotaFault(page, controller, label, evidence, persist);
      failedQuotaNamespace = boundary.namespace;
      forbidden = evidence.quota?.boundary_probe?.identities ?? [];
    } else {
      // 1. Fault: a short response at a named object, range and occurrence in this phase.
      controller.beginPhase('fault-open', 'pass');
      evidence.opens.fault = await openDeltaStoredClient(page, `${label}-fault`);
      assertOpenPinned(evidence.opens.fault);
      await persist();

      controller.beginPhase('fault', 'short_read', {
        object: PINS.dataObjectUrlPath,
        range: PINS.faultRange,
        occurrence: PINS.faultOccurrence,
      });
      await startStoredQuery(page, controller, `${label}-fault`);
      const faultOutcome = await withDeadline(
        awaitStoredQuery(page),
        QUERY_OUTCOME_TIMEOUT_MS,
        'fault query outcome',
      );
      await withDeadline(
        terminateStoredClient(page),
        TERMINATE_TIMEOUT_MS,
        'terminate after fault',
      );
      const faultStats = controller.stats().fault as PhaseStats;
      const faultEvents = controller
        .snapshotEvents()
        .filter((event) => event.phase === 'fault' && event.event === 'short_read');
      const signature = faultSignature(
        controller.snapshotEvents(),
        faultOutcome.status === 'failed' ? faultOutcome.code : null,
      );
      evidence.fault = { outcome: faultOutcome, signature, stats: faultStats };
      await persist();

      expect(faultOutcome).toMatchObject({ status: 'failed', code: PINS.faultCode });
      expect(faultOutcome).toHaveProperty(
        'message',
        expect.stringContaining(
          `returned ${PINS.faultDeliveredBytes} bytes, but Content-Range declared ${PINS.faultRequestedBytes}`,
        ),
      );
      expect(faultStats.faults_fired).toBe(1);
      expect(faultStats.rule_matches_seen).toBeGreaterThanOrEqual(1);
      expect(faultEvents).toHaveLength(1);
      expect(faultEvents[0]).toMatchObject({
        object: PINS.dataObjectUrlPath,
        range: PINS.faultRange,
        occurrence: PINS.faultOccurrence,
        requested_bytes: PINS.faultRequestedBytes,
        declared_bytes: PINS.faultRequestedBytes,
        delivered_bytes: PINS.faultDeliveredBytes,
      });
      expect(signature).toBe(EXPECTED_FAULT_SIGNATURE);
      await expect
        .poll(() => withDeadline(probeSpill(page), PROBE_TIMEOUT_MS, 'fault cleanup probe'), {
          timeout: PROBE_TIMEOUT_MS,
        })
        .toMatchObject({ files: 0, bytes: 0 });
      await persist();

      // 2. Interrupt: park every request, probe at each new arrival, and terminate with bytes on disk.
      controller.beginPhase('interrupt-open', 'pass');
      evidence.opens.interrupt = await openDeltaStoredClient(page, `${label}-interrupt`);
      assertOpenPinned(evidence.opens.interrupt);
      await persist();

      controller.beginPhase('interrupt', 'hold');
      const interruptStart = controller.arrivalCount();
      await startStoredQuery(page, controller, `${label}-interrupt`);
      const interrupt = await runGatedSteps(controller, {
        startWatermark: interruptStart,
        stallTimeoutMs: STEP_STALL_TIMEOUT_MS,
        releaseTimeoutMs: ROUTE_CONTINUE_TIMEOUT_MS,
        sample: () => withDeadline(probeSpill(page), PROBE_TIMEOUT_MS, 'interrupt spill probe'),
        onSample: async (probe) => {
          controller.recordSpillProbe(probe.files, probe.bytes);
          evidence.probes.push({
            phase: 'interrupt',
            held: controller.heldCount(),
            ...probe,
          });
          await persist();
        },
        stopWhen: (probe) => probe.bytes > 0,
      });
      if (interrupt.stopped === 'done') {
        throw new Error('interrupted query finished before any spill bytes were observed');
      }
      const termination = interrupt.samples.at(-1);
      if (termination === undefined) throw new Error('no termination probe');
      const heldAtTermination = controller.heldCount();
      expect(heldAtTermination).toBeGreaterThan(0);
      expect(termination.bytes).toBeGreaterThan(0);

      controller.recordTerminate();
      await withDeadline(
        terminateStoredClient(page),
        TERMINATE_TIMEOUT_MS,
        'terminate interrupted query',
      );
      const interruptedOutcome = await withDeadline(
        awaitStoredQuery(page),
        TERMINATE_TIMEOUT_MS,
        'interrupted query outcome',
      );
      await controller.abandonParked(ABANDON_TIMEOUT_MS);
      const interruptedBaseline = await withDeadline(
        probeSpill(page),
        PROBE_TIMEOUT_MS,
        'post-termination spill probe',
      );
      evidence.interrupt = {
        outcome: interruptedOutcome,
        termination_probe: termination,
        post_termination_probe: interruptedBaseline,
        held_at_termination: heldAtTermination,
      };
      await persist();
      expect(interruptedOutcome).toMatchObject({
        status: 'failed',
        message: expect.stringContaining('client was terminated'),
      });
      await persist();
      // Keep the namespace forbidden even if cleanup later removes the sampled file.
      interruptedScratchBefore = interruptedBaseline.identities;
      forbidden = [...termination.identities, ...interruptedScratchBefore];
    }

    // Fresh: same snapshot and gating, with spill in a new namespace.
    await page.reload({ timeout: RELOAD_TIMEOUT_MS });
    controller.recordReload();
    controller.beginPhase('fresh-open', 'pass');
    // Taken before the fresh worker starts, so every namespace it creates is absent from the baseline.
    const baseline = await withDeadline(probeSpill(page), PROBE_TIMEOUT_MS, 'baseline spill probe');
    evidence.opens.fresh = await openDeltaStoredClient(page, `${label}-fresh`);
    assertOpenPinned(evidence.opens.fresh);
    await persist();

    controller.beginPhase('fresh', 'hold');
    const freshStart = controller.arrivalCount();
    await startStoredQuery(page, controller, `${label}-fresh`);
    const fresh = await runGatedSteps(controller, {
      startWatermark: freshStart,
      stallTimeoutMs: STEP_STALL_TIMEOUT_MS,
      releaseTimeoutMs: ROUTE_CONTINUE_TIMEOUT_MS,
      sample: () => withDeadline(probeSpill(page), PROBE_TIMEOUT_MS, 'fresh spill probe'),
      onSample: async (probe) => {
        controller.recordSpillProbe(probe.files, probe.bytes);
        evidence.probes.push({
          phase: 'fresh',
          held: controller.heldCount(),
          ...probe,
        });
        await persist();
      },
      stopWhen: () => false,
    });
    const freshProbes = fresh.samples;
    const freshOutcome = await withDeadline(
      awaitStoredQuery(page),
      QUERY_OUTCOME_TIMEOUT_MS,
      'fresh query outcome',
    );
    evidence.fresh_outcome = freshOutcome;
    await withDeadline(terminateStoredClient(page), TERMINATE_TIMEOUT_MS, 'terminate fresh');
    const postFresh = await withDeadline(probeSpill(page), PROBE_TIMEOUT_MS, 'post-fresh probe');
    evidence.probes.push({ phase: 'fresh-terminal', held: controller.heldCount(), ...postFresh });

    const baselineNamespaces = new Set(baseline.namespaces);
    if (freshOutcome.status !== 'completed') {
      throw new Error(`fresh query did not complete: ${freshOutcome.message}`);
    }
    // Positive fresh writes exclude the whole forbidden set, not only the baseline, so a partial baseline
    // cannot let a reappearing stale file count as fresh-spill evidence.
    const freshWrites = positiveFreshWrites({
      baseline: baseline.identities,
      forbidden,
      observed: freshProbes.map((probe, index) => ({
        label: `fresh sample ${index + 1}`,
        identities: probe.identities,
      })),
    });
    const violations = forbiddenSpillViolations({
      forbidden,
      observed: [
        ...freshProbes.map((probe, index) => ({
          label: `fresh sample ${index + 1}`,
          identities: probe.identities,
        })),
        { label: 'fresh terminal probe', identities: postFresh.identities },
      ],
    });
    // Stale removal is allowed. A file that survives must keep its size and lastModified.
    const interruptedScratch = interruptedScratchBefore.map((before) => {
      const after = postFresh.identities.find(
        (identity) => identity.namespace === before.namespace && identity.file === before.file,
      );
      if (after === undefined)
        return { file: before.file, size: before.size, after: 'removed' as const };
      const unchanged = after.size === before.size && after.last_modified === before.last_modified;
      return {
        file: before.file,
        size: before.size,
        after: unchanged ? ('unchanged' as const) : ('changed' as const),
      };
    });
    if (failedQuotaNamespace !== undefined) {
      for (const probe of [baseline, ...freshProbes, postFresh]) {
        if (probe.namespaces.includes(failedQuotaNamespace)) {
          violations.push(
            `failed quota namespace ${failedQuotaNamespace} reappeared during fresh replay`,
          );
        }
      }
    }
    evidence.fresh = {
      outcome: freshOutcome,
      baseline_namespaces: baselineNamespaces.size,
      fresh_namespaces: new Set(freshWrites.map((identity) => identity.namespace)).size,
      interrupted_scratch: interruptedScratch,
      forbidden_violations: violations,
    };
    delete evidence.fresh_outcome;
    await persist();

    expect(freshOutcome.columns).toEqual([
      'group_id',
      'quantity_sum',
      'score_sum',
      'row_count',
      'min_event_id',
      'max_event_id',
      'event_id_sum',
    ]);
    expect(freshOutcome.rows).toEqual(expectedSpillForcingRows(65_536, PINS.unionSegments));
    expect(freshOutcome.row_count).toBe(500);
    expect(freshOutcome.spill.bytes_written).toBeGreaterThan(0);
    expect(freshOutcome.spill.bytes_read).toBe(freshOutcome.spill.bytes_written);
    expect(freshOutcome.spill.active_files).toBe(0);
    expect(freshWrites.some((write) => !baselineNamespaces.has(write.namespace))).toBe(true);
    expect(violations).toEqual([]);
    expect(interruptedScratch.filter((entry) => entry.after === 'changed')).toEqual([]);
    evidence.status = 'passed';
    // The evidence object itself is returned, so a teardown failure recorded in `finally` is visible to the caller.
    evidence.events = controller.snapshotEvents();
    evidence.stats = controller.stats();
    return evidence;
  } catch (error) {
    evidence.status = 'failed';
    evidence.error = error instanceof Error ? error.message : String(error);
    throw error;
  } finally {
    // Outcomes are persisted before teardown. Teardown is bounded and cannot replace the original error.
    const persistFailure = (persistError: unknown): void => {
      console.error('storage fault replay evidence write failed', persistError);
    };
    await persist().catch(persistFailure);
    const teardownError = await settleTeardown(
      'close browser context',
      () => context.close(),
      CONTEXT_CLOSE_TIMEOUT_MS,
    );
    if (teardownError !== undefined) {
      evidence.teardown_error = teardownError;
      // A teardown failure after a passing body is not a pass. A primary error keeps its own status.
      if (evidence.status === 'passed') evidence.status = 'teardown_failed';
      await persist().catch(persistFailure);
    }
  }
}

function readPinnedObject(): Buffer {
  // Pins: the data object, the Delta manifest and commit, and the resolved snapshot identity.
  const pinnedObject = readFileSync(
    new URL('fixtures/prod-like/page-index-ab/event-id.parquet', PUBLIC_DIR),
  );
  expect(pinnedObject.byteLength).toBe(PINS.dataObjectBytes);
  expect(sha256Hex(pinnedObject)).toBe(PINS.dataObjectSha256);
  expect(
    sha256Hex(
      readFileSync(new URL('fixtures/storage-fault-replay/delta-log-manifest.json', PUBLIC_DIR)),
    ),
  ).toBe(PINS.deltaManifestSha256);
  expect(
    sha256Hex(
      readFileSync(
        new URL('fixtures/storage-fault-replay/_delta_log/00000000000000000000.json', PUBLIC_DIR),
      ),
    ),
  ).toBe(PINS.deltaLogSha256);

  return pinnedObject;
}

test('a short Delta range read fails typed, and termination during an OPFS spill replays to the same fresh rows twice', async ({
  browser,
  baseURL,
}) => {
  test.setTimeout(20 * 60_000);
  if (typeof baseURL !== 'string') throw new Error('Playwright baseURL is required');

  const pinnedObject = readPinnedObject();
  const first = await runReplay(browser, baseURL, 'run-1', pinnedObject);
  const second = await runReplay(browser, baseURL, 'run-2', pinnedObject);

  const orderedTraceMatches = JSON.stringify(second.events) === JSON.stringify(first.events);
  for (const [index, run] of [first, second].entries()) {
    const probes = run.probes.filter((probe) => probe.phase === 'interrupt');
    const termination = probes.at(-1);
    console.log(
      `storage-fault-replay run-${index + 1}: ${JSON.stringify({
        status: run.status,
        fault_signature: run.fault?.signature,
        interrupt_probes: probes.length,
        spill_bytes_at_termination: termination?.bytes,
        spill_files_at_termination: termination?.files,
        held_at_termination: run.interrupt?.held_at_termination,
        interrupt_requests: run.stats.interrupt?.requests,
        interrupt_high_water_held: run.stats.interrupt?.high_water_held,
        fresh_requests: run.stats.fresh?.requests,
        fresh_spill_bytes_written: run.fresh?.outcome.spill.bytes_written,
        fresh_spill_bytes_read: run.fresh?.outcome.spill.bytes_read,
        fresh_namespaces: run.fresh?.fresh_namespaces,
        interrupted_scratch: run.fresh?.interrupted_scratch.map((entry) => entry.after),
        ordered_trace_matches: orderedTraceMatches,
      })}`,
    );
  }
  await writeFile(
    new URL('storage-fault-replay-evidence.json', EVIDENCE_DIR),
    `${JSON.stringify(
      {
        pins: PINS,
        ordered_trace_matches: orderedTraceMatches,
        runs: [first, second],
      },
      null,
      2,
    )}\n`,
  );

  for (const run of [first, second]) {
    expect(run.status).toBe('passed');
    expect(run.fault?.outcome).toMatchObject({ status: 'failed', code: PINS.faultCode });
    expect(run.opens.fault).toMatchObject({ identity_sha256: PINS.snapshotIdentitySha256 });
  }
  // The fault signature, the phase-level request multisets and the fresh outcome repeat exactly. The
  // interrupt phase is excluded from the multiset comparison: its termination point depends on how
  // parked batches interleave with the spill writes. Its invariants are asserted in each run.
  expect(second.fault?.signature).toBe(first.fault?.signature);
  expect(canonicalRequestsByPhase(second.events, ['interrupt'])).toEqual(
    canonicalRequestsByPhase(first.events, ['interrupt']),
  );
  expect(second.fresh?.outcome.rows).toEqual(first.fresh?.outcome.rows);
  // Spill byte totals and rows are the cross-run outcome; peak reservation and file counts can vary
  // with scheduling and are recorded in the evidence only.
  expect(second.fresh?.outcome.spill.bytes_written).toBe(first.fresh?.outcome.spill.bytes_written);
  expect(second.fresh?.outcome.spill.bytes_read).toBe(first.fresh?.outcome.spill.bytes_read);
});

test('an injected OPFS append quota failure leaves a fresh Delta query correct twice', async ({
  browser,
  baseURL,
}) => {
  test.setTimeout(20 * 60_000);
  if (typeof baseURL !== 'string') throw new Error('Playwright baseURL is required');

  const runtime = quotaRuntimePins(browser);
  await writeRunEvidence('quota-runtime', { runtime, pins: PINS });
  expect(runtime.browser_version).toBe(runtime.chromium_pin?.browserVersion);
  if (runtime.workflow_commit !== null) {
    expect(runtime.build).toMatchObject({
      source_commit: runtime.workflow_commit,
      source_dirty: false,
      browser_external_memory: true,
    });
    expect(runtime.served_wasm_sha256).toMatch(/^[0-9a-f]{64}$/);
  }

  const pinnedObject = readPinnedObject();
  const runs: RunEvidence[] = [];
  const errors: unknown[] = [];
  for (const label of ['quota-1', 'quota-2']) {
    try {
      runs.push(await runReplay(browser, baseURL, label, pinnedObject, runtime));
    } catch (error) {
      errors.push(error);
    }
  }
  if (errors.length > 0) throw new AggregateError(errors, errors.map(String).join('\n'));
  const [first, second] = runs;
  expect(runs.map((run) => run.status)).toEqual(['passed', 'passed']);
  const boundarySignature = (run: RunEvidence) =>
    run.quota?.boundaries.map(
      ({ operation, exception, file, at, attempted_bytes, native_size_before }) => ({
        operation,
        exception,
        file,
        at,
        attempted_bytes,
        native_size_before,
      }),
    );
  expect(boundarySignature(second)).toEqual(boundarySignature(first));
  expect(second.quota?.outcome).toMatchObject({
    query_error: first.quota?.outcome?.status === 'failed' ? first.quota.outcome.query_error : null,
  });
  expect(second.fresh?.outcome.spill.bytes_written).toBe(first.fresh?.outcome.spill.bytes_written);
  expect(second.fresh?.outcome.spill.bytes_read).toBe(first.fresh?.outcome.spill.bytes_read);
});
