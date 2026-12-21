import type { Route } from '@playwright/test';

// Node-side control for the browser storage fault replay. The browser reads one pinned Parquet
// object through Playwright routes, so every range request reaches this controller. Each phase runs
// in one mode:
//
// - `pass` forwards requests unchanged to the dev server.
// - `short_read` delivers one truncated 206 for a fault rule and forwards everything else.
// - `hold` parks every request. The replay releases the parked snapshot and probes OPFS only at a
//   new arrival, so requests that arrive during a release stay parked for the next probe.

export type ReplayPhaseMode = 'pass' | 'short_read' | 'hold';

// A fault is selected by object, exact byte range, and occurrence. The occurrence is counted per
// (object, range) within the phase, so it does not depend on which concurrent footer read reaches
// the controller first: every matching request is identical, and the rule fires on the Nth one.
export interface FaultRule {
  object: string;
  range: string;
  occurrence: number;
}

export type ScheduleEventName =
  | 'request'
  | 'short_read'
  | 'hold'
  | 'release_snapshot'
  | 'release'
  | 'spill_probe'
  | 'terminate'
  | 'release_failed'
  | 'abandon'
  | 'abandon_failed'
  | 'reload';

export interface ScheduleEvent {
  seq: number;
  phase: string;
  event: ScheduleEventName;
  attempt?: number;
  object?: string;
  range?: string | null;
  occurrence?: number;
  repeats_range?: boolean;
  requested_bytes?: number;
  declared_bytes?: number;
  delivered_bytes?: number;
  held?: number;
  count?: number;
  spill_files?: number;
  spill_bytes?: number;
  detail?: string;
}

export interface PhaseStats {
  requests: number;
  repeated_range_requests: number;
  declared_bytes_requested: number;
  high_water_held: number;
  faults_fired: number;
  rule_matches_seen: number;
}

export interface RangeWindow {
  start: number;
  end: number;
}

interface HeldRequest {
  attempt: number;
  object: string;
  range: string | null;
  occurrence: number;
  route: Route;
}

export function parseSingleRange(
  header: string | null | undefined,
  totalLength: number,
): RangeWindow | undefined {
  if (!Number.isSafeInteger(totalLength) || totalLength <= 0) return undefined;
  if (header === null || header === undefined) return { start: 0, end: totalLength - 1 };
  const bounded = /^bytes=(\d+)-(\d*)$/.exec(header);
  if (bounded) {
    const start = Number(bounded[1]);
    const requestedEnd = bounded[2] ? Number(bounded[2]) : totalLength - 1;
    if (
      !Number.isSafeInteger(start) ||
      !Number.isSafeInteger(requestedEnd) ||
      start >= totalLength ||
      requestedEnd < start
    ) {
      return undefined;
    }
    return { start, end: Math.min(requestedEnd, totalLength - 1) };
  }
  const suffix = /^bytes=-(\d+)$/.exec(header);
  if (suffix) {
    const length = Math.min(Number(suffix[1]), totalLength);
    if (!Number.isSafeInteger(length) || length <= 0) return undefined;
    return { start: totalLength - length, end: totalLength - 1 };
  }
  return undefined;
}

// A short response: the Content-Range declares the full requested window but the body carries only
// the first half. The wasm object store does not retry, so the query fails with the protocol error
// `object_store_protocol` and no partial rows.
export function shortReadResponse(
  object: Uint8Array,
  window: RangeWindow,
): { status: number; headers: Record<string, string>; body: Buffer } {
  const declared = window.end - window.start + 1;
  const delivered = Math.floor(declared / 2);
  return {
    status: 206,
    headers: {
      'accept-ranges': 'bytes',
      'content-length': String(delivered),
      'content-range': `bytes ${window.start}-${window.end}/${object.byteLength}`,
      'content-type': 'application/octet-stream',
    },
    body: Buffer.from(object.subarray(window.start, window.start + delivered)),
  };
}

export interface GatedSample {
  bytes: number;
}

// Drives one phase of gated steps. A step waits for a request that arrived after the watermark, takes
// a sample, and then answers the snapshot of requests parked at that moment. The watermark is read
// synchronously before the snapshot is taken, so a request that arrives while the snapshot is being
// answered is a new arrival and is sampled by the next step. `startWatermark` excludes arrivals from
// earlier phases.
export async function runGatedSteps<S extends GatedSample>(
  controller: RangeScheduleController,
  options: {
    startWatermark: number;
    stallTimeoutMs: number;
    releaseTimeoutMs: number;
    sample: () => Promise<S>;
    onSample: (sample: S) => Promise<void> | void;
    stopWhen: (sample: S) => boolean;
  },
): Promise<{ stopped: 'done' | 'predicate'; samples: S[] }> {
  const samples: S[] = [];
  let watermark = options.startWatermark;
  for (;;) {
    const step = await controller.waitForArrivalAfter(watermark, options.stallTimeoutMs);
    const sample = await options.sample();
    samples.push(sample);
    await options.onSample(sample);
    if (step === 'done') return { stopped: 'done', samples };
    if (options.stopWhen(sample)) return { stopped: 'predicate', samples };
    watermark = controller.arrivalCount();
    await controller.releaseParkedSnapshot(options.releaseTimeoutMs);
  }
}

// Rejects when `work` does not settle in time. The losing promise is not cancelled; callers avoid
// awaiting it again, and the page or context that owns it is torn down by the caller.
// Thrown by withDeadline when the deadline wins, so callers can tell a stalled call from a rejected one.
export class DeadlineExceededError extends Error {
  readonly deadlineExceeded = true;
}

export async function withDeadline<T>(work: Promise<T>, ms: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new DeadlineExceededError(`${label} exceeded ${ms}ms`)),
          ms,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

export class RangeScheduleController {
  private readonly object: Uint8Array;
  private readonly objectLength: number;
  private readonly events: ScheduleEvent[] = [];
  private held: HeldRequest[] = [];
  private readonly waiters = new Set<() => void>();
  private phase = 'unset';
  private mode: ReplayPhaseMode = 'pass';
  private fault: FaultRule | undefined;
  private faultFired = false;
  private attempts = 0;
  private arrivals = 0;
  private occurrences = new Map<string, number>();
  private expectedQuery: string | undefined;
  private queryDone = false;
  private phaseStats: Record<string, PhaseStats> = {};

  constructor(object: Uint8Array) {
    this.object = object;
    this.objectLength = object.byteLength;
  }

  beginPhase(phase: string, mode: ReplayPhaseMode, fault?: FaultRule): void {
    this.phase = phase;
    this.mode = mode;
    this.fault = fault;
    this.faultFired = false;
    this.attempts = 0;
    this.occurrences = new Map();
    this.queryDone = false;
    this.phaseStats[phase] = {
      requests: 0,
      repeated_range_requests: 0,
      declared_bytes_requested: 0,
      high_water_held: 0,
      faults_fired: 0,
      rule_matches_seen: 0,
    };
  }

  async handle(route: Route): Promise<void> {
    const request = route.request();
    const object = new URL(request.url()).pathname;
    const range = request.headers().range ?? null;
    const window = parseSingleRange(range, this.objectLength);
    if (window === undefined) {
      // Answer the route before failing, so the page request does not hang until the step stalls.
      await route.abort('failed');
      throw new Error(`unsupported range request in replay schedule: ${String(range)}`);
    }
    const requested = window.end - window.start + 1;
    const key = `${object}|${range}`;
    const occurrence = (this.occurrences.get(key) ?? 0) + 1;
    this.occurrences.set(key, occurrence);
    const attempt = (this.attempts += 1);
    const stats = this.currentStats();
    stats.requests += 1;
    stats.declared_bytes_requested += requested;
    if (occurrence > 1) stats.repeated_range_requests += 1;
    this.record({
      event: 'request',
      attempt,
      object,
      range,
      occurrence,
      repeats_range: occurrence > 1,
      requested_bytes: requested,
      declared_bytes: requested,
    });

    const ruleMatchesThisRequest =
      this.fault !== undefined && object === this.fault.object && range === this.fault.range;
    if (ruleMatchesThisRequest) stats.rule_matches_seen += 1;
    if (
      this.mode === 'short_read' &&
      ruleMatchesThisRequest &&
      !this.faultFired &&
      occurrence === this.fault?.occurrence
    ) {
      this.faultFired = true;
      const response = shortReadResponse(this.object, window);
      stats.faults_fired += 1;
      this.record({
        event: 'short_read',
        attempt,
        object,
        range,
        occurrence,
        requested_bytes: requested,
        declared_bytes: requested,
        delivered_bytes: response.body.byteLength,
      });
      await route.fulfill(response);
      return;
    }
    if (this.mode === 'hold') {
      this.held.push({ attempt, object, range, occurrence, route });
      this.arrivals += 1;
      stats.high_water_held = Math.max(stats.high_water_held, this.held.length);
      this.record({ event: 'hold', attempt, object, range, occurrence, held: this.held.length });
      this.notify();
      return;
    }
    await route.continue();
  }

  // A late completion report from an earlier query can arrive after a new phase begins. Only the
  // expected query counts, and completion is not traced: its arrival order relative to other events
  // is not deterministic.
  expectQuery(requestId: string): void {
    this.expectedQuery = requestId;
    this.queryDone = false;
  }

  markQueryDone(requestId: string): void {
    if (requestId !== this.expectedQuery || this.queryDone) return;
    this.queryDone = true;
    this.notify();
  }

  heldCount(): number {
    return this.held.length;
  }

  arrivalCount(): number {
    return this.arrivals;
  }

  // Resolves with 'arrival' when a request is parked after `count`, or 'done' when the expected
  // query has finished. Rejects after `timeoutMs`. Every waiter removes itself on either outcome.
  async waitForArrivalAfter(count: number, timeoutMs: number): Promise<'arrival' | 'done'> {
    await this.waitUntil(
      () => this.arrivals > count || this.queryDone,
      timeoutMs,
      'a storage request or query completion',
    );
    return this.arrivals > count ? 'arrival' : 'done';
  }

  // Answers exactly the requests parked when the release starts. Requests that arrive during the
  // release join the new empty queue and stay parked for the next probe.
  // Answers exactly the snapshot taken here. Each continuation has its own deadline. A continuation that
  // fails or never settles is recorded with the route's identity before the error is rethrown.
  async releaseParkedSnapshot(continueTimeoutMs: number): Promise<number> {
    const snapshot = this.held;
    this.held = [];
    this.record({ event: 'release_snapshot', count: snapshot.length, held: 0 });
    for (const parked of snapshot) {
      this.record({
        event: 'release',
        attempt: parked.attempt,
        object: parked.object,
        range: parked.range,
        occurrence: parked.occurrence,
        held: this.held.length,
      });
      try {
        await withDeadline(
          parked.route.continue(),
          continueTimeoutMs,
          `continuing parked request ${parked.attempt} (${parked.object} ${String(parked.range)})`,
        );
      } catch (error) {
        this.record({
          event: 'release_failed',
          attempt: parked.attempt,
          object: parked.object,
          range: parked.range,
          occurrence: parked.occurrence,
          held: this.held.length,
          detail: error instanceof Error ? error.message : String(error),
        });
        throw error;
      }
    }
    return snapshot.length;
  }

  recordSpillProbe(spillFiles: number, spillBytes: number): void {
    this.record({
      event: 'spill_probe',
      spill_files: spillFiles,
      spill_bytes: spillBytes,
      held: this.held.length,
    });
  }

  recordTerminate(): void {
    this.record({ event: 'terminate', held: this.held.length });
  }

  // Requests parked on a terminated page can never be answered. Abort them with a bound so a stuck
  // route cannot hold the test, and record how many were left in flight.
  // Each parked route is aborted under its own deadline, concurrently. A fulfilled abort is recorded as
  // 'abandon'. A rejected or stalled abort is recorded as 'abandon_failed' with the route's identity. Neither
  // outcome throws, so cleanup cannot replace the primary replay error.
  async abandonParked(timeoutMs: number): Promise<number> {
    const abandoned = this.held;
    this.held = [];
    const outcomes = await Promise.all(
      abandoned.map(async (parked) => {
        try {
          await withDeadline(
            parked.route.abort('aborted'),
            timeoutMs,
            `aborting parked request ${parked.attempt}`,
          );
          return { parked, failure: undefined };
        } catch (error) {
          const stalled = error instanceof DeadlineExceededError;
          const message = error instanceof Error ? error.message : String(error);
          return { parked, failure: stalled ? `stalled: ${message}` : `rejected: ${message}` };
        }
      }),
    );
    for (const { parked, failure } of outcomes) {
      this.record({
        event: failure === undefined ? 'abandon' : 'abandon_failed',
        attempt: parked.attempt,
        object: parked.object,
        range: parked.range,
        occurrence: parked.occurrence,
        held: 0,
        ...(failure === undefined ? {} : { detail: failure }),
      });
    }
    return abandoned.length;
  }

  recordReload(): void {
    this.record({ event: 'reload' });
  }

  snapshotEvents(): ScheduleEvent[] {
    return this.events.map((event) => ({ ...event }));
  }

  stats(): Record<string, PhaseStats> {
    return Object.fromEntries(
      Object.entries(this.phaseStats).map(([phase, stats]) => [phase, { ...stats }]),
    );
  }

  private waitUntil(predicate: () => boolean, timeoutMs: number, label: string): Promise<void> {
    if (predicate()) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      let waiter: () => void = () => undefined;
      const timer = setTimeout(() => {
        this.waiters.delete(waiter);
        reject(new Error(`timed out after ${timeoutMs}ms waiting for ${label}`));
      }, timeoutMs);
      waiter = () => {
        if (!predicate()) return;
        clearTimeout(timer);
        this.waiters.delete(waiter);
        resolve();
      };
      this.waiters.add(waiter);
    });
  }

  private currentStats(): PhaseStats {
    const stats = this.phaseStats[this.phase];
    if (stats === undefined) throw new Error('schedule phase was not begun');
    return stats;
  }

  private record(event: Omit<ScheduleEvent, 'seq' | 'phase'>): void {
    this.events.push({ seq: this.events.length + 1, phase: this.phase, ...event });
  }

  private notify(): void {
    for (const waiter of [...this.waiters]) waiter();
  }
}

// The requests each phase issued, as a sorted multiset, and the faults each phase fired, with event
// order and sequence numbers removed. Concurrent reads can reach the controller in any order, so the
// ordered trace is evidence and this summary is the cross-run comparison.
export function canonicalRequestsByPhase(
  events: ScheduleEvent[],
  excludePhases: readonly string[] = [],
): Record<string, { requests: string[]; faults: string[] }> {
  const summary: Record<string, { requests: string[]; faults: string[] }> = {};
  for (const event of events) {
    if (excludePhases.includes(event.phase)) continue;
    const entry = (summary[event.phase] ??= { requests: [], faults: [] });
    if (event.event === 'request') {
      entry.requests.push(
        `${event.object}|${event.range ?? 'full'}|requested=${event.requested_bytes}`,
      );
    }
    if (event.event === 'short_read') {
      entry.faults.push(
        [
          `object=${event.object}`,
          `range=${event.range}`,
          `occurrence=${event.occurrence}`,
          `requested=${event.requested_bytes}`,
          `declared=${event.declared_bytes}`,
          `delivered=${event.delivered_bytes}`,
        ].join('|'),
      );
    }
  }
  for (const entry of Object.values(summary)) {
    entry.requests.sort();
    entry.faults.sort();
  }
  return summary;
}

// Expected rows for the spill-forcing aggregate over `unionSegments` copies of a pinned fixture with
// `rowCount` rows each. Mirrors the closed-form check in opfs-external-memory.spec.ts.
export function expectedSpillForcingRows(rowCount: number, unionSegments: number): string[][] {
  const expandedRowCount = rowCount * unionSegments;
  return Array.from({ length: 500 }, (_, groupId) => {
    const groupRows =
      groupId < expandedRowCount % 500
        ? Math.floor(expandedRowCount / 500) + 1
        : Math.floor(expandedRowCount / 500);
    const maxEventId = groupId + 500 * (groupRows - 1);
    const eventIdSum = (groupRows * (groupId + maxEventId)) / 2;
    return [groupId, eventIdSum, eventIdSum * 2, groupRows, groupId, maxEventId, eventIdSum].map(
      String,
    );
  });
}

// Runs one teardown step with a deadline and returns its failure text instead of throwing. A teardown
// that fails or never settles therefore cannot replace the error that ended the replay.
export async function settleTeardown(
  label: string,
  work: () => Promise<unknown>,
  timeoutMs: number,
): Promise<string | undefined> {
  try {
    await withDeadline(work(), timeoutMs, label);
    return undefined;
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

export interface SpillFileStamp {
  namespace: string;
  file: string;
  size: number;
  last_modified: number;
}

// Scoped regression check. `forbidden` is the union of the interrupted query's spill files as observed at
// the positive termination probe and after terminate. A file that disappears is allowed (stale removal).
// Any observed file in a forbidden namespace must be a forbidden file, and where it is observed its size
// and lastModified must match the latest forbidden stamp. No claim is made about OPFS reads or byte equality
// beyond those sampled stamps.
export function forbiddenSpillViolations(input: {
  forbidden: SpillFileStamp[];
  observed: Array<{ label: string; identities: SpillFileStamp[] }>;
}): string[] {
  const forbiddenNamespaces = new Set(input.forbidden.map((stamp) => stamp.namespace));
  const violations: string[] = [];
  for (const probe of input.observed) {
    for (const identity of probe.identities) {
      if (!forbiddenNamespaces.has(identity.namespace)) continue;
      const stamps = input.forbidden.filter(
        (stamp) => stamp.namespace === identity.namespace && stamp.file === identity.file,
      );
      const latest = stamps.at(-1);
      if (latest === undefined) {
        violations.push(
          `${probe.label}: new spill file ${identity.file} appeared in a forbidden namespace`,
        );
      } else if (latest.size !== identity.size || latest.last_modified !== identity.last_modified) {
        violations.push(
          `${probe.label}: spill file ${identity.file} in a forbidden namespace changed (size ${latest.size} -> ${identity.size}, lastModified ${latest.last_modified} -> ${identity.last_modified})`,
        );
      }
    }
  }
  return violations;
}

// The fresh write evidence. A write counts as positive only if it is bytes observed in a namespace that is
// neither in the baseline nor in the forbidden set. The forbidden set (the interrupted query's namespaces at
// the termination probe and after terminate) is excluded in full, so a partial baseline that omits a
// forbidden namespace cannot turn a reappearing stale file into fresh-spill evidence.
export function positiveFreshWrites(input: {
  baseline: SpillFileStamp[];
  forbidden: SpillFileStamp[];
  observed: Array<{ label: string; identities: SpillFileStamp[] }>;
}): SpillFileStamp[] {
  const excluded = new Set([...input.baseline, ...input.forbidden].map((stamp) => stamp.namespace));
  return input.observed
    .flatMap((probe) => probe.identities)
    .filter((identity) => identity.size > 0 && !excluded.has(identity.namespace));
}
