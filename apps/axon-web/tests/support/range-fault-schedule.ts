import type { Route } from '@playwright/test';

// Node-side control for the browser storage fault replay. The browser reads one pinned Parquet
// object through Playwright routes, so every range request reaches this controller in a defined
// order. Each phase runs in exactly one mode:
//
// - `pass` forwards requests unchanged to the real dev server.
// - `short_read` delivers one truncated 206 at a named request attempt and forwards the rest.
// - `hold` parks every request. The replay releases one at a time and probes OPFS between
//   releases, so a termination happens while the query is still waiting on storage.

export type ReplayPhaseMode = 'pass' | 'short_read' | 'hold';

export type ScheduleEventName =
  | 'request'
  | 'short_read'
  | 'hold'
  | 'release'
  | 'spill_probe'
  | 'terminate'
  | 'abandon'
  | 'reload';

export interface ScheduleEvent {
  seq: number;
  phase: string;
  event: ScheduleEventName;
  attempt?: number;
  range?: string | null;
  repeats_range?: boolean;
  declared_bytes?: number;
  delivered_bytes?: number;
  held?: number;
  spill_files?: number;
  spill_bytes?: number;
  count?: number;
}

export interface PhaseStats {
  requests: number;
  retries: number;
  declared_bytes_requested: number;
  high_water_held: number;
  faults: number;
}

export interface RangeWindow {
  start: number;
  end: number;
}

interface HeldRequest {
  attempt: number;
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

// A short response: the Content-Range declares the full requested window but the body carries
// only the first half. The wasm object store has no retry, so the query must fail with a typed
// protocol error (`returned N bytes, but Content-Range declared M`) and no partial rows.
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

export class RangeScheduleController {
  private readonly object: Uint8Array;
  private readonly events: ScheduleEvent[] = [];
  private readonly held: HeldRequest[] = [];
  private readonly seenRanges = new Set<string>();
  private readonly waiters: Array<() => void> = [];
  private phase = 'unset';
  private mode: ReplayPhaseMode = 'pass';
  private faultAttempt: number | undefined;
  private attempts = 0;
  private arrivals = 0;
  private expectedQuery: string | undefined;
  private queryDone = false;
  private phaseStats: Record<string, PhaseStats> = {};

  constructor(object: Uint8Array) {
    this.object = object;
  }

  beginPhase(phase: string, mode: ReplayPhaseMode, faultAttempt?: number): void {
    this.phase = phase;
    this.mode = mode;
    this.faultAttempt = faultAttempt;
    this.attempts = 0;
    this.queryDone = false;
    this.seenRanges.clear();
    this.phaseStats[phase] = {
      requests: 0,
      retries: 0,
      declared_bytes_requested: 0,
      high_water_held: 0,
      faults: 0,
    };
  }

  async handle(route: Route): Promise<void> {
    const range = route.request().headers().range ?? null;
    const attempt = (this.attempts += 1);
    const window = parseSingleRange(range, this.object.byteLength);
    if (window === undefined) {
      throw new Error(`unsupported range request in replay schedule: ${String(range)}`);
    }
    const declared = window.end - window.start + 1;
    const repeats = this.seenRanges.has(`${window.start}-${window.end}`);
    this.seenRanges.add(`${window.start}-${window.end}`);
    const stats = this.currentStats();
    stats.requests += 1;
    stats.declared_bytes_requested += declared;
    if (repeats) stats.retries += 1;
    this.record({
      event: 'request',
      attempt,
      range,
      repeats_range: repeats,
      declared_bytes: declared,
    });

    if (this.mode === 'short_read' && attempt === this.faultAttempt) {
      const response = shortReadResponse(this.object, window);
      stats.faults += 1;
      this.record({
        event: 'short_read',
        attempt,
        range,
        declared_bytes: declared,
        delivered_bytes: response.body.byteLength,
      });
      await route.fulfill(response);
      return;
    }
    if (this.mode === 'hold') {
      this.held.push({ attempt, route });
      this.arrivals += 1;
      stats.high_water_held = Math.max(stats.high_water_held, this.held.length);
      this.record({ event: 'hold', attempt, held: this.held.length });
      this.notify();
      return;
    }
    await route.continue();
  }

  // Completion reaches Node over a separate channel from the query's own outcome, so a late report
  // from an earlier query can arrive after a new phase begins. Only the expected query counts, and
  // completion is not traced: its arrival order relative to other events is not deterministic.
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

  // Count of requests parked so far in this run. A quiescent step is a new arrival after the
  // count the step started from: the wasm query issues its next storage batch only after it has
  // consumed every response it was waiting for, so a new arrival means prior spill writes are done.
  arrivalCount(): number {
    return this.arrivals;
  }

  // Event-driven wait for a request parked after `count`, or for the expected query to finish.
  async waitForArrivalAfter(count: number): Promise<'arrival' | 'done'> {
    for (;;) {
      if (this.arrivals > count) return 'arrival';
      if (this.queryDone) return 'done';
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
  }

  // Releases the oldest parked request first, so a batch is answered in arrival order.
  async releaseOldest(): Promise<number> {
    const next = this.held.shift();
    if (next === undefined) throw new Error('no held request to release');
    this.record({ event: 'release', attempt: next.attempt, held: this.held.length });
    await next.route.continue();
    return next.attempt;
  }

  // Answers the whole parked batch in arrival order and returns the attempts released.
  async releaseAll(): Promise<number[]> {
    const released: number[] = [];
    while (this.held.length > 0) released.push(await this.releaseOldest());
    return released;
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

  // Requests parked on a terminated page can never be answered. Abort them so Playwright does not
  // keep them pending, and record how many were left in flight.
  async abandonHeld(): Promise<number> {
    const abandoned = this.held.splice(0);
    for (const request of abandoned) {
      await request.route.abort('aborted').catch(() => undefined);
    }
    this.record({ event: 'abandon', count: abandoned.length });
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

  private currentStats(): PhaseStats {
    const stats = this.phaseStats[this.phase];
    if (stats === undefined) throw new Error('schedule phase was not begun');
    return stats;
  }

  private record(event: Omit<ScheduleEvent, 'seq' | 'phase'>): void {
    this.events.push({ seq: this.events.length + 1, phase: this.phase, ...event });
  }

  private notify(): void {
    for (const resolve of this.waiters.splice(0)) resolve();
  }
}

// The requests each phase issued, as a sorted multiset, with event order and sequence numbers
// removed. Concurrent footer reads for the union segments can reach the controller in a different
// order from run to run, so the ordered trace is evidence, not an equality gate. The multiset of
// requests, faults and retries per phase must match, except for phases named in `excludePhases`.
export function canonicalRequestsByPhase(
  events: ScheduleEvent[],
  excludePhases: readonly string[] = [],
): Record<string, { requests: string[]; faults: number }> {
  const summary: Record<string, { requests: string[]; faults: number }> = {};
  for (const event of events) {
    if (excludePhases.includes(event.phase)) continue;
    const entry = (summary[event.phase] ??= { requests: [], faults: 0 });
    if (event.event === 'request') {
      entry.requests.push(
        `${event.range ?? 'full'}|declared=${event.declared_bytes}|repeats=${event.repeats_range}`,
      );
    }
    if (event.event === 'short_read') entry.faults += 1;
  }
  for (const entry of Object.values(summary)) entry.requests.sort();
  return summary;
}

// Expected rows for the spill-forcing aggregate over `unionSegments` copies of a pinned fixture
// with `rowCount` rows each. Mirrors the closed-form check in opfs-external-memory.spec.ts.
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
