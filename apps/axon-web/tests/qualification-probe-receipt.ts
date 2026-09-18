// Harness-only validation: successful execution cannot substitute for missing measurements.
import { createQualificationClock } from '../src/qualification-probe.ts';
type Capture = ReturnType<ReturnType<typeof createQualificationClock>['take']>;

function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value))
    throw new Error('invalid probe object');
  return value as Record<string, unknown>;
}

function clock(value: unknown): Capture {
  const capture = object(value);
  if (
    typeof capture.clock_time_origin_ms !== 'number' ||
    !Number.isFinite(capture.clock_time_origin_ms) ||
    capture.clock_time_origin_ms < 0 ||
    !Array.isArray(capture.errors) ||
    capture.errors.length ||
    !Array.isArray(capture.events) ||
    capture.events.length > 128
  )
    throw new Error('missing or invalid probe clock');
  let previous = -1;
  for (const raw of capture.events) {
    const event = object(raw);
    if (
      typeof event.name !== 'string' ||
      typeof event.at_ms !== 'number' ||
      !Number.isFinite(event.at_ms) ||
      event.at_ms < 0 ||
      event.at_ms < previous ||
      (event.request_id !== undefined &&
        (typeof event.request_id !== 'string' || !/^[A-Za-z0-9_:-]{1,256}$/.test(event.request_id)))
    )
      throw new Error('invalid probe event');
    previous = event.at_ms;
  }
  return capture as Capture;
}

function ordered(events: Capture['events'], names: string[], request?: string) {
  let previous = -1;
  for (const name of names) {
    const found = events.filter(
      (e) => e.name === name && (request === undefined || e.request_id === request),
    );
    if (found.length !== 1 || found[0].at_ms < previous)
      throw new Error(`missing, duplicate or unordered probe: ${name}`);
    previous = found[0].at_ms;
  }
}

export function validateQualificationReceipt(value: unknown, request: string): void {
  if (!/^[A-Za-z0-9_:-]{1,256}$/.test(request)) throw new Error('invalid selected query');
  const receipt = object(value);
  const first = object(receipt.first);
  const last = object(receipt.last);
  const captures: Capture[] = [];
  for (const [barrier, nonce] of [
    [first, 'retained_start'],
    [last, 'retained_end'],
  ] as const) {
    const child = object(barrier.child);
    if (
      barrier.nonce !== nonce ||
      barrier.drained !== true ||
      child.nonce !== nonce ||
      child.drained !== true ||
      child.ready !== true ||
      child.quiescent !== true ||
      !Number.isSafeInteger(barrier.generation) ||
      (barrier.generation as number) < 1 ||
      !Number.isSafeInteger(barrier.activity) ||
      (barrier.activity as number) < 0
    )
      throw new Error('invalid drain identity');
    captures.push(clock(child.probe));
  }
  if (
    first.generation !== last.generation ||
    first.activity !== last.activity ||
    captures[0].clock_time_origin_ms !== captures[1].clock_time_origin_ms ||
    captures[1].events.length
  )
    throw new Error('session changed during retained interval');
  const events = captures[0].events;
  ordered(events, ['initialization_started', 'initialization_finished']);
  const initialization = events.filter((e) => e.name.startsWith('initialization_'));
  if (
    !initialization[0].request_id ||
    initialization[0].request_id !== initialization[1].request_id
  )
    throw new Error('initialization request mismatch');
  ordered(
    events,
    [
      'table_bootstrap_started',
      'table_bootstrap_finished',
      'logical_planning_started',
      'logical_planning_finished',
      'physical_planning_started',
      'physical_planning_finished',
      'first_root_result_batch',
      'root_stream_exhausted',
    ],
    request,
  );
  const page = clock(receipt.page);
  ordered(page.events, ['discovery_started', 'discovery_finished']);
  // This frozen cold local-table cell resolves during connect and again when
  // reopening its selected version. Preserve both complete, non-overlapping pairs.
  const snapshots = page.events.filter((e) => e.name.startsWith('snapshot_resolution_'));
  const expected = [
    'snapshot_resolution_started',
    'snapshot_resolution_finished',
    'snapshot_resolution_started',
    'snapshot_resolution_finished',
  ];
  if (
    snapshots.length !== expected.length ||
    snapshots.some((e, i) => e.name !== expected[i]) ||
    snapshots[0].at_ms < page.events.find((e) => e.name === 'discovery_finished')!.at_ms
  )
    throw new Error('missing or overlapping cold snapshot resolution intervals');
  ordered(page.events, ['sdk_result_complete'], request);
  const exhausted = events.find(
    (e) => e.name === 'root_stream_exhausted' && e.request_id === request,
  )!;
  const complete = page.events.find(
    (e) => e.name === 'sdk_result_complete' && e.request_id === request,
  )!;
  if (
    captures[0].clock_time_origin_ms + exhausted.at_ms >
    page.clock_time_origin_ms + complete.at_ms
  )
    throw new Error('public completion precedes root exhaustion across declared clocks');
}
