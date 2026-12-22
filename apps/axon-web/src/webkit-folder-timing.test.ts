import { expect, test, vi } from 'vitest';

import { createFolderTiming } from '../tests/support/webkit-folder-timing.ts';
import { createRecorder, type EvidenceIo } from '../tests/support/webkit-failure-evidence.ts';

const SECRET = 'SENTINEL_SECRET';

function clocked() {
  let time = 0;
  const timing = createFolderTiming(() => time);
  return { timing, at: (value: number) => void (time = value) };
}

test('orders every mark of an accepted selection and keeps both clocks', async () => {
  const { timing, at } = clocked();
  timing.receive({ mark: 'page-ready', selection: 0, page_ms: 5 });
  at(100);
  await timing.select(async () => {
    timing.receive({ mark: 'input-change', selection: 1, page_ms: 80 });
    at(120);
  });
  at(130);
  await timing.assert(async () => {
    timing.receive({ mark: 'kernel-started', selection: 1, page_ms: 90 });
    timing.receive({ mark: 'dialog-pending', selection: 1, page_ms: 81 });
    at(900);
    timing.receive({ mark: 'kernel-completed', selection: 1, page_ms: 400 });
    timing.receive({ mark: 'dialog-accepted', selection: 1, page_ms: 410 });
  });
  const report = timing.report();
  expect(report.marks).toEqual([
    { mark: 'page-ready', selection: 0, at_ms: 0, page_ms: 5 },
    { mark: 'input-requested', selection: 1, at_ms: 100 },
    { mark: 'input-change', selection: 1, at_ms: 100, page_ms: 80 },
    { mark: 'input-returned', selection: 1, at_ms: 120 },
    { mark: 'assertion-started', selection: 1, at_ms: 130 },
    { mark: 'kernel-started', selection: 1, at_ms: 130, page_ms: 90 },
    { mark: 'dialog-pending', selection: 1, at_ms: 130, page_ms: 81 },
    { mark: 'kernel-completed', selection: 1, at_ms: 900, page_ms: 400 },
    { mark: 'dialog-accepted', selection: 1, at_ms: 900, page_ms: 410 },
    { mark: 'assertion-passed', selection: 1, at_ms: 900 },
  ]);
  expect(report.page_observer).toBe('ready');
  expect(report.selections[0]).toEqual({
    selection: 1,
    input: 'returned',
    change: 'observed',
    kernel: 'completed',
    dialog: 'accepted',
    assertion: 'passed',
  });
});

test('separates an owner that failed from one that was not observed', async () => {
  const { timing } = clocked();
  await timing.select(async () => {});
  timing.receive({ mark: 'input-change', selection: 1, page_ms: 1 });
  timing.receive({ mark: 'kernel-started', selection: 1, page_ms: 2 });
  timing.receive({ mark: 'kernel-refused', selection: 1, page_ms: 3 });
  timing.receive({ mark: 'dialog-refused-malformed', selection: 1, page_ms: 4 });
  await timing.select(async () => {});
  void timing.assert(() => new Promise(() => {}));
  const report = timing.report();
  expect(report.page_observer).toBe('not-observed');
  expect(report.selections).toEqual([
    {
      selection: 1,
      input: 'returned',
      change: 'observed',
      kernel: 'refused',
      dialog: 'refused-malformed',
      assertion: 'not-observed',
    },
    {
      selection: 2,
      input: 'returned',
      change: 'not-observed',
      kernel: 'not-observed',
      dialog: 'not-observed',
      assertion: 'started',
    },
    {
      selection: 3,
      input: 'not-observed',
      change: 'not-observed',
      kernel: 'not-observed',
      dialog: 'not-observed',
      assertion: 'not-observed',
    },
  ]);
});

test('shows a file input call that never returned although the page finished', () => {
  const { timing } = clocked();
  void timing.select(() => new Promise(() => {}));
  timing.receive({ mark: 'input-change', selection: 1, page_ms: 1 });
  timing.receive({ mark: 'kernel-completed', selection: 1, page_ms: 2 });
  timing.receive({ mark: 'dialog-accepted', selection: 1, page_ms: 3 });
  expect(timing.report().selections[0]).toEqual({
    selection: 1,
    input: 'requested',
    change: 'observed',
    kernel: 'completed',
    dialog: 'accepted',
    assertion: 'not-observed',
  });
});

test('returns and throws exactly what the action does', async () => {
  const { timing } = clocked();
  const error = new Error('original');
  expect(await timing.select(async () => 7)).toBe(7);
  await expect(timing.select(() => Promise.reject(error))).rejects.toBe(error);
  await expect(timing.assert(() => Promise.reject(error))).rejects.toBe(error);
  expect(timing.report().selections[1]).toMatchObject({ input: 'failed', assertion: 'failed' });
});

test.each([
  null,
  SECRET,
  { mark: SECRET, selection: 1, page_ms: 1 },
  { mark: 'input-requested', selection: 1, page_ms: 1 },
  { mark: 'kernel-refused', selection: SECRET, page_ms: 1 },
  { mark: 'kernel-refused', selection: 4, page_ms: 1 },
  { mark: 'kernel-refused', selection: 0, page_ms: 1 },
  { mark: 'kernel-refused', selection: 1, page_ms: SECRET },
  { mark: 'kernel-refused', selection: 1, page_ms: Number.NaN },
])('ignores a malformed page mark: %j', (value) => {
  const { timing } = clocked();
  timing.receive(value);
  expect(timing.report().marks).toEqual([]);
});

test('copies only the known fields, and bounds the marks it keeps', () => {
  const { timing } = clocked();
  for (let i = 0; i < 100; i++) {
    timing.receive({ mark: 'kernel-started', selection: 1, page_ms: i, path: SECRET });
  }
  const report = timing.report();
  expect(report.marks).toHaveLength(40);
  expect(report.marks_dropped).toBe(60);
  expect(JSON.stringify(report)).not.toContain(SECRET);
});

const io = () => {
  const written: { path: string; body: string }[] = [];
  const logged: string[] = [];
  const sink: EvidenceIo = {
    readText: async () => '',
    digest: async () => 'a'.repeat(64),
    write: async (path, body) => void written.push({ path, body }),
    log: (line) => void logged.push(line),
  };
  return { sink, written, logged };
};
const testCase = {
  file: '/work/editor-smoke.spec.ts',
  line: 7,
  title: 'keeps a local Delta folder open after refusing another folder',
  testId: '0123456789abcdef0123-0123456789abcdef0123',
  retry: 0,
  status: 'passed' as 'passed' | 'timedOut',
  expectedStatus: 'passed' as const,
  errors: [] as { message: string }[],
  outputPath: (name: string) => `/out/${name}`,
};
const fakePage = () => ({
  exposeBinding: vi.fn<(name: string, callback: unknown) => Promise<void>>(async () => {}),
  addInitScript: vi.fn(async () => {}),
});

test('keeps a healthy trace apart from failures, tied to the build, run and browser', async () => {
  vi.stubEnv('GITHUB_RUN_ID', '51172232412');
  vi.stubEnv('GITHUB_RUN_ATTEMPT', SECRET);
  const { sink, written, logged } = io();
  const recorder = createRecorder({
    io: sink,
    executablePath: `/home/${SECRET}/ms-playwright/webkit-2287/pw_run.sh`,
  });
  recorder.begin();
  const page = fakePage();
  const timing = await recorder.traceFolders(page);
  const receive = page.exposeBinding.mock.calls[0]![1] as (source: unknown, v: unknown) => void;
  await timing.select(async () => {});
  receive({}, { mark: 'input-change', selection: 1, page_ms: 3 });
  await recorder.capture(testCase);
  vi.unstubAllEnvs();
  expect(written.map(({ path }) => path)).toEqual(['/out/webkit-folder-timing.json']);
  expect(logged[0]).toMatch(/^webkit folder timing \{/);
  const evidence = JSON.parse(written[0]!.body);
  expect(evidence).toMatchObject({
    status: 'passed',
    failures: [],
    browser_revision: 'webkit-2287',
    run: { id: '51172232412', attempt: null },
    wasm: { expected_build_sha256: 'a'.repeat(64) },
  });
  expect(evidence.folder_timing.selections[0].change).toBe('observed');
  expect(written[0]!.body + logged[0]!).not.toContain(SECRET);
});

test('puts the trace of a failed case in its failure evidence', async () => {
  const { sink, written } = io();
  const recorder = createRecorder({ io: sink });
  recorder.begin();
  await (await recorder.traceFolders(fakePage())).select(async () => {});
  await recorder.capture({ ...testCase, status: 'timedOut' });
  expect(written.map(({ path }) => path)).toEqual(['/out/webkit-failure.json']);
  expect(JSON.parse(written[0]!.body).folder_timing.selections[0].input).toBe('returned');

  // The next case starts clean.
  recorder.begin();
  await recorder.capture(testCase);
  expect(written).toHaveLength(1);
});

test.each([
  ['refuses', () => Promise.reject(new Error(SECRET))],
  ['hangs', () => new Promise<never>(() => {})],
])('still runs the case when the page %s to be observed', async (_name, exposeBinding) => {
  const recorder = createRecorder({ io: io().sink, probeTimeoutMs: 20 });
  recorder.begin();
  const timing = await recorder.traceFolders({ ...fakePage(), exposeBinding });
  expect(await timing.select(async () => 7)).toBe(7);
  expect(timing.report().page_observer).toBe('not-observed');
});
