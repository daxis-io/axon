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
const registration = () => ({ dispose: vi.fn(async () => {}) });
const fakePage = () => {
  const binding = registration();
  const script = registration();
  return {
    binding,
    script,
    exposeBinding: vi.fn<(name: string, callback: unknown) => Promise<typeof binding>>(
      async () => binding,
    ),
    addInitScript: vi.fn(async () => script),
    evaluate: vi.fn(async () => {}),
  };
};
type Receive = (source: unknown, value: unknown) => void;
const receiverOf = (page: ReturnType<typeof fakePage>) =>
  page.exposeBinding.mock.calls[0]![1] as Receive;
const held = <T>(value: T) => {
  let release!: () => void;
  const promise = new Promise<T>((resolve) => (release = () => resolve(value)));
  return { promise, release };
};
const CHANGE = { mark: 'input-change', selection: 1, page_ms: 3 };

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
  const receive = receiverOf(page);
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

test('reports an observer that was installed in time, and how long that took', async () => {
  const recorder = createRecorder({ io: io().sink });
  recorder.begin();
  const page = fakePage();
  const timing = await recorder.traceFolders(page);
  expect(timing.report()).toMatchObject({
    observer_setup: 'installed',
    observer_setup_ms: expect.any(Number),
  });
  expect(page.binding.dispose).not.toHaveBeenCalled();
});

test('gives up on a refused setup and still runs the case', async () => {
  const recorder = createRecorder({ io: io().sink });
  recorder.begin();
  const page = fakePage();
  page.addInitScript.mockRejectedValue(new Error(SECRET));
  const timing = await recorder.traceFolders(page);
  expect(await timing.select(async () => 7)).toBe(7);
  expect(timing.report()).toMatchObject({
    observer_setup: 'failed',
    page_observer: 'not-observed',
  });
  expect(page.binding.dispose).toHaveBeenCalledOnce();
});

test('removes a binding that is registered after setup timed out, and goes no further', async () => {
  const recorder = createRecorder({ io: io().sink });
  recorder.begin();
  const page = fakePage();
  const late = held(page.binding);
  page.exposeBinding.mockReturnValue(late.promise);
  const timing = await recorder.traceFolders(page, 20);
  expect(await timing.select(async () => 7)).toBe(7);
  late.release();
  await vi.waitFor(() => expect(page.binding.dispose).toHaveBeenCalledOnce());
  expect(page.addInitScript).not.toHaveBeenCalled();
  receiverOf(page)({}, CHANGE);
  const report = timing.report();
  expect(report.observer_setup).toBe('timed-out');
  expect(report.marks.map(({ mark }) => mark)).toEqual(['input-requested', 'input-returned']);
});

test('stops the page and removes a script that is registered after setup timed out', async () => {
  const recorder = createRecorder({ io: io().sink });
  recorder.begin();
  const page = fakePage();
  const late = held(page.script);
  page.addInitScript.mockReturnValue(late.promise);
  const timing = await recorder.traceFolders(page, 20);
  expect(page.binding.dispose).toHaveBeenCalledOnce();
  late.release();
  await vi.waitFor(() => expect(page.script.dispose).toHaveBeenCalledOnce());
  await vi.waitFor(() => expect(page.evaluate).toHaveBeenCalledTimes(2));
  receiverOf(page)({}, CHANGE);
  expect(timing.report()).toMatchObject({ observer_setup: 'timed-out', marks: [] });
});

test('can be cancelled while it is being set up', async () => {
  const { timing } = clocked();
  const page = fakePage();
  const late = held(page.binding);
  page.exposeBinding.mockReturnValue(late.promise);
  const setup = timing.observe(page);
  timing.retire('cancelled');
  late.release();
  await setup;
  expect(page.binding.dispose).toHaveBeenCalledOnce();
  expect(page.addInitScript).not.toHaveBeenCalled();
  receiverOf(page)({}, CHANGE);
  expect(timing.report()).toMatchObject({ observer_setup: 'cancelled', marks: [] });
});

test('takes no more marks once retired, and survives a page that cannot be cleaned up', async () => {
  const { timing } = clocked();
  const page = fakePage();
  page.evaluate.mockRejectedValue(new Error(SECRET));
  page.binding.dispose.mockRejectedValue(new Error(SECRET));
  page.script.dispose.mockImplementation(() => {
    throw new Error(SECRET);
  });
  await timing.observe(page);
  receiverOf(page)({}, CHANGE);
  timing.retire();
  timing.retire();
  receiverOf(page)({}, { ...CHANGE, selection: 2 });
  await new Promise((resolve) => setTimeout(resolve, 5));
  expect(page.binding.dispose).toHaveBeenCalledOnce();
  expect(timing.report()).toMatchObject({
    observer_setup: 'installed',
    marks: [{ mark: 'input-change', selection: 1 }],
  });
});

test('retires the timing of the previous case', async () => {
  const recorder = createRecorder({ io: io().sink });
  recorder.begin();
  const page = fakePage();
  const timing = await recorder.traceFolders(page);
  recorder.begin();
  receiverOf(page)({}, CHANGE);
  expect(timing.report().marks).toEqual([]);
});

test('calls Kernel unknown when its marks were ambiguous, whatever else arrived', () => {
  const { timing } = clocked();
  for (const mark of ['kernel-started', 'kernel-unknown', 'kernel-completed']) {
    timing.receive({ mark, selection: 1, page_ms: 1 });
  }
  timing.receive({ mark: 'kernel-completed', selection: 2, page_ms: 1 });
  expect(timing.report().selections.map(({ kernel }) => kernel)).toEqual([
    'unknown',
    'completed',
    'not-observed',
  ]);
});
