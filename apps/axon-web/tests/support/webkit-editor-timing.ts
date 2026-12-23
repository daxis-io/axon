import type { Page, TestInfo, test as playwrightTest } from '@playwright/test';

// Opt-in timing for the two local-folder cases that time out in WebKit while the dialog already
// contains the expected text. AXON_EDITOR_TIMING=webkit turns it on; without it no hook is registered.
//
// The page keeps its own notes: a 500 ms timer, folder selections and when known dialog texts came and
// went. It sends nothing while the case runs, because any command could wake a stalled page and hide
// the stall. A failed case is read once, after its outcome is settled and before the page closes.
// webkit-editor-timing-reporter.ts adds durations and writes the evidence file.
//
// A `-present` or `-absent` mark says whether a dialog's DOM text contains a phrase. It does not say
// that the phrase was visible.
//
// Only fixed labels and numbers leave the page. The timer itself could keep an idle page awake, so a
// case that passes with this on does not show that the stall is gone.

export const CASE_TITLES = [
  'opens a local Kernel sidecar snapshot through the editor',
  'keeps a local Delta folder open after refusing another folder',
];
export const PAGE_ATTACHMENT = 'webkit-editor-timing-page';

export const timedEngine = () =>
  ['webkit', 'chromium'].find((engine) => engine === process.env.AXON_EDITOR_TIMING);

const MAX_MARKS = 40;
const READ_TIMEOUT_MS = 1_500;
// Taken from the case's own time, so it is short. Setup normally takes a few milliseconds.
const SETUP_TIMEOUT_MS = 1_000;
const DIALOG_TEXTS = {
  parsed: 'Delta log parsed',
  malformed: 'malformed task response',
  unsupported: 'table protocol/features are outside JSON operation tasks',
};
const MARKS = [
  'folder-selected',
  ...Object.keys(DIALOG_TEXTS).flatMap((text) => [`${text}-present`, `${text}-absent`]),
];
const PAGE_OPTIONS = {
  key: '__axonEditorTiming',
  heartbeatMs: 500,
  maxMarks: MAX_MARKS,
  texts: Object.entries(DIALOG_TEXTS),
};

// Runs in the page, on every new document.
function observePage({ key, heartbeatMs, maxMarks, texts }: typeof PAGE_OPTIONS) {
  if (window !== window.top) return;
  const marks: { mark: string; selection: number; at_ms: number }[] = [];
  const present = new Set<string>();
  let selection = 0;
  let dropped = 0;
  let ticks = 0;
  let firstTick: number | null = null;
  let lastTick = performance.now();
  let longest = { start_ms: lastTick, end_ms: lastTick };

  const mark = (name: string) => {
    if (marks.length >= maxMarks) dropped++;
    else marks.push({ mark: name, selection, at_ms: performance.now() });
  };
  const longestUntil = (now: number) =>
    now - lastTick > longest.end_ms - longest.start_ms
      ? { start_ms: lastTick, end_ms: now }
      : longest;

  setInterval(() => {
    const now = performance.now();
    longest = longestUntil(now);
    lastTick = now;
    firstTick ??= now;
    ticks++;
  }, heartbeatMs);

  window.addEventListener(
    'change',
    ({ target }) => {
      if (!(target instanceof HTMLInputElement) || !target.hasAttribute('webkitdirectory')) return;
      selection++;
      mark('folder-selected');
    },
    { capture: true, passive: true },
  );

  new MutationObserver(() => {
    const dialogs = [...document.querySelectorAll('[role="dialog"]')];
    const content = dialogs.map((dialog) => dialog.textContent).join('\n');
    for (const [name, text] of texts) {
      if (content.includes(text!) === present.has(name!)) continue;
      if (present.delete(name!)) mark(`${name}-absent`);
      else {
        present.add(name!);
        mark(`${name}-present`);
      }
    }
  }).observe(document, { childList: true, subtree: true, characterData: true });

  Object.defineProperty(window, key, {
    value: () => {
      const now = performance.now();
      return {
        time_origin_ms: performance.timeOrigin,
        now_ms: now,
        ticks,
        first_tick_ms: firstTick,
        last_tick_ms: ticks ? lastTick : null,
        // Includes the gap that is still open, in case the timer had stopped.
        longest_gap: longestUntil(now),
        visibility: document.visibilityState,
        marks,
        marks_dropped: dropped,
      };
    },
  });
}

type PageState = {
  time_origin_ms: number;
  now_ms: number;
  ticks: number;
  first_tick_ms: number | null;
  last_tick_ms: number | null;
  longest_gap: { start_ms: number; end_ms: number };
  visibility: string;
  marks: { mark: string; selection: number; at_ms: number }[];
  marks_dropped: number;
};

type Setup = 'ready' | 'timed-out' | 'failed';

/** Never rejects. What `action` does after the limit is ignored. */
async function bounded<T>(action: () => Promise<T>, timeoutMs: number) {
  let timer: NodeJS.Timeout | undefined;
  const settled = (async () => action())().then(
    (value) => ({ status: 'done' as const, value }),
    () => ({ status: 'failed' as const }),
  );
  const limit = new Promise<{ status: 'timed-out' }>((resolve) => {
    timer = setTimeout(resolve, timeoutMs, { status: 'timed-out' });
  });
  const outcome = await Promise.race([settled, limit]);
  clearTimeout(timer);
  return outcome;
}

const count = (value: unknown) => (Number.isFinite(value) ? Math.round(value as number) : null);

/** Every *_at_ms and start_ms is wall-clock time, so that the reporter can put it on the case's clock. */
export type PageObservation = {
  /** Whether the observer was in place before the case began. */
  setup?: Setup;
  status: 'captured' | 'not-installed' | 'timed-out' | 'failed' | 'no-page';
  read_ms?: number;
  page_read_at_ms?: number | null;
  visibility?: string | null;
  ticks?: number | null;
  first_tick_at_ms?: number | null;
  last_tick_at_ms?: number | null;
  longest_gap?: { start_ms: number | null; duration_ms: number | null };
  marks?: { mark: string; selection: number; at_ms: number | null }[];
  marks_dropped?: number | null;
};

function reduce(state: PageState): PageObservation {
  const wall = (value: number | null) =>
    value === null ? null : count(state.time_origin_ms + value);
  return {
    status: 'captured',
    page_read_at_ms: wall(state.now_ms),
    visibility: ['visible', 'hidden'].find((known) => known === state.visibility) ?? null,
    ticks: count(state.ticks),
    first_tick_at_ms: wall(state.first_tick_ms),
    last_tick_at_ms: wall(state.last_tick_ms),
    longest_gap: {
      start_ms: wall(state.longest_gap.start_ms),
      duration_ms: count(state.longest_gap.end_ms - state.longest_gap.start_ms),
    },
    marks: state.marks
      .filter(({ mark, selection }) => MARKS.includes(mark) && Number.isInteger(selection))
      .slice(0, MAX_MARKS)
      .map(({ mark, selection, at_ms }) => ({ mark, selection, at_ms: wall(at_ms) })),
    marks_dropped: count(state.marks_dropped),
  };
}

export async function capturePage(
  page: Pick<Page, 'evaluate'> | undefined,
  timeoutMs = READ_TIMEOUT_MS,
): Promise<PageObservation> {
  if (!page) return { status: 'no-page' };
  const startedAt = performance.now();
  const read = async (): Promise<PageObservation> => {
    const state = await page.evaluate(
      (key) => (window as unknown as Record<string, (() => PageState) | undefined>)[key]?.(),
      PAGE_OPTIONS.key,
    );
    return state ? reduce(state) : { status: 'not-installed' };
  };
  const outcome = await bounded(read, timeoutMs);
  const observation = outcome.status === 'done' ? outcome.value : outcome;
  return { ...observation, read_ms: count(performance.now() - startedAt)! };
}

/** Nothing in these hooks may change whether a case runs or how it ends. */
export function registerEditorTiming(
  test: Pick<typeof playwrightTest, 'beforeEach' | 'afterEach'>,
  setupTimeoutMs = SETUP_TIMEOUT_MS,
): void {
  const engine = timedEngine();
  if (!engine) return;
  const isTimed = ({ title, project }: TestInfo) =>
    project.name === engine && CASE_TITLES.includes(title);
  let page: Page | undefined;
  let setup: Setup | undefined;

  test.beforeEach(async ({ context }, testInfo) => {
    page = undefined;
    setup = undefined;
    if (!isTimed(testInfo)) return;
    context.once('page', (opened) => {
      page = opened;
    });
    const { status } = await bounded(
      () => context.addInitScript(observePage, PAGE_OPTIONS),
      setupTimeoutMs,
    );
    setup = status === 'done' ? 'ready' : status;
  });

  // eslint-disable-next-line no-empty-pattern
  test.afterEach(async ({}, testInfo) => {
    if (!isTimed(testInfo) || testInfo.status === testInfo.expectedStatus) return;
    const body = JSON.stringify({ setup, ...(await capturePage(page)) });
    await testInfo
      .attach(PAGE_ATTACHMENT, { body, contentType: 'application/json' })
      .catch(() => {});
  });
}
