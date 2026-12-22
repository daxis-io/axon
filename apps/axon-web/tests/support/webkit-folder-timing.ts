// Times the folder selections of one editor case, so that a timeout shows whether Kernel, the dialog
// or the assertion was late. Marks are fixed labels, a selection number and two clocks:
//
// - at_ms: when this process saw it, on the test's monotonic clock.
// - page_ms: when it happened in the page, on the page's monotonic clock. The two clocks start at
//   different times. A gap between two marks that is larger in at_ms than in page_ms was spent
//   delivering the mark, not producing it.
//
// The clocks are never combined. Names, paths, file contents, query text and messages never leave the
// page.
//
// Kernel marks count only when they carry the number that the editor gave to this folder open. Kernel
// work for a query has no such number and is ignored, even while a folder is open. "unknown" means
// that the marks could not be tied to one folder open. "not-observed" means that no mark arrived; a
// Kernel that failed says "refused" or "cancelled".

import type { Page } from '@playwright/test';

const SELECTIONS = 3;
const MAX_MARKS = 40;
const BINDING = '__axonFolderTiming';
const STOP_EVENT = 'axon-folder-timing-stop';
const FOLDER_OPEN = 'axon.local_delta.folder_open';

const PAGE_MARKS = [
  'page-ready',
  'input-change',
  'kernel-started',
  'kernel-completed',
  'kernel-refused',
  'kernel-cancelled',
  'kernel-unknown',
  'dialog-pending',
  'dialog-accepted',
  'dialog-refused-malformed',
  'dialog-refused-unsupported',
  'dialog-settled-other',
] as const;
type PageMark = (typeof PAGE_MARKS)[number];
type TestMark =
  | 'input-requested'
  | 'input-returned'
  | 'input-failed'
  | 'assertion-started'
  | 'assertion-passed'
  | 'assertion-failed';
type Mark = { mark: PageMark | TestMark; selection: number; at_ms: number; page_ms?: number };

// The messages stay in the page: only the label of the one that matched is reported.
const PAGE_OPTIONS = {
  binding: BINDING,
  stopEvent: STOP_EVENT,
  folderOpen: FOLDER_OPEN,
  kernelSteps: {
    [`${FOLDER_OPEN}.kernel_started`]: 'kernel-started',
    [`${FOLDER_OPEN}.kernel_completed`]: 'kernel-completed',
    [`${FOLDER_OPEN}.kernel_refused`]: 'kernel-refused',
    [`${FOLDER_OPEN}.kernel_cancelled`]: 'kernel-cancelled',
  } as Record<string, PageMark>,
  refusals: [
    ['dialog-refused-malformed', 'malformed task response'],
    ['dialog-refused-unsupported', 'table protocol/features are outside JSON operation tasks'],
  ] as [PageMark, string][],
};

// Runs in the page. It only listens: the input, Kernel and the dialog behave as they do without it.
function observePage({
  binding,
  stopEvent,
  folderOpen,
  kernelSteps,
  refusals,
}: typeof PAGE_OPTIONS) {
  const send = (window as unknown as Record<string, unknown>)[binding];
  if (window !== window.top || typeof send !== 'function') return;
  const listening = new AbortController();
  const { signal } = listening;
  const stop = () => listening.abort();
  window.addEventListener(stopEvent, stop, { signal });
  const report = async (mark: PageMark, selection: number, at: number) => {
    if (signal.aborted) return;
    try {
      await (send as (mark: unknown) => Promise<void>)({
        mark,
        selection,
        page_ms: Math.round(at),
      });
    } catch {
      stop();
    }
  };
  const isFolderInput = (target: EventTarget | null): target is HTMLInputElement =>
    target instanceof HTMLInputElement && target.hasAttribute('webkitdirectory');
  const latestOpen = () => {
    const mark = performance.getEntriesByName(folderOpen, 'mark').at(-1) as PerformanceMark;
    return Number(mark?.detail?.open ?? 0);
  };

  let selection = 0;
  let openBefore = 0;
  let unwatch = () => {};
  signal.addEventListener('abort', () => unwatch());
  // What each folder open belongs to, and the last Kernel step seen for it.
  const opens = new Map<number, { selection: number; step?: PageMark }>();

  window.addEventListener(
    'change',
    ({ target: input }) => {
      if (!isFolderInput(input)) return;
      unwatch();
      const current = ++selection;
      openBefore = latestOpen();
      void report('input-change', current, performance.now());
      const dialog = input.closest('[role="dialog"]');
      if (!dialog) return;
      // The dialog disables its input while it opens a folder, and shows the outcome when it
      // enables it again. Until then it may still show the outcome of the previous selection.
      let pending = false;
      const observer = new MutationObserver(() => {
        if (input.disabled === pending) return;
        const now = performance.now();
        if (!pending) {
          pending = true;
          void report('dialog-pending', current, now);
          return;
        }
        observer.disconnect();
        const text = dialog.textContent ?? '';
        const outcome = dialog.querySelector('.cc-detected')
          ? 'dialog-accepted'
          : refusals.find(([, message]) => text.includes(message))?.[0];
        void report(outcome ?? 'dialog-settled-other', current, now);
      });
      observer.observe(dialog, { subtree: true, attributes: true, attributeFilter: ['disabled'] });
      unwatch = () => observer.disconnect();
    },
    { capture: true, signal },
  );
  // The editor numbers the open while it handles this same event, so exactly one new number between
  // the two listeners is this selection's.
  window.addEventListener(
    'change',
    ({ target }) => {
      if (!isFolderInput(target)) return;
      const open = latestOpen();
      if (open === openBefore + 1) opens.set(open, { selection });
      else void report('kernel-unknown', selection, performance.now());
    },
    { signal },
  );

  const steps = new PerformanceObserver((list) => {
    for (const entry of list.getEntries()) {
      const step = kernelSteps[entry.name];
      const open = opens.get(Number((entry as PerformanceMark).detail?.open));
      if (!step || !open) continue;
      // One start and then one end. Anything else cannot be told apart.
      const expected = step === 'kernel-started' ? undefined : 'kernel-started';
      void report(
        open.step === expected ? step : 'kernel-unknown',
        open.selection,
        entry.startTime,
      );
      open.step = step;
    }
  });
  steps.observe({ entryTypes: ['mark'] });
  signal.addEventListener('abort', () => steps.disconnect());
  void report('page-ready', 0, performance.now());
}

type Registration = { dispose(): Promise<void> };
export type ObservablePage = {
  exposeBinding(...args: Parameters<Page['exposeBinding']>): Promise<Registration>;
  addInitScript(script: typeof observePage, options: typeof PAGE_OPTIONS): Promise<Registration>;
  evaluate(stop: (event: string) => void, event: string): Promise<unknown>;
};

export type FolderSteps = {
  /** Runs the action that gives the next folder to the page. */
  select<T>(action: () => Promise<T>): Promise<T>;
  /** Runs the assertion that waits for the outcome of the current folder. */
  assert<T>(action: () => Promise<T>): Promise<T>;
};

export const untimedFolders: FolderSteps = {
  select: (action) => action(),
  assert: (action) => action(),
};

export function createFolderTiming(now: () => number) {
  const marks: Mark[] = [];
  let dropped = 0;
  let current = 0;
  let setup: 'pending' | 'installed' | 'failed' | 'timed-out' | 'cancelled' = 'pending';
  let setupStartedAt = 0;
  let setupMs: number | undefined;
  let retired = false;
  let observed: ObservablePage | undefined;
  const registrations: Registration[] = [];

  function remove(registration: Registration) {
    // In the background and in any order: the page may be stuck, closed or never have loaded.
    const quietly = async (action: () => Promise<unknown> | undefined) => {
      await Promise.resolve()
        .then(action)
        .catch(() => {});
    };
    void quietly(() =>
      observed?.evaluate((event) => void dispatchEvent(new Event(event)), STOP_EVENT),
    );
    void quietly(() => registration.dispose());
  }

  function keep(registration: Registration) {
    if (retired) remove(registration);
    else registrations.push(registration);
  }

  function add(mark: Omit<Mark, 'at_ms'>) {
    if (marks.length >= MAX_MARKS) dropped++;
    else marks.push({ ...mark, at_ms: now() });
  }

  async function timed<T>(
    [started, succeeded, failed]: [TestMark, TestMark, TestMark],
    action: () => Promise<T>,
  ) {
    const selection = current;
    add({ mark: started, selection });
    try {
      const result = await action();
      add({ mark: succeeded, selection });
      return result;
    } catch (error) {
      add({ mark: failed, selection });
      throw error;
    }
  }

  // The last mark of a kind says how far it got.
  function reached(selection: number, kind: RegExp) {
    const last = marks
      .filter((mark) => mark.selection === selection && kind.test(mark.mark))
      .at(-1);
    return last?.mark.replace(kind, '') ?? 'not-observed';
  }

  return {
    select<T>(action: () => Promise<T>) {
      current++;
      return timed(['input-requested', 'input-returned', 'input-failed'], action);
    },
    assert<T>(action: () => Promise<T>) {
      return timed(['assertion-started', 'assertion-passed', 'assertion-failed'], action);
    },
    // Setup can finish after it was given up on. Whatever it registered by then is removed again.
    async observe(page: ObservablePage) {
      observed = page;
      setupStartedAt = now();
      try {
        keep(await page.exposeBinding(BINDING, (_source, value) => this.receive(value)));
        if (retired) return;
        keep(await page.addInitScript(observePage, PAGE_OPTIONS));
        if (!retired) setup = 'installed';
      } catch {
        this.retire('failed');
      } finally {
        setupMs ??= now() - setupStartedAt;
      }
    },
    /** Takes no more marks from the page, and stops and removes what was put there. Never waits. */
    retire(reason: 'failed' | 'timed-out' | 'cancelled' = 'cancelled') {
      if (retired) return;
      retired = true;
      if (setup === 'pending') setup = reason;
      setupMs ??= now() - setupStartedAt;
      registrations.splice(0).forEach(remove);
    },
    receive(value: unknown) {
      if (retired) return;
      const { mark, selection, page_ms } = (value ?? {}) as Record<string, unknown>;
      const known = PAGE_MARKS.find((name) => name === mark);
      if (!known || typeof selection !== 'number' || typeof page_ms !== 'number') return;
      if (!Number.isInteger(selection) || !Number.isFinite(page_ms)) return;
      if (selection > SELECTIONS || selection < (known === 'page-ready' ? 0 : 1)) return;
      add({ mark: known, selection, page_ms });
    },
    report: () => ({
      observer_setup: setup,
      observer_setup_ms: setupMs ?? null,
      page_observer: marks.some(({ mark }) => mark === 'page-ready') ? 'ready' : 'not-observed',
      selections: Array.from({ length: SELECTIONS }, (_, index) => {
        const selection = index + 1;
        return {
          selection,
          input: reached(selection, /^input-(?!change)/),
          change: reached(selection, /^input-change/) || 'observed',
          kernel: marks.some(
            (mark) => mark.selection === selection && mark.mark === 'kernel-unknown',
          )
            ? 'unknown'
            : reached(selection, /^kernel-/),
          dialog: reached(selection, /^dialog-/),
          assertion: reached(selection, /^assertion-/),
        };
      }),
      marks: [...marks],
      marks_dropped: dropped,
    }),
  };
}
