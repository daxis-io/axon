// Times the folder selections of one editor case, so that a timeout shows whether Kernel, the dialog
// or the assertion was late. Marks are fixed labels, a selection number and two clocks:
//
// - at_ms: when this process saw it, on the test's monotonic clock.
// - page_ms: when it happened in the page, on the page's monotonic clock. The two clocks start at
//   different times. A gap between two marks that is larger in at_ms than in page_ms was spent
//   delivering the mark, not producing it.
//
// Names, paths, file contents, query text and messages never leave the page.
//
// "not-observed" only means that no mark arrived. A Kernel that failed says "refused" or "cancelled".

import type { Page } from '@playwright/test';

const SELECTIONS = 3;
const MAX_MARKS = 40;
const BINDING = '__axonFolderTiming';

const PAGE_MARKS = [
  'page-ready',
  'input-change',
  'kernel-started',
  'kernel-completed',
  'kernel-refused',
  'kernel-cancelled',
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
  kernelMarks: {
    'axon.delta_kernel.snapshot.started': 'kernel-started',
    'axon.delta_kernel.snapshot': 'kernel-completed',
    'axon.delta_kernel.snapshot.refused': 'kernel-refused',
    'axon.delta_kernel.snapshot.cancelled': 'kernel-cancelled',
  } as Record<string, PageMark>,
  refusals: [
    ['dialog-refused-malformed', 'malformed task response'],
    ['dialog-refused-unsupported', 'table protocol/features are outside JSON operation tasks'],
  ] as [PageMark, string][],
};

// Runs in the page. It only listens: the input, Kernel and the dialog behave as they do without it.
function observePage({ binding, kernelMarks, refusals }: typeof PAGE_OPTIONS) {
  if (window !== window.top) return;
  const send = (window as unknown as Record<string, (mark: unknown) => Promise<void>>)[binding]!;
  const report = (mark: PageMark, selection: number, at: number) => {
    void send({ mark, selection, page_ms: Math.round(at) }).catch(() => {});
  };
  const changedAt: number[] = [];
  const settledAt: number[] = [];
  let stop = () => {};

  window.addEventListener(
    'change',
    ({ target: input }) => {
      if (!(input instanceof HTMLInputElement) || !input.hasAttribute('webkitdirectory')) return;
      stop();
      const at = performance.now();
      const selection = changedAt.push(at);
      report('input-change', selection, at);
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
          report('dialog-pending', selection, now);
          return;
        }
        observer.disconnect();
        settledAt[selection - 1] = now;
        const text = dialog.textContent ?? '';
        const outcome = dialog.querySelector('.cc-detected')
          ? 'dialog-accepted'
          : refusals.find(([, message]) => text.includes(message))?.[0];
        report(outcome ?? 'dialog-settled-other', selection, now);
      });
      observer.observe(dialog, { subtree: true, attributes: true, attributeFilter: ['disabled'] });
      stop = () => observer.disconnect();
    },
    true,
  );

  // A Kernel mark belongs to the selection that was open when it was made. Queries also use Kernel,
  // but only while no selection is open.
  new PerformanceObserver((list) => {
    for (const { name, startTime } of list.getEntries()) {
      const mark = kernelMarks[name];
      const selection = changedAt.filter((at) => at <= startTime).length;
      if (mark && selection && !(settledAt[selection - 1]! < startTime)) {
        report(mark, selection, startTime);
      }
    }
  }).observe({ entryTypes: ['mark'] });
  report('page-ready', 0, performance.now());
}

export type ObservablePage = {
  exposeBinding(...args: Parameters<Page['exposeBinding']>): Promise<unknown>;
  addInitScript(script: typeof observePage, options: typeof PAGE_OPTIONS): Promise<unknown>;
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
    async observe(page: ObservablePage) {
      await page.exposeBinding(BINDING, (_source, value) => this.receive(value));
      await page.addInitScript(observePage, PAGE_OPTIONS);
    },
    receive(value: unknown) {
      const { mark, selection, page_ms } = (value ?? {}) as Record<string, unknown>;
      const known = PAGE_MARKS.find((name) => name === mark);
      if (!known || typeof selection !== 'number' || typeof page_ms !== 'number') return;
      if (!Number.isInteger(selection) || !Number.isFinite(page_ms)) return;
      if (selection > SELECTIONS || selection < (known === 'page-ready' ? 0 : 1)) return;
      add({ mark: known, selection, page_ms });
    },
    report: () => ({
      page_observer: marks.some(({ mark }) => mark === 'page-ready') ? 'ready' : 'not-observed',
      selections: Array.from({ length: SELECTIONS }, (_, index) => {
        const selection = index + 1;
        return {
          selection,
          input: reached(selection, /^input-(?!change)/),
          change: reached(selection, /^input-change/) || 'observed',
          kernel: reached(selection, /^kernel-/),
          dialog: reached(selection, /^dialog-/),
          assertion: reached(selection, /^assertion-/),
        };
      }),
      marks: [...marks],
      marks_dropped: dropped,
    }),
  };
}
