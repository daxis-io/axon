import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { cpus, loadavg } from 'node:os';
import { basename, dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import type {
  FullConfig,
  Reporter,
  TestCase,
  TestResult,
  TestStep,
} from '@playwright/test/reporter';

import {
  CASE_TITLES,
  PAGE_ATTACHMENT,
  timedEngine,
  type PageObservation,
} from './webkit-editor-timing.ts';

// Add with `--reporter=list,./tests/support/webkit-editor-timing-reporter.ts`. It runs outside the
// test worker and only reads what Playwright already reports. For each timed case it prints one line
// and rewrites webkit-editor-timing.json in the output directory. It states times, not causes.

const BUILD_WASM_PATH = fileURLToPath(
  new URL('../../src/wasm/axon_web_wasm_bg.wasm', import.meta.url),
);
const SLOW_STEP_MS = 1_000;
const MAX_STEPS = 60;
const LIFECYCLE_STEP =
  /^(?:Before Hooks|After Hooks|Worker Cleanup|(?:Fixture "|Launch |Close )?(?:browser|context|page)"?)$/;
// Names the call without its arguments.
const API_STEP = /^(?:Set input files|Wait for event|Navigate|Click|Fill|Press|Evaluate)\b/;
const CATEGORIES = ['hook', 'fixture', 'expect', 'pw:api', 'test.step', 'test.attach'];
const STATUSES = ['passed', 'failed', 'timedOut', 'skipped', 'interrupted'];

const nodeIo = {
  digest: (path: string) => createHash('sha256').update(readFileSync(path)).digest('hex'),
  write: (path: string, body: string) => {
    mkdirSync(dirname(path), { recursive: true });
    writeFileSync(path, body);
  },
  log: (line: string) => console.log(line),
};

function attempt<T>(action: () => T): T | null {
  try {
    return action();
  } catch {
    return null;
  }
}

/** Keeps lifecycle, slow, failed and unfinished steps. Titles can hold URLs and paths. */
function reduceSteps(steps: TestStep[], origin: number) {
  const kept: {
    step: string;
    line?: number;
    start_ms: number;
    duration_ms: number | null;
    failed?: true;
  }[] = [];
  const visit = (step: TestStep) => {
    const lifecycle = LIFECYCLE_STEP.test(step.title);
    if (lifecycle || step.error || step.duration < 0 || step.duration >= SLOW_STEP_MS) {
      const { file, line } = step.location ?? {};
      kept.push({
        step: lifecycle
          ? step.title
          : (API_STEP.exec(step.title)?.[0] ??
            CATEGORIES.find((category) => category === step.category) ??
            'other'),
        ...(file && basename(file) === 'editor-smoke.spec.ts' ? { line } : {}),
        start_ms: step.startTime.getTime() - origin,
        duration_ms: step.duration < 0 ? null : step.duration,
        ...(step.error ? { failed: true } : {}),
      });
    }
    step.steps.forEach(visit);
  };
  steps.forEach(visit);
  return { steps: kept.slice(0, MAX_STEPS), steps_dropped: Math.max(0, kept.length - MAX_STEPS) };
}

function readPage(result: TestResult, expected: boolean, origin: number) {
  if (expected) return { status: 'not-requested' };
  const body = result.attachments.find(({ name }) => name === PAGE_ATTACHMENT)?.body;
  if (!body) return { status: 'missing' };
  const page = JSON.parse(body.toString('utf8')) as PageObservation;
  const relative = (value?: number | null) => (value == null ? null : value - origin);
  if (page.status !== 'captured') return page;
  return {
    ...page,
    page_read_at_ms: relative(page.page_read_at_ms),
    first_tick_at_ms: relative(page.first_tick_at_ms),
    last_tick_at_ms: relative(page.last_tick_at_ms),
    longest_gap: { ...page.longest_gap, start_ms: relative(page.longest_gap?.start_ms) },
    marks: page.marks?.map((mark) => ({ ...mark, at_ms: relative(mark.at_ms) })),
  };
}

type After = { until: 'next-case' | 'run-end'; duration_ms: number };

export default class EditorTimingReporter implements Reporter {
  private readonly engine = timedEngine();
  private readonly io: typeof nodeIo;
  private readonly cases: ({ after: After | null } & Record<string, unknown>)[] = [];
  private outputPath = '';
  private digest: string | null = null;
  // The last timed case, until something follows it. A browser that is slow to close shows up here.
  private waiting: { index: number; endedAt: number } | undefined;

  constructor({ io = nodeIo }: { io?: typeof nodeIo } = {}) {
    this.io = io;
  }

  printsToStdio() {
    return false;
  }

  onBegin(config: FullConfig) {
    if (!this.engine) return;
    this.outputPath = join(config.projects[0]!.outputDir, 'webkit-editor-timing.json');
    this.digest = attempt(() => this.io.digest(BUILD_WASM_PATH));
    this.write();
  }

  onTestBegin() {
    this.followed('next-case');
  }

  onTestEnd(test: TestCase, result: TestResult) {
    const title = CASE_TITLES.find((known) => known === test.title);
    if (!this.engine || !title || test.parent.project()?.name !== this.engine) return;
    const endedAt = Date.now();
    const origin = result.startTime.getTime();
    const evidence = {
      title,
      engine: this.engine,
      retry: result.retry,
      status: STATUSES.find((status) => status === result.status) ?? null,
      duration_ms: result.duration,
      wall_ms: endedAt - origin,
      after: null,
      ...attempt(() => reduceSteps(result.steps, origin)),
      page: attempt(() => readPage(result, result.status === test.expectedStatus, origin)) ?? {
        status: 'missing',
      },
      runner: { load_1m: Number(loadavg()[0]!.toFixed(2)), cpus: cpus().length },
    };
    this.waiting = { index: this.cases.push(evidence) - 1, endedAt };
    attempt(() => this.io.log(`\neditor timing ${JSON.stringify(evidence)}`));
    this.write();
  }

  onEnd() {
    this.followed('run-end');
  }

  private followed(until: After['until']) {
    if (!this.waiting) return;
    const { index, endedAt } = this.waiting;
    this.waiting = undefined;
    this.cases[index]!.after = { until, duration_ms: Date.now() - endedAt };
    this.write();
  }

  private write() {
    const evidence = {
      // 1 called the text marks `-shown` and `-gone`.
      schema_version: 2,
      commit: /^[0-9a-f]{40}$/.exec(process.env.GITHUB_SHA ?? '')?.[0] ?? null,
      wasm: {
        // The local build that the dev server should serve. Nothing here observes the loaded bytes.
        expected_build_sha256: this.digest,
        loaded_sha256: 'unknown',
      },
      // Case times are in ms from the start of the case.
      cases: this.cases,
    };
    attempt(() => this.io.write(this.outputPath, `${JSON.stringify(evidence, null, 2)}\n`));
  }
}
