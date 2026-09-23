import { defineConfig } from '@playwright/test';
import { basename, dirname, isAbsolute, resolve } from 'node:path';
import { existsSync, realpathSync } from 'node:fs';
import editorConfig from './playwright.editor-smoke.config.ts';

// Qualification owns its server. Never silently attach to a development server.
const dist = process.env.AXON_QUALIFY_DIST;
const receipts = process.env.AXON_QUALIFY_HTTP_RECEIPTS;
const outputDir = process.env.AXON_QUALIFY_OUTPUT;
const fixture = process.env.AXON_CHECKPOINT_TAIL_FIXTURE;
const origin = new URL(process.env.PLAYWRIGHT_BASE_URL ?? 'http://127.0.0.1:4189');
if (
  !dist ||
  !fixture ||
  !receipts ||
  !outputDir ||
  origin.hostname !== '127.0.0.1' ||
  origin.protocol !== 'http:' ||
  !origin.port
) {
  throw new Error(
    'qualification requires dist, new HTTP receipts/output and an explicit HTTP loopback port',
  );
}
// Playwright recursively clears outputDir. Admit only a new direct child of an
// existing directory, and keep the exclusive HTTP receipt outside that subtree.
const output = resolve(realpathSync(dirname(resolve(outputDir))), basename(outputDir));
const receipt = resolve(realpathSync(dirname(resolve(receipts))), basename(receipts));
const overlaps = (a: string, b: string) =>
  a === b || a.startsWith(`${b}/`) || b.startsWith(`${a}/`);
// Playwright reloads config in its workers after creating these paths. Only the
// parent performs destructive output setup; workers must retain overlap checks.
const workerReload =
  process.env.TEST_WORKER_INDEX !== undefined && typeof process.send === 'function';
if (
  (!workerReload && (existsSync(output) || existsSync(receipt))) ||
  overlaps(receipt, output) ||
  [realpathSync(dist), realpathSync(fixture)].some(
    (input) => overlaps(output, input) || overlaps(receipt, input),
  )
) {
  throw new Error('qualification output and HTTP receipt must be new, separate paths');
}
const mode = process.env.AXON_QUALIFY_OVERHEAD_MODE;
const capture = process.env.AXON_QUALIFY_CAPTURE_IPC;
const python = process.env.AXON_QUALIFY_PYTHON;
if (mode && (!python || !isAbsolute(python))) {
  throw new Error('overhead studies require an absolute pinned Python executable');
}
const probe = process.env.AXON_QUALIFY_PROBE;
const markers = process.env.AXON_QUALIFICATION_MARKERS;
const acks = process.env.AXON_QUALIFICATION_ACKS;
if (
  process.env.AXON_QUALIFY_CHECKPOINT_TAIL !== '1' ||
  (mode === undefined
    ? capture !== '1'
    : mode === 'total-off'
      ? capture !== '0' || probe !== '0' || markers !== undefined || acks !== undefined
      : mode === 'total-on'
        ? capture !== '1' || probe !== '1' || !markers || !acks
        : mode === 'capture-only'
          ? capture !== '1' || probe !== '0' || markers !== undefined || acks !== undefined
          : true)
) {
  throw new Error(
    'qualification requires complete IPC capture or an exact total-on/total-off/capture-only instrumentation arm',
  );
}
const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
export default defineConfig({
  ...editorConfig,
  outputDir: output,
  retries: 0,
  grep: /qualifies the pinned checkpoint-tail latest query/,
  use: { ...editorConfig.use, baseURL: origin.origin },
  webServer: {
    command: [
      python ?? 'python3',
      '-E',
      '-s',
      '-B',
      resolve('../../tests/perf/serve_dist.py'),
      realpathSync(dist),
      origin.port,
      receipt,
    ]
      .map(quote)
      .join(' '),
    url: origin.origin,
    reuseExistingServer: false,
    timeout: 15_000,
  },
});
