import { defineConfig, devices } from '@playwright/test';
import { basename, dirname, isAbsolute, resolve } from 'node:path';
import { existsSync, realpathSync } from 'node:fs';

const env = process.env;
const family = env.AXON_CALIBRATION_FAMILY;
if (!['actual', 'zero', 'maximum'].includes(env.AXON_CALIBRATION_OBSERVER_MODE ?? ''))
  throw new Error('explicit observer control mode required');
const role = env.AXON_CALIBRATION_ARM;
const dist = env.AXON_QUALIFY_DIST;
const fixture = env.AXON_CALIBRATION_FIXTURE;
const python = env.AXON_QUALIFY_PYTHON;
const receiptPath = env.AXON_QUALIFY_HTTP_RECEIPTS;
const outputPath = env.AXON_QUALIFY_OUTPUT;
const origin = new URL(env.PLAYWRIGHT_BASE_URL ?? 'http://127.0.0.1:4189');
if (
  env.AXON_CALIBRATION_BROWSER !== 'firefox' ||
  env.AXON_EDITOR_BROWSER_MATRIX !== undefined ||
  env.AXON_EDITOR_SMOKE_BROWSER !== undefined
)
  throw new Error('calibration requires exactly Firefox without inherited editor browser controls');
if (
  !['engine', 'product'].includes(family ?? '') ||
  ![`${family}-baseline`, `${family}-candidate`].includes(role ?? '') ||
  !dist ||
  !fixture ||
  !python ||
  !isAbsolute(python) ||
  !existsSync(python) ||
  !receiptPath ||
  !outputPath ||
  !env.AXON_QUALIFICATION_MARKERS ||
  !env.AXON_QUALIFICATION_ACKS ||
  origin.hostname !== '127.0.0.1' ||
  origin.protocol !== 'http:' ||
  !origin.port ||
  (family === 'engine' &&
    (!env.AXON_CALIBRATION_NATIVE_RESULT || !existsSync(env.AXON_CALIBRATION_NATIVE_RESULT)))
)
  throw new Error('calibration requires frozen arm, inputs, runtime, markers and loopback origin');

const output = resolve(realpathSync(dirname(resolve(outputPath))), basename(outputPath));
const receipts = resolve(realpathSync(dirname(resolve(receiptPath))), basename(receiptPath));
const overlaps = (a: string, b: string) =>
  a === b || a.startsWith(`${b}/`) || b.startsWith(`${a}/`);
const workerReload = env.TEST_WORKER_INDEX !== undefined && typeof process.send === 'function';
if (
  (!workerReload && (existsSync(output) || existsSync(receipts))) ||
  overlaps(output, receipts) ||
  [realpathSync(dist), realpathSync(fixture)].some(
    (input) => overlaps(output, input) || overlaps(receipts, input),
  )
)
  throw new Error('calibration output and HTTP receipt must be new, separate paths');

const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;
export default defineConfig({
  testDir: './tests',
  workers: 1,
  projects: [{ name: 'firefox', use: { ...devices['Desktop Firefox'], browserName: 'firefox' } }],
  testMatch: /calibration\.spec\.ts/,
  outputDir: output,
  retries: 0,
  timeout: 180_000,
  use: { baseURL: origin.origin, ignoreHTTPSErrors: true },
  webServer: {
    command: [
      python,
      '-E',
      '-s',
      '-B',
      resolve('../../tests/perf/serve_dist.py'),
      realpathSync(dist),
      origin.port,
      receipts,
    ]
      .map(quote)
      .join(' '),
    url: origin.origin,
    reuseExistingServer: false,
    timeout: 15_000,
  },
});
