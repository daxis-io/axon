import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { mkdtempSync, mkdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

let root: string;
beforeEach(() => {
  vi.resetModules();
  root = mkdtempSync(join(tmpdir(), 'axon-calibration-config-'));
  for (const name of ['dist', 'fixture']) mkdirSync(join(root, name));
  for (const [name, value] of Object.entries({
    AXON_CALIBRATION_FAMILY: 'product',
    AXON_CALIBRATION_ARM: 'product-baseline',
    AXON_CALIBRATION_BROWSER: 'firefox',
    AXON_CALIBRATION_OBSERVER_MODE: 'actual',
    AXON_QUALIFY_DIST: join(root, 'dist'),
    AXON_CALIBRATION_FIXTURE: join(root, 'fixture'),
    AXON_QUALIFY_PYTHON: process.execPath,
    AXON_QUALIFY_HTTP_RECEIPTS: join(root, 'http.jsonl'),
    AXON_QUALIFY_OUTPUT: join(root, 'results'),
    AXON_QUALIFICATION_MARKERS: join(root, 'markers'),
    AXON_QUALIFICATION_ACKS: join(root, 'acks'),
    PLAYWRIGHT_BASE_URL: 'http://127.0.0.1:4189',
  }))
    vi.stubEnv(name, value);
  vi.stubEnv('AXON_EDITOR_BROWSER_MATRIX', undefined);
  vi.stubEnv('AXON_EDITOR_SMOKE_BROWSER', undefined);
});
afterEach(() => {
  vi.unstubAllEnvs();
  rmSync(root, { recursive: true });
});

it('freezes one Firefox project, one worker, and zero retries', async () => {
  const { default: config } = await import('../playwright.calibration.config');
  expect(config.workers).toBe(1);
  expect(config.retries).toBe(0);
  expect(config.projects).toHaveLength(1);
  expect(config.projects![0]!.use!.browserName).toBe('firefox');
});

it('refuses inherited editor matrix selection', async () => {
  vi.stubEnv('AXON_EDITOR_BROWSER_MATRIX', '1');
  await expect(import('../playwright.calibration.config')).rejects.toThrow();
});

it('refuses inherited editor browser selection', async () => {
  vi.stubEnv('AXON_EDITOR_SMOKE_BROWSER', 'chromium');
  await expect(import('../playwright.calibration.config')).rejects.toThrow();
});

it('requires the exact calibration browser identity', async () => {
  vi.stubEnv('AXON_CALIBRATION_BROWSER', undefined);
  await expect(import('../playwright.calibration.config')).rejects.toThrow();
  vi.resetModules();
  vi.stubEnv('AXON_CALIBRATION_BROWSER', 'chromium');
  await expect(import('../playwright.calibration.config')).rejects.toThrow();
});
