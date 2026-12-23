import { defineConfig } from '@playwright/test';

import { timedEngine } from '../support/webkit-editor-timing-reporter.ts';

const engine = timedEngine();
if (!engine) throw new Error('Set AXON_EDITOR_TIMING to webkit or chromium');

// Run by check.mjs. These cases fail on purpose, so the name keeps them out of every other config.
export default defineConfig({
  testDir: '.',
  testMatch: /cases\.ts$/,
  workers: 1,
  timeout: 30_000,
  projects: [{ name: engine, use: { browserName: engine as 'webkit' | 'chromium' } }],
});
