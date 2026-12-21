import { defineConfig, devices } from '@playwright/test';

// One named real-browser lane: Chromium, real OPFS, the shipping query worker. Firefox and WebKit
// spill qualification remain in the external-memory lane.
const baseURL = process.env.PLAYWRIGHT_BASE_URL ?? 'https://127.0.0.1:5180';
const port = new URL(baseURL).port || '443';

export default defineConfig({
  testDir: './tests',
  testMatch: /opfs-storage-fault-replay\.spec\.ts/,
  // Separate from test-results/: Playwright clears its output directory at the start of each run,
  // and the external-memory qualification runs in the same CI job right after this lane.
  outputDir: 'test-results-storage-fault-replay',
  preserveOutput: 'always',
  workers: 1,
  timeout: 10 * 60_000,
  use: {
    baseURL,
    ignoreHTTPSErrors: true,
  },
  projects: [
    {
      name: 'chromium',
      use: {
        ...devices['Desktop Chrome'],
        channel: 'chromium',
      },
    },
  ],
  webServer: {
    command: `AXON_BROWSER_MEMORY_EVIDENCE=1 npm run dev:server -- --port ${port} --strictPort`,
    url: baseURL,
    ignoreHTTPSErrors: true,
    reuseExistingServer: !process.env.CI,
    timeout: 60_000,
  },
});
