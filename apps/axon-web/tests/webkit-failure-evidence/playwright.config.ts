import { defineConfig, devices } from '@playwright/test';

// Run only by check.mjs. The project keeps the name the fixture is scoped to; the browser can be
// swapped so the wiring is checkable on a machine without WebKit.
const browser = process.env.AXON_EVIDENCE_CHECK_BROWSER ?? 'webkit';

export default defineConfig({
  testDir: '.',
  testMatch: /cases\.ts/,
  workers: 1,
  timeout: 30_000,
  projects: [
    {
      name: process.env.AXON_EVIDENCE_CHECK_PROJECT ?? 'webkit',
      use:
        browser === 'webkit'
          ? { ...devices['Desktop Safari'] }
          : { ...devices['Desktop Chrome'], channel: 'chromium' },
    },
  ],
});
