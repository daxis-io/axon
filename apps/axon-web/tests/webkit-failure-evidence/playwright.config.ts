import { defineConfig, devices } from '@playwright/test';

// Run only by check.mjs. The project is always called "webkit", whatever engine it runs, so the
// checks prove that recording follows the real engine and not the name.
const browser = process.env.AXON_EVIDENCE_CHECK_BROWSER ?? 'webkit';

export default defineConfig({
  testDir: '.',
  testMatch: /cases\.ts/,
  workers: 1,
  timeout: 30_000,
  reporter: 'json',
  projects: [
    {
      name: 'webkit',
      use:
        browser === 'webkit'
          ? { ...devices['Desktop Safari'] }
          : { ...devices['Desktop Chrome'], channel: 'chromium' },
    },
  ],
});
