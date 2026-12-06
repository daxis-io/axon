import { defineConfig, devices } from '@playwright/test';

const baseURL = process.env.PLAYWRIGHT_BASE_URL ?? 'https://127.0.0.1:5173';
const deployed = process.env.PLAYWRIGHT_BASE_URL !== undefined;
const hostedQuery = /hosted public S3 checkpoint and range query$/;
const liveTableUri = process.env.AXON_LIVE_PUBLIC_S3_TABLE_URI;
const liveRegion = process.env.AXON_LIVE_PUBLIC_S3_REGION;

export default defineConfig({
  testDir: './tests',
  testMatch: /public-s3-live\.spec\.ts/,
  grepInvert: deployed ? undefined : hostedQuery,
  workers: 1,
  timeout: 90_000,
  use: {
    baseURL,
    ignoreHTTPSErrors: !deployed,
    ...(deployed ? { locale: 'en-US', serviceWorkers: 'block' } : {}),
  },
  projects: [{ name: 'chromium', use: { ...devices['Desktop Chrome'] } }],
  webServer:
    !deployed && liveTableUri && liveRegion
      ? {
          command: 'npm run dev',
          url: baseURL,
          ignoreHTTPSErrors: true,
          reuseExistingServer: !process.env.CI,
          timeout: 240_000,
        }
      : undefined,
});
