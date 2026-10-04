import { defineConfig, devices } from '@playwright/test';

const baseURL = process.env.PLAYWRIGHT_BASE_URL ?? 'https://127.0.0.1:5173';
const liveTableUri = process.env.AXON_LIVE_PUBLIC_S3_TABLE_URI;
const liveRegion = process.env.AXON_LIVE_PUBLIC_S3_REGION;
const browserName = process.env.AXON_PUBLIC_S3_LIVE_BROWSER ?? 'chromium';
const browserDevices = {
  chromium: devices['Desktop Chrome'],
  firefox: devices['Desktop Firefox'],
  webkit: devices['Desktop Safari'],
} as const;
if (!(browserName in browserDevices)) throw new Error(`unknown public S3 live browser: ${browserName}`);

export default defineConfig({
  testDir: './tests',
  testMatch: /public-s3-live\.spec\.ts/,
  workers: 1,
  timeout: 90_000,
  use: {
    baseURL,
    ignoreHTTPSErrors: true,
  },
  projects: [
    { name: browserName, use: { ...browserDevices[browserName as keyof typeof browserDevices] } },
  ],
  webServer:
    liveTableUri && liveRegion
      ? {
          command: 'npm run dev',
          url: baseURL,
          ignoreHTTPSErrors: true,
          reuseExistingServer: !process.env.CI,
          timeout: 240_000,
        }
      : undefined,
});
