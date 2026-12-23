import { expect, test } from '@playwright/test';

import { CASE_TITLES } from '../support/webkit-editor-timing-reporter.ts';

// Synthetic pages under the real case titles, so that the reporter treats them as the editor cases.
const [SIDECAR, REFUSED] = CASE_TITLES as [string, string];

test.describe('call that hangs', () => {
  test(REFUSED, async ({ page }) => {
    // Leaves room for a slow first page load, which took over 4 s on a hosted runner.
    test.setTimeout(15_000);
    await page.setContent('<p>ready</p>');
    // Waits for an input that never comes, so the call stays open as it does in the traced stall.
    await page.locator('#SENTINEL_SECRET').setInputFiles([]);
  });
});

test.describe('case that fails', () => {
  test(SIDECAR, async ({ page }) => {
    await page.setContent('<p>ready</p>');
    throw new Error('original failure: SENTINEL_SECRET');
  });
});

test.describe('case that passes', () => {
  test(REFUSED, async ({ page }) => {
    await page.setContent('<p>ready</p>');
    await expect(page.locator('p')).toHaveText('ready');
  });
});
