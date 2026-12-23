import { expect, test, type Page } from '@playwright/test';

import { CASE_TITLES, registerEditorTiming } from '../support/webkit-editor-timing.ts';

// Synthetic pages under the real case titles, so that they take the same path as the editor cases.
const [SIDECAR, REFUSED] = CASE_TITLES as [string, string];

registerEditorTiming(test);

async function openDialog(page: Page, onChange: string) {
  await page.route('https://editor-timing.test/', (route) =>
    route.fulfill({
      contentType: 'text/html',
      body: `<div role="dialog"><input type="file" webkitdirectory><p></p></div>
        <script>
          const show = (text) => { document.querySelector('p').textContent = text; };
          document.querySelector('input').addEventListener('change', () => { ${onChange} });
        </script>`,
    }),
  );
  await page.goto('https://editor-timing.test/');
  await page
    .locator('input')
    .evaluate((input) => input.dispatchEvent(new Event('change', { bubbles: true })));
}

test.describe('delayed timer and text', () => {
  test(REFUSED, async ({ page }) => {
    // Leaves room for a slow first page load, which took over 4 s on a hosted runner.
    test.setTimeout(15_000);
    await openDialog(
      page,
      `setTimeout(() => {
        const until = performance.now() + 2000;
        while (performance.now() < until);
        show('malformed task response SENTINEL_SECRET');
      }, 700);`,
    );
    await expect(page.locator('p')).toHaveText('never shown', { timeout: 60_000 });
  });
});

test.describe('page that never answers', () => {
  test(SIDECAR, async ({ page }) => {
    await openDialog(page, 'setTimeout(() => { for (;;); }, 200);');
    await new Promise((resolve) => setTimeout(resolve, 500));
    throw new Error('original failure: blocked page');
  });
});

test.describe('page that is gone', () => {
  test(SIDECAR, async ({ page }) => {
    await openDialog(page, '');
    await page.close();
    throw new Error('original failure: closed page');
  });
});

// The case must run and end on its own, whatever becomes of the probe's setup.
const setups: [string, () => Promise<never>][] = [
  ['setup that never answers', () => new Promise(() => {})],
  [
    'setup that fails late',
    () =>
      new Promise((_resolve, reject) => {
        setTimeout(reject, 1_200, new Error('late setup SENTINEL_SECRET'));
      }),
  ],
  [
    'setup that throws',
    () => {
      throw new Error('setup SENTINEL_SECRET');
    },
  ],
];
for (const [name, addInitScript] of setups) {
  test.describe(name, () => {
    test.use({
      context: async ({ context }, use) => {
        context.addInitScript = addInitScript;
        await use(context);
      },
    });

    test(REFUSED, async ({ page }) => {
      await openDialog(page, `show('Delta log parsed');`);
      await expect(page.locator('p')).toHaveText('Delta log parsed');
      // Outlasts the late failure.
      await new Promise((resolve) => setTimeout(resolve, 500));
    });

    test(SIDECAR, async ({ page }) => {
      await openDialog(page, '');
      throw new Error(`original failure: ${name}`);
    });
  });
}

test.describe('passing case', () => {
  test(REFUSED, async ({ page }) => {
    await openDialog(page, `show('Delta log parsed');`);
    await expect(page.locator('p')).toHaveText('Delta log parsed');
  });
});
