import { execFileSync } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { subscribe } from 'node:diagnostics_channel';

import { expect, test } from '../support/webkit-failure-evidence.ts';

// Playwright starts each browser as a process-group leader.
let browserPid = 0;
subscribe('child_process', (message) => {
  const child = (message as { process: ChildProcess }).process;
  setImmediate(() => {
    if (child.spawnfile?.includes('ms-playwright')) browserPid = child.pid ?? 0;
  });
});

function killPageProcess() {
  execFileSync('pkill', ['-KILL', '-g', String(browserPid), '-f', 'WebProcess|type=renderer']);
}

test('passes', async ({ page }) => {
  await page.setContent('<p>ok</p>');
  await expect(page.locator('p')).toHaveText('ok');
});

test('worker trap', async ({ page }) => {
  await page.setContent('<p>ok</p>');
  await page.evaluate(() => {
    throw new Error(
      "child worker crashed (runtime): RuntimeError: access to a null reference (evaluating 'wasm.wasm_bindgen__invoke__h0123(arg0)') at https://127.0.0.1/src/wasm/axon_web_wasm.js:824:83?token=SENTINEL_SECRET",
    );
  });
});

test('page process lost', async ({ page }) => {
  await page.setContent('<p>ok</p>');
  const crashed = page.waitForEvent('crash');
  killPageProcess();
  await crashed;
  await page.evaluate(() => 1);
});

test('browser process lost', async ({ page }) => {
  await page.setContent('<p>ok</p>');
  process.kill(-browserPid, 'SIGKILL');
  await page.waitForTimeout(10_000);
});

// The checkpoint specs launch their own persistent WebKit context instead of using `page`.
test('persistent page process lost', async ({ page, playwright, browserName }, testInfo) => {
  expect(page.isClosed()).toBe(false);
  const context = await playwright[browserName].launchPersistentContext(
    testInfo.outputPath('profile'),
  );
  try {
    const persistentPage = context.pages()[0] ?? (await context.newPage());
    await persistentPage.setContent('<p>ok</p>');
    const crashed = persistentPage.waitForEvent('crash');
    killPageProcess();
    await crashed;
    await persistentPage.evaluate(() => 1);
  } finally {
    await context.close();
  }
});
