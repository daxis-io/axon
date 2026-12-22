import type { EventEmitter } from 'node:events';
import { mkdirSync } from 'node:fs';

import type {
  BrowserContext,
  Page,
  PlaywrightWorkerArgs,
  PlaywrightWorkerOptions,
  TestInfo,
} from '@playwright/test';

import { createEvidenceTest, expect } from '../support/webkit-failure-evidence.ts';
import { closeOwnedBrowser } from './force.ts';

const test = createEvidenceTest(
  process.env.AXON_EVIDENCE_CHECK_ENGINE === 'chromium' ? 'chromium' : 'webkit',
);

const TRAP =
  "child worker crashed (runtime): RuntimeError: access to a null reference (evaluating 'wasm.wasm_bindgen__convert__closures_____invoke__h0123456789abcdef(arg0)') at https://127.0.0.1/src/wasm/axon_web_wasm.js:824:83?token=SENTINEL_SECRET";

// Starts the way the checkpoint specs do on WebKit: its own persistent context, closed in `finally`.
// These cases do not request `page`, so no other browser runs.
async function inPersistentContext(
  {
    playwright,
    browserName,
  }: Pick<PlaywrightWorkerArgs & PlaywrightWorkerOptions, 'playwright' | 'browserName'>,
  testInfo: TestInfo,
  body: (page: Page, context: BrowserContext) => Promise<void>,
) {
  const context = await playwright[browserName].launchPersistentContext(
    testInfo.outputPath('profile'),
  );
  try {
    await body(context.pages()[0] ?? (await context.newPage()), context);
  } finally {
    await context.close();
  }
}

test('passes', async ({ playwright, browserName }, testInfo) => {
  await inPersistentContext({ playwright, browserName }, testInfo, async (page) => {
    await page.setContent('<p>ok</p>');
    await expect(page.locator('p')).toHaveText('ok');
  });
});

test('trap without loading WASM', async ({ playwright, browserName }, testInfo) => {
  await inPersistentContext({ playwright, browserName }, testInfo, async (page) => {
    await page.evaluate((message) => {
      throw new Error(message);
    }, TRAP);
  });
});

test('trap after different WASM was served', async ({ playwright, browserName }, testInfo) => {
  await inPersistentContext({ playwright, browserName }, testInfo, async (page) => {
    await page.route('https://axon.test/**', (route) =>
      route.fulfill(
        route.request().url().endsWith('.wasm')
          ? { contentType: 'application/wasm', body: Buffer.from('0061736d01000000', 'hex') }
          : { contentType: 'text/html', body: '<p>ok</p>' },
      ),
    );
    await page.goto('https://axon.test/');
    await page.evaluate(async (message) => {
      await WebAssembly.compileStreaming(fetch('/src/wasm/axon_web_wasm_bg.wasm'));
      throw new Error(message);
    }, TRAP);
  });
});

test('persistent page close', async ({ playwright, browserName }, testInfo) => {
  await inPersistentContext({ playwright, browserName }, testInfo, async (page) => {
    await page.close();
    await page.evaluate(() => 1);
  });
});

// Simulated: the page is real and stays alive, and only Playwright's `crash` event is emitted.
// WebKit offers no supported way to crash a page, and Playwright's internal crash command stalls on
// Linux WebKit. This checks that a crash event on a real page is recorded, not that WebKit sends one.
function simulateCrashEvent(page: Page): never {
  (page as unknown as EventEmitter).emit('crash', page);
  throw new Error('failed after a simulated crash event');
}

test('persistent page simulated crash event', async ({ playwright, browserName }, testInfo) => {
  await inPersistentContext({ playwright, browserName }, testInfo, async (page) => {
    simulateCrashEvent(page);
  });
});

test('persistent browser exit', async ({ playwright, browserName }, testInfo) => {
  await inPersistentContext({ playwright, browserName }, testInfo, async (page, context) => {
    await closeOwnedBrowser(context);
    await page.evaluate(() => 1);
  });
});

test('default page simulated crash event', async ({ page }) => {
  simulateCrashEvent(page);
});

test('default page trap', async ({ page }) => {
  await page.evaluate((message) => {
    throw new Error(message);
  }, TRAP);
});

test('unwritable evidence file', async ({ browserName }, testInfo) => {
  expect(browserName).toBeTruthy();
  // Block only the evidence file. Playwright itself still needs the output directory.
  mkdirSync(testInfo.outputPath('webkit-failure.json'));
  throw new Error('original failure');
});

test('https://user:SENTINEL_SECRET@example.test/', async ({ browserName }) => {
  throw new Error(`Authorization: Bearer SENTINEL_SECRET ${browserName}`);
});
