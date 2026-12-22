import type { EventEmitter } from 'node:events';
import { mkdirSync } from 'node:fs';

import type {
  BrowserContext,
  Locator,
  Page,
  PlaywrightWorkerArgs,
  PlaywrightWorkerOptions,
  TestInfo,
} from '@playwright/test';

import { createEvidenceTest, expect } from '../support/webkit-failure-evidence.ts';
import type { FolderSteps } from '../support/webkit-folder-timing.ts';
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

// A stand-in for the local folder dialog. It has a folder input and makes the marks the editor
// makes, in the editor's order, but no Kernel runs. The editor suite covers the real path.
const FOLDER_DIALOG = `<div role="dialog"><input type="file" multiple webkitdirectory><p></p></div>
<script>
  const input = document.querySelector('input');
  const text = document.querySelector('p');
  const mark = (state) => performance.mark('axon.delta_kernel.snapshot' + state);
  const pause = () => new Promise((resolve) => setTimeout(resolve, 20));
  const outcomes = [
    ['', '<span class="cc-detected">Delta log parsed</span>'],
    ['.refused', 'malformed task response SENTINEL_SECRET'],
    ['.never'],
  ];
  mark('.started');
  input.addEventListener('change', async () => {
    const [state, html] = outcomes.shift();
    input.disabled = true;
    await pause();
    mark('.started');
    await pause();
    if (!html) return;
    mark(state);
    await pause();
    text.innerHTML = html;
    input.disabled = false;
    await pause();
    mark('.refused');
  });
</script>`;

// Not `setInputFiles`: on WebKit it can miss the event it waits for when given a folder, and then it
// hangs until the case times out. These cases must not depend on that.
const chooseFolder = (input: Locator) =>
  input.evaluate((element: HTMLInputElement) => {
    const transfer = new DataTransfer();
    transfer.items.add(new File(['SENTINEL_SECRET'], 'SENTINEL_SECRET.json'));
    element.files = transfer.files;
    element.dispatchEvent(new Event('change', { bubbles: true }));
  });

async function selectFolders(page: Page, folders: FolderSteps, last: string[]) {
  await page.route('https://axon.test/', (route) =>
    route.fulfill({ contentType: 'text/html', body: FOLDER_DIALOG }),
  );
  await page.goto('https://axon.test/');
  for (const text of ['Delta log parsed', 'malformed task response', ...last]) {
    await folders.select(() => chooseFolder(page.locator('input')));
    await folders.assert(() => expect(page.locator('p')).toContainText(text, { timeout: 2_000 }));
    await page.waitForTimeout(100);
  }
}

test('folder outcomes', async ({ page, folders }) => {
  await selectFolders(page, folders, []);
});

test('folder without an outcome', async ({ page, folders }) => {
  await selectFolders(page, folders, ['never shown']);
});
