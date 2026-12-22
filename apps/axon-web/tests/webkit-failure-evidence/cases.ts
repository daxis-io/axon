import type { EventEmitter } from 'node:events';
import { mkdirSync, readFileSync } from 'node:fs';
import { stripTypeScriptTypes } from 'node:module';

import type {
  BrowserContext,
  Page,
  PlaywrightWorkerArgs,
  PlaywrightWorkerOptions,
  TestInfo,
} from '@playwright/test';

import { createEvidenceTest, expect } from '../support/webkit-failure-evidence.ts';
import type { FolderSteps } from '../support/webkit-folder-timing.ts';
import { closeOwnedBrowser } from './force.ts';

const engine = process.env.AXON_EVIDENCE_CHECK_ENGINE === 'chromium' ? 'chromium' : 'webkit';
const test = createEvidenceTest(engine);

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

// A stand-in for the local folder dialog, around the editor's real `kernel-snapshot.ts`. Only the
// Kernel function that is passed to it is fake. The editor suite covers the real path.
const KERNEL_SNAPSHOT = stripTypeScriptTypes(
  readFileSync(new URL('../../src/kernel-snapshot.ts', import.meta.url), 'utf8'),
);
const folderDialog = (onFolder: string) => `
<div role="dialog"><input type="file" multiple webkitdirectory><p></p></div>
<script type="module">
  import { markFolderOpen, resolveKernelSnapshot } from '/kernel-snapshot.js';
  const input = document.querySelector('input');
  const text = document.querySelector('p');
  const pause = (ms = 20) => new Promise((resolve) => setTimeout(resolve, ms));
  const kernel = async (ms, refusal) => {
    await pause(ms);
    if (refusal) throw refusal;
    return JSON.stringify({ snapshot_reader: 'delta_kernel', snapshot_version: 1 });
  };
  const open = (signal, ms, refusal) =>
    resolveKernelSnapshot(() => kernel(ms, refusal), 'SENTINEL_SECRET', 'SENTINEL_SECRET', 1, signal);
  // The two ways a query calls it: with its own signal, or with none.
  const queries = async () => {
    await open(new AbortController().signal, 5);
    await open(undefined, 5);
    await open(undefined, 5, 'refused').catch(() => {});
  };
  const show = (html) => {
    text.innerHTML = html;
    input.disabled = false;
  };
  let selections = 0;
  await queries();
  input.addEventListener('change', async () => {
    const selection = ++selections;
    const { signal } = new AbortController();
    ${onFolder}
  });
  document.body.dataset.ready = '';
</script>`;

// Queries start and end, well and badly, before, during and after each folder's own Kernel work.
const OVERLAPPED_BY_QUERIES = folderDialog(`
    markFolderOpen(signal);
    input.disabled = true;
    await queries();
    if (selection === 3) {
      void open(signal, 60_000);
      await queries();
      return;
    }
    const refusal = selection === 2 ? 'malformed task response SENTINEL_SECRET' : undefined;
    const [result] = await Promise.allSettled([open(signal, 60, refusal), queries()]);
    await queries();
    show(result.reason ?? '<span class="cc-detected">Delta log parsed</span>');
    await queries();`);

// The first folder's Kernel work ends after the second folder's.
const OUT_OF_ORDER = folderDialog(`
    markFolderOpen(signal);
    if (selection === 1) {
      await open(signal, 400);
      text.textContent += ' first ended';
    } else {
      await open(signal, 20, 'refused').catch(() => {});
      text.textContent += 'second ended';
    }`);

const NOT_NUMBERED = folderDialog(`
    await open(signal, 20);
    text.textContent = 'ended';`);

// Not `setInputFiles`: on WebKit it can miss the event it waits for when given a folder, and then it
// hangs until the case times out. These cases must not depend on that.
const chooseFolder = (page: Page) =>
  page.locator('input').evaluate((element: HTMLInputElement) => {
    const transfer = new DataTransfer();
    transfer.items.add(new File(['SENTINEL_SECRET'], 'SENTINEL_SECRET.json'));
    element.files = transfer.files;
    element.dispatchEvent(new Event('change', { bubbles: true }));
  });

async function openDialog(page: Page, body: string) {
  await page.route('https://axon.test/**', (route) =>
    route.fulfill(
      route.request().url().endsWith('.js')
        ? { contentType: 'text/javascript', body: KERNEL_SNAPSHOT }
        : { contentType: 'text/html', body },
    ),
  );
  await page.goto('https://axon.test/');
  await page.locator('body[data-ready]').waitFor();
}

async function selectFolders(page: Page, folders: FolderSteps, last: string[] = []) {
  await openDialog(page, OVERLAPPED_BY_QUERIES);
  for (const text of ['Delta log parsed', 'malformed task response', ...last]) {
    await folders.select(() => chooseFolder(page));
    await folders.assert(() => expect(page.locator('p')).toContainText(text, { timeout: 2_000 }));
    await page.waitForTimeout(100);
  }
}

test('folder outcomes', async ({ page, folders }) => {
  await selectFolders(page, folders);
});

test('folder without an outcome', async ({ page, folders }) => {
  await selectFolders(page, folders, ['never shown']);
});

test('folders that end out of order', async ({ page, folders }) => {
  await openDialog(page, OUT_OF_ORDER);
  await folders.select(() => chooseFolder(page));
  await folders.select(() => chooseFolder(page));
  await folders.assert(() => expect(page.locator('p')).toHaveText('second ended first ended'));
  await page.waitForTimeout(100);
});

test('folder without a number', async ({ page, folders }) => {
  await openDialog(page, NOT_NUMBERED);
  await folders.select(() => chooseFolder(page));
  await folders.assert(() => expect(page.locator('p')).toHaveText('ended'));
  await page.waitForTimeout(100);
});

// Setup alone takes longer than the whole case may. `finishSetup` lets it complete afterwards.
const CASE_LIMIT_MS = 5_000;
let finishSetup = async () => {};
const slowSetup = createEvidenceTest(engine, CASE_LIMIT_MS + 1_000).extend({
  page: async ({ page }, use) => {
    const exposeBinding = page.exposeBinding.bind(page);
    let release = () => {};
    const released = new Promise<void>((resolve) => (release = resolve));
    let registered: Promise<unknown> = Promise.resolve();
    page.exposeBinding = (...args) => {
      const registration = released.then(() => exposeBinding(...args));
      registered = registration;
      return registration;
    };
    finishSetup = async () => {
      release();
      await registered;
    };
    await use(page);
  },
});

slowSetup.describe('slow folder setup', () => {
  slowSetup.describe.configure({ timeout: CASE_LIMIT_MS });

  slowSetup('leaves the case its whole limit', async ({ page, folders }, testInfo) => {
    expect(testInfo.timeout).toBe(CASE_LIMIT_MS);
    await finishSetup();
    // The late binding is removed again before the page can use it.
    await expect.poll(() => page.evaluate(() => '__axonFolderTiming' in window)).toBe(false);
    await openDialog(page, OVERLAPPED_BY_QUERIES);
    await folders.select(() => chooseFolder(page));
    await folders.assert(() => expect(page.locator('p')).toContainText('Delta log parsed'));
    expect(await page.evaluate(() => '__axonFolderTiming' in window)).toBe(false);
  });

  slowSetup('does not extend the limit', async ({ folders }) => {
    await folders.select(() => new Promise(() => {}));
  });
});
