// Run from apps/axon-web after `npm run build` (default dist) and the first-party build:
//   VITE_AXON_DAXIS_FIRST_PARTY_READER=enabled VITE_AXON_DAXIS_FIRST_PARTY_TARGET=https://127.0.0.1:4179 \
//     npx vite build --outDir dist-daxis
// then `node tests/private-delta/daxis-first-party.mjs [chromium|firefox|webkit]`.
// Local fixture only: the `daxis` authority is the MinIO-backed test broker, not live Daxis policy.
import { chromium, firefox, webkit, expect } from '@playwright/test';
import { preview } from 'vite';
import assert from 'node:assert/strict';
import { mkdirSync, readdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { privateFixture, fullName } from './broker.mjs';
import { exerciseEditor } from './editor-flow.mjs';

// The build bakes this origin in; the page must be served from exactly it.
const TARGET = 'https://127.0.0.1:4179';
const OTHER_ORIGIN = 'https://localhost:4179';
const UNENROLLED = 'project.analytics.not_enrolled';
const DEFAULT_PORT = 4181;
const engines = { chromium, firefox, webkit };
const selected = process.argv.slice(2);
assert(
  selected.every((name) => name in engines),
  'Unknown browser.',
);

const dist = resolve('dist-daxis');
const workerAsset = readdirSync(resolve(dist, 'assets')).filter((a) =>
  /^brokered-delta-worker-.*\.js$/.test(a),
);
assert.equal(workerAsset.length, 1, 'expected one brokered worker in dist-daxis');
const workerPath = '/assets/' + workerAsset[0];
const facadeAssets = readdirSync(resolve(dist, 'assets')).filter((a) => /^delta-facade-/.test(a));
assert.equal(facadeAssets.length, 2, 'the first-party build must carry the pinned facade');

// Same routing as editor.mjs: only the broker routes are fixtures; everything else is the built app.
async function startServers(broker, outDir, port) {
  return preview({
    logLevel: 'error',
    build: { outDir },
    preview: { host: '127.0.0.1', port, strictPort: true },
    plugins: [
      {
        name: 'loopback-private-project',
        enforce: 'pre',
        configurePreviewServer(vite) {
          vite.middlewares.use((req, res, next) => broker.handle(req, res, next).catch(next));
        },
      },
    ],
  });
}

// Counts Arrow result messages that the brokered worker posts to the page (`bytes`).
const arrowCounter = () => {
  window.__arrowMessages = 0;
  const Native = window.Worker;
  window.Worker = class extends Native {
    constructor(url, options) {
      super(url, options);
      this.addEventListener('message', ({ data }) => {
        if (data?.bytes instanceof Uint8Array) window.__arrowMessages++;
      });
    }
  };
};

async function connectOnPage(page, table, version) {
  await page.goto(TARGET + '/connect');
  await page.getByRole('button', { name: 'Daxis first-party', exact: true }).click();
  await page.getByLabel('Table name', { exact: true }).fill(table);
  await page.getByLabel('Snapshot version', { exact: true }).fill(String(version));
  await page.getByRole('button', { name: 'Test connection' }).click();
}

async function runEngine(name, engine, broker, control, storage) {
  const server = await startServers(broker, 'dist-daxis', 4179);
  let browser;
  const checks = {};
  try {
    browser = await engine.launch();
    const ctx = await browser.newContext({
      ignoreHTTPSErrors: true,
      viewport: { width: 1600, height: 1000 },
    });
    await ctx.addInitScript(arrowCounter);
    const denied = await ctx.request.post(TARGET + '/v1/catalog/read-access-plan', {
      data: { fullName },
    });
    assert.equal(denied.status(), 401, 'an anonymous plan request must be refused');
    await ctx.addCookies([
      {
        name: 'private_session',
        value: control.session,
        url: TARGET,
        httpOnly: true,
        secure: true,
        sameSite: 'Strict',
      },
    ]);

    // 1. Enrolled table, exact version 7, through the normal Connect → Run workflow.
    //    Includes denied (zero Arrow messages, zero published rows) and recovery.
    const flow = await ctx.newPage();
    const { observations } = await exerciseEditor({
      page: flow,
      base: TARGET,
      fullName,
      fixtureOracle: storage.oracle,
      workerPath,
      phases: ['approved', 'denied', 'recovery'],
      setPhase: (phase) => {
        control.phase = phase;
      },
      source: 'daxis',
    });
    checks.approved = { gridRowsMatchedOracle: observations.approved.gridRowsMatched };
    checks.denied = observations.denied;
    assert.equal(observations.denied.ipcMessages, 0);
    assert.equal(observations.denied.publishedRows, 0);
    await flow.close();

    // 2. Not enrolled: refused at the plan. No Arrow message, no grid row.
    const unenrolled = await ctx.newPage();
    const arrowBefore = await unenrolled.evaluate(() => window.__arrowMessages);
    await connectOnPage(unenrolled, UNENROLLED, 7);
    await expect(unenrolled.getByRole('dialog')).toContainText(/denied|did not authorize/, {
      timeout: 30000,
    });
    assert.equal(
      await unenrolled.evaluate(() => window.__arrowMessages),
      arrowBefore,
      'unenrolled table produced Arrow output',
    );
    checks.unenrolled = { refused: true, arrowMessages: 0 };
    await unenrolled.close();

    // 3. Enrolled table, but the grant is revoked at the broker: refused before any Arrow output.
    control.revoked = true;
    const revoked = await ctx.newPage();
    await connectOnPage(revoked, fullName, 7);
    await expect(revoked.getByRole('dialog')).toContainText(/denied|did not authorize/, {
      timeout: 30000,
    });
    assert.equal(
      await revoked.evaluate(() => window.__arrowMessages),
      0,
      'revoked grant produced Arrow output',
    );
    checks.revoked = { refused: true, arrowMessages: 0 };
    await revoked.close();

    // 4. Recovery after the revocation is lifted: the same exact-version read succeeds again.
    control.revoked = false;
    const recovered = await ctx.newPage();
    const after = await exerciseEditor({
      page: recovered,
      base: TARGET,
      fullName,
      fixtureOracle: storage.oracle,
      workerPath,
      phases: ['approved'],
      setPhase: (phase) => {
        control.phase = phase;
      },
      source: 'daxis',
    });
    checks.recovered = { gridRowsMatched: after.observations.approved.gridRowsMatched };
    await recovered.close();

    // 5. Strict origin: the same bundle on another origin refuses before any plan request.
    const foreign = await ctx.newPage();
    let planRequests = 0;
    foreign.on('request', (request) => {
      if (request.url().includes('/v1/catalog/read-access-plan')) planRequests++;
    });
    await foreign.goto(OTHER_ORIGIN + '/connect');
    await foreign.getByRole('button', { name: 'Daxis first-party', exact: true }).click();
    await foreign.getByLabel('Table name', { exact: true }).fill(fullName);
    await foreign.getByLabel('Snapshot version', { exact: true }).fill('7');
    await foreign.getByRole('button', { name: 'Test connection' }).click();
    await expect(foreign.getByRole('dialog')).toContainText('not bound to this origin', {
      timeout: 30000,
    });
    assert.equal(planRequests, 0, 'a foreign origin reached the plan route');
    checks.foreignOrigin = { refused: true, planRequests };
    await foreign.close();

    return checks;
  } finally {
    await browser?.close();
    await server.httpServer.close();
  }
}

// The default build must not show the first-party entry at all.
async function defaultBuildHidesEntry(chromiumEngine) {
  const server = await preview({
    logLevel: 'error',
    build: { outDir: 'dist' },
    preview: { host: '127.0.0.1', port: DEFAULT_PORT, strictPort: true },
  });
  const browser = await chromiumEngine.launch();
  try {
    const page = await (await browser.newContext({ ignoreHTTPSErrors: true })).newPage();
    await page.goto(`https://127.0.0.1:${DEFAULT_PORT}/connect`);
    await expect(page.getByRole('button', { name: 'Unity Catalog', exact: true })).toBeVisible();
    assert.equal(await page.getByRole('button', { name: 'Daxis first-party' }).count(), 0);
    return { entryVisible: false };
  } finally {
    await browser.close();
    await server.httpServer.close();
  }
}

const receipts = {};
let failure;
for (const name of selected.length ? selected : Object.keys(engines)) {
  const engine = engines[name];
  let fixture;
  try {
    fixture = await privateFixture({ authority: 'daxis' });
    const checks = await runEngine(name, engine, fixture, fixture.control, fixture.storage);
    receipts[name] = { status: 'passed', checks };
    console.log(name, 'passed');
  } catch (error) {
    const blocked = /Executable doesn't exist|browserType\.launch|Failed to launch/.test(
      String(error?.message),
    );
    receipts[name] = {
      status: blocked ? 'blocked' : 'failed',
      error: String(error?.message).slice(0, 500),
    };
    console.log(name, receipts[name].status, receipts[name].error.split('\n')[0]);
    if (!blocked) failure ??= error;
  } finally {
    await fixture?.close();
  }
}
if (!selected.length || selected.includes('chromium')) {
  try {
    receipts.defaultBuild = await defaultBuildHidesEntry(chromium);
  } catch (error) {
    receipts.defaultBuild = { status: 'failed', error: String(error?.message).slice(0, 500) };
    failure ??= error;
  }
}
const output = resolve('../../.proof/daxis-first-party');
mkdirSync(output, { recursive: true });
writeFileSync(resolve(output, 'receipt.json'), JSON.stringify(receipts, null, 2) + '\n');
if (failure) throw failure;
