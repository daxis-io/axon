// Local production-build qualification for the opt-in Daxis first-party reader. MinIO fixture and
// broker only; this is not hosted Daxis policy. Build first:
//   npm run build                                             # default dist, no entry
//   VITE_AXON_DAXIS_FIRST_PARTY_READER=enabled \
//   VITE_AXON_DAXIS_FIRST_PARTY_TARGET=https://127.0.0.1:4179 \
//     npx vite build --outDir dist-daxis                      # first-party build
// Then: node tests/private-delta/daxis-first-party.mjs chromium firefox webkit
import { chromium, firefox, webkit, expect } from '@playwright/test';
import { preview } from 'vite';
import assert from 'node:assert/strict';
import { mkdirSync, readdirSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { privateFixture, fullName, verifyRevokedRun } from './broker.mjs';
import { exerciseEditor } from './editor-flow.mjs';

// The build bakes this origin in; the page and its worker must be served from exactly it.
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
const assets = readdirSync(resolve(dist, 'assets'));
const workerAsset = assets.filter((a) => /^brokered-delta-worker-.*\.js$/.test(a));
assert.equal(workerAsset.length, 1, 'expected one brokered worker in dist-daxis');
const workerPath = '/assets/' + workerAsset[0];
assert.equal(assets.filter((a) => /^delta-facade-/.test(a)).length, 2, 'pinned facade missing');

// Origins that sent a plan request reach the server; the sink makes "zero plan requests" observable.
function startServer(broker, outDir, port, planOrigins) {
  return preview({
    logLevel: 'error',
    build: { outDir },
    preview: { host: '127.0.0.1', port, strictPort: true },
    plugins: [
      {
        name: 'loopback-private-project',
        enforce: 'pre',
        configurePreviewServer(vite) {
          vite.middlewares.use((req, res, next) => {
            if (req.url.startsWith('/v1/catalog/read-access-plan'))
              planOrigins.push(req.headers.origin ?? '');
            broker.handle(req, res, next).catch(next);
          });
        },
      },
    ],
  });
}

const observeWorkers = (table) => {
  window.__arrowMessages = 0;
  window.__workerOpens = [];
  const Native = window.Worker;
  window.Worker = class extends Native {
    constructor(url, options) {
      super(url, options);
      this.addEventListener('message', ({ data }) => {
        if (data?.bytes instanceof Uint8Array) window.__arrowMessages++;
      });
    }
    postMessage(message, ...args) {
      if (message?.fullName === table && typeof message.requestId === 'string')
        window.__workerOpens.push(message.requestId);
      return super.postMessage(message, ...args);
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

async function runEngine(engine, broker, control, storage) {
  const planOrigins = [];
  const server = await startServer(broker, 'dist-daxis', 4179, planOrigins);
  let browser;
  const checks = {};
  try {
    browser = await engine.launch();
    const ctx = await browser.newContext({
      ignoreHTTPSErrors: true,
      viewport: { width: 1600, height: 1000 },
    });
    await ctx.addInitScript(observeWorkers, fullName);
    const anonymous = await ctx.request.post(TARGET + '/v1/catalog/read-access-plan', {
      data: { fullName },
    });
    assert.equal(anonymous.status(), 401, 'an anonymous plan request must be refused');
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

    // 1. The broker admits the Run at v7, then withdraws its grant at the first object request.
    const flow = await ctx.newPage();
    let revokedRunId;
    const { observations } = await exerciseEditor({
      page: flow,
      base: TARGET,
      fullName,
      fixtureOracle: storage.oracle,
      workerPath,
      phases: ['approved', 'denied', 'recovery'],
      setPhase: async (phase) => {
        const opens = await flow.evaluate(() => window.__workerOpens.splice(0));
        if (phase === 'recovery') {
          assert.equal(opens.length, 1, 'expected one worker open for the revoked Run');
          [revokedRunId] = opens;
        }
        control.phase = phase === 'denied' ? 'revoke-on-first-object' : phase;
      },
      source: 'daxis',
    });
    checks.approved = { gridRowsMatchedOracle: observations.approved.gridRowsMatched };
    assert.equal(observations.denied.ipcMessages, 0);
    assert.equal(observations.denied.publishedRows, 0);
    checks.revokedMidRun = {
      ...verifyRevokedRun(control.records, revokedRunId),
      arrowMessages: observations.denied.ipcMessages,
      publishedRows: observations.denied.publishedRows,
    };
    const recoveryOpens = await flow.evaluate(() => window.__workerOpens.splice(0));
    assert.equal(recoveryOpens.length, 1, 'expected one worker open for the recovery Run');
    assert.notEqual(recoveryOpens[0], revokedRunId);
    const recovery = control.records.filter((record) => record.requestId === recoveryOpens[0]);
    const [mint] = recovery;
    assert(mint?.phase === 'recovery' && mint.action === 'plan' && mint.status === 200);
    assert.equal(mint.generation, 1);
    assert.equal(mint.snapshotVersion, 7);
    assert(Number.isSafeInteger(mint.grantNumber));
    assert.notEqual(mint.grantNumber, checks.revokedMidRun.grantNumber);
    assert(
      recovery.some(
        (r) => r.action === 'list' && r.status === 200 && r.grantNumber === mint.grantNumber,
      ),
    );
    checks.recovered = {
      grantNumber: mint.grantNumber,
      gridRowsMatchedOracle: observations.recovery.gridRowsMatched,
      ipcSha256: observations.recovery.ipc.sha256,
    };
    await flow.close();

    // 2. Worker-open from a foreign origin, invoked directly (not via Test connection).
    const foreignWorker = await ctx.newPage();
    await foreignWorker.goto(OTHER_ORIGIN + '/connect');
    const beforeWorker = planOrigins.length;
    const reply = await foreignWorker.evaluate(
      ({ path, table }) =>
        new Promise((resolveReply) => {
          const worker = new Worker(path, { type: 'module' });
          worker.onmessage = ({ data }) => {
            resolveReply(data);
            worker.terminate();
          };
          worker.onerror = () => resolveReply({ error: 'worker failed to start' });
          worker.postMessage({ fullName: table, version: 7, requestId: crypto.randomUUID() });
        }),
      { path: workerPath, table: fullName },
    );
    assert(reply.error, 'a foreign-origin worker must refuse to open');
    assert.equal(reply.fullName, undefined, 'a foreign-origin worker returned a plan');
    assert.equal(
      planOrigins.slice(beforeWorker).filter((origin) => origin === OTHER_ORIGIN).length,
      0,
      'foreign worker reached the plan route',
    );
    checks.foreignWorkerOpen = { refused: true, planRequests: 0 };
    await foreignWorker.close();

    // 3. Foreign origin through the Connect UI: refused before any plan request.
    const foreign = await ctx.newPage();
    const beforeUi = planOrigins.length;
    await foreign.goto(OTHER_ORIGIN + '/connect');
    await foreign.getByRole('button', { name: 'Daxis first-party', exact: true }).click();
    await foreign.getByLabel('Table name', { exact: true }).fill(fullName);
    await foreign.getByLabel('Snapshot version', { exact: true }).fill('7');
    await foreign.getByRole('button', { name: 'Test connection' }).click();
    await expect(foreign.getByRole('dialog')).toContainText('not bound to this origin', {
      timeout: 30000,
    });
    assert.equal(planOrigins.slice(beforeUi).filter((origin) => origin === OTHER_ORIGIN).length, 0);
    checks.foreignOrigin = { refused: true, planRequests: 0 };
    await foreign.close();

    // 4. Not enrolled: refused at the plan, zero Arrow messages, zero rows.
    const unenrolled = await ctx.newPage();
    await connectOnPage(unenrolled, UNENROLLED, 7);
    await expect(unenrolled.getByRole('dialog')).toContainText(/denied|did not authorize/, {
      timeout: 30000,
    });
    assert.equal(await unenrolled.evaluate(() => window.__arrowMessages), 0);
    checks.unenrolled = { refused: true, arrowMessages: 0 };
    await unenrolled.close();

    // 5. Enrolled table with the grant revoked before the connection is minted: refused at the plan.
    control.revoked = true;
    const revokedConnect = await ctx.newPage();
    await connectOnPage(revokedConnect, fullName, 7);
    await expect(revokedConnect.getByRole('dialog')).toContainText(/denied|did not authorize/, {
      timeout: 30000,
    });
    assert.equal(await revokedConnect.evaluate(() => window.__arrowMessages), 0);
    checks.revokedAtPlan = { refused: true, arrowMessages: 0 };
    control.revoked = false;
    await revokedConnect.close();
    control.assertRedacted(JSON.stringify(checks));
    return checks;
  } finally {
    await browser?.close();
    await server.httpServer.close();
  }
}

// The default build must not show the first-party entry at all.
async function defaultBuildHidesEntry() {
  const server = await preview({
    logLevel: 'error',
    build: { outDir: 'dist' },
    preview: { host: '127.0.0.1', port: DEFAULT_PORT, strictPort: true },
  });
  const browser = await chromium.launch();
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
  let fixture;
  try {
    fixture = await privateFixture({ authority: 'daxis' });
    const checks = await runEngine(engines[name], fixture, fixture.control, fixture.storage);
    receipts[name] = { status: 'passed', checks };
    console.log(name, 'passed');
  } catch (error) {
    const message = String(error?.message ?? error);
    const blocked = /Executable doesn't exist|Failed to launch|browserType\.launch/.test(message);
    receipts[name] = { status: blocked ? 'blocked' : 'failed', error: message.slice(0, 500) };
    console.log(name, receipts[name].status, message.split('\n')[0]);
    if (!blocked) failure ??= error;
  } finally {
    await fixture?.close();
  }
}
if (!selected.length || selected.includes('chromium')) {
  try {
    receipts.defaultBuild = await defaultBuildHidesEntry();
  } catch (error) {
    receipts.defaultBuild = { status: 'failed', error: String(error?.message).slice(0, 500) };
    failure ??= error;
  }
}
const output = resolve(process.env.AXON_RECEIPTS ?? '../../.proof/daxis-first-party');
mkdirSync(output, { recursive: true });
writeFileSync(resolve(output, 'receipt.json'), JSON.stringify(receipts, null, 2) + '\n');
if (failure) throw failure;
