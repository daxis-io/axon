import { chromium, firefox, webkit } from '@playwright/test';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve, join } from 'node:path';
import assert from 'node:assert/strict';
import { FACADE_MODULE } from '../../src/services/facade-assets.ts';
import { phaseEvidence, stagingCommand } from './staging-evidence.mjs';
import { browserRead, hash } from './uc-read.mjs';
import { exerciseEditor } from './editor-flow.mjs';
import {
  fixtureRevision,
  targetOrigin,
  qualificationTarget,
  verifyBuild,
  originRequest,
  readSession,
  originProxy,
  browserProxyOptions,
} from './hosted-origin.mjs';

const engines = { chromium, firefox, webkit };
let stage = 'configuration';

async function deploymentCookies(base, bypass) {
  if (!bypass) return [];
  // Vercel sets the cookie on a redirect. Never follow it with the bypass header.
  const { status, headers } = await originRequest(base, '/', { bypass, setBypassCookie: true });
  assert(
    status >= 300 &&
      status < 400 &&
      headers.location &&
      new URL(headers.location, base).origin === base,
  );
  const cookies = headers['set-cookie'];
  assert(cookies?.length);
  return cookies.map((line) => {
    const pair = line.split(';', 1)[0];
    const split = pair.indexOf('=');
    assert(split > 0);
    return {
      name: pair.slice(0, split),
      value: pair.slice(split + 1),
      url: base,
      httpOnly: true,
      secure: true,
      sameSite: 'Strict',
    };
  });
}

function observeModules(page, base, workerPath, currentPhase) {
  const timings = [];
  const responses = [];
  page.context().on('response', (response) => {
    if (response.url() !== base + FACADE_MODULE) return;
    const headers = response.headers();
    responses.push({
      phase: currentPhase(),
      status: response.status(),
      brotli: headers['content-encoding'] === 'br',
      cdnCache: ['HIT', 'MISS', 'BYPASS', 'STALE', 'REVALIDATED'].includes(
        headers['x-vercel-cache'],
      )
        ? headers['x-vercel-cache']
        : null,
    });
  });
  page.on('worker', (worker) => {
    if (worker.url() !== base + workerPath) return;
    const phase = currentPhase();
    timings.push(
      worker
        .evaluate(
          (moduleUrl) =>
            new Promise((resolve) => {
              const observer = new PerformanceObserver((list) => {
                const entry = list.getEntries().find((e) => e.name === moduleUrl);
                if (!entry) return;
                observer.disconnect();
                resolve({
                  transferSize: entry.transferSize,
                  encodedBodySize: entry.encodedBodySize,
                  decodedBodySize: entry.decodedBodySize,
                  durationMs: entry.duration,
                  deliveryType: entry.deliveryType === 'cache' ? 'cache' : null,
                });
              });
              observer.observe({ type: 'resource', buffered: true });
            }),
          base + FACADE_MODULE,
        )
        .then(
          (timing) => ({ phase, timing }),
          () => ({ phase, timing: null }),
        ),
    );
  });
  return async () => ({ responses, workers: await Promise.all(timings) });
}

async function main() {
  assert(
    !process.env.DEBUG &&
      !process.env.PWDEBUG &&
      !process.env.NODE_DEBUG &&
      !process.env.SSLKEYLOGFILE,
  );
  const base = targetOrigin(process.env.PLAYWRIGHT_BASE_URL);
  const stagingTestBroker = process.argv[2] === '--staging-test-broker';
  const retainFixtureIpc = process.env.AXON_RETAIN_STAGING_FIXTURE_IPC === '1';
  assert(!retainFixtureIpc || (stagingTestBroker && process.env.AXON_RECEIPTS));
  const fullName = process.env.AXON_PRIVATE_TABLE;
  const { mode, authorities, stagingVerification } = qualificationTarget(
    base,
    stagingTestBroker && {
      bytes: readFileSync(process.env.AXON_STAGING_VERIFICATION_FILE),
      sha256: process.env.AXON_STAGING_VERIFICATION_SHA256,
      fullName,
    },
  );
  const local = mode === 'loopback-runner-validation';
  assert(/^[a-z_]\w*\.[a-z_]\w*\.[a-z_]\w*$/i.test(fullName));
  const ucRead = process.argv[2] === '--uc-read';
  const ucScope = {
    authority: process.env.AXON_UC_AUTHORITY_SHA256,
    reader: process.env.AXON_UC_READER_SHA256,
    denied: process.env.AXON_UC_DENIED_SHA256,
  };
  if (ucRead) {
    stage = 'UC trial scope';
    assert(!process.env.AXON_PRIVATE_CONTROL && ucScope.reader !== ucScope.denied);
    assert(Object.values(ucScope).every((s) => typeof s === 'string' && /^[0-9a-f]{64}$/.test(s)));
  }
  const names = process.argv.slice(stagingTestBroker || ucRead ? 3 : 2);
  assert(names.length <= 1 && names.every((name) => Object.hasOwn(engines, name)));
  const bypass = process.env.VERCEL_AUTOMATION_BYPASS_SECRET;
  const outer = process.env.AXON_DEPLOYMENT_COOKIE_FILE
    ? readSession(process.env.AXON_DEPLOYMENT_COOKIE_FILE, base, stagingVerification?.deploymentId)
    : [];
  const cookieHeader = (cookies) => cookies.map(({ name, value }) => name + '=' + value).join('; ');
  const protection = { bypass, cookie: cookieHeader(outer) };
  const control = process.env.AXON_PRIVATE_CONTROL;
  if (stagingTestBroker) assert(!bypass && outer.length && control);
  const childEnv = { PATH: process.env.PATH, HOME: process.env.HOME, TMPDIR: process.env.TMPDIR };
  const runControl = (input) =>
    stagingCommand(
      control,
      input,
      stagingTestBroker
        ? {
            ...childEnv,
            AXON_PRIVATE_SESSION_FILE: process.env.AXON_PRIVATE_SESSION_FILE,
            ...(process.env.AXON_STAGING_OPERATOR_DIR && {
              AXON_STAGING_OPERATOR_DIR: process.env.AXON_STAGING_OPERATOR_DIR,
            }),
          }
        : undefined,
    );
  stage = 'served build identity (before project session)';
  const identity = await verifyBuild(base, protection, (path) => {
    stage = 'served build identity (before project session) ' + path;
  });
  const body = { fullName, snapshotVersion: 7 };
  stage = 'anonymous broker denial';
  const planPath = '/v1/catalog/read-access-plan';
  const anonymous = await originRequest(base, planPath, { ...protection, body });
  assert([401, 403].includes(anonymous.status));
  stage = 'origin-bound session file';
  const session = readSession(
    process.env.AXON_PRIVATE_SESSION_FILE,
    base,
    stagingVerification?.deploymentId,
  );
  stage = 'authenticated broker authority';
  const plan = await originRequest(base, planPath, {
    bypass,
    body,
    cookie: cookieHeader([...outer, ...session]),
  });
  assert(plan.status === 200 && plan.headers['x-axon-snapshot-version'] === '7');
  const grant = JSON.parse(plan.bytes);
  assert(
    grant.fullName === fullName &&
      grant.plan_type === 'brokered_delta' &&
      authorities.includes(grant.policyAuthority.authority) &&
      (!ucRead || grant.policyAuthority.authority === 'unity_catalog'),
  );
  stage = 'deployment protection cookie';
  const cookies = [...outer, ...(await deploymentCookies(base, bypass)), ...session];
  const fixtureOracle = JSON.parse(
    execFileSync(
      'git',
      [
        'show',
        fixtureRevision +
          ':apps/axon-web/tests/fixtures/canonical-checkpoint-v2-parquet-sidecar-tail/independent-oracle.json',
      ],
      { env: { PATH: process.env.PATH } },
    ),
  );
  const output = resolve(process.env.AXON_RECEIPTS ?? '../../.proof/editor-private/hosted');
  mkdirSync(output, { recursive: true });
  const directory = mkdtempSync(join(output, (ucRead ? 'hosted-uc-read' : mode) + '-'));
  stage = 'staging control capabilities';
  const renewal = control
    ? runControl({ action: 'capabilities', origin: base, fullName }).renewal
    : false;
  assert(typeof renewal === 'boolean' && (!stagingTestBroker || renewal));
  const proxy = await originProxy(base);
  try {
    for (const name of names.length ? names : Object.keys(engines)) {
      stage = name + ' launch';
      const browser = await engines[name].launch({
        ...browserProxyOptions(name, proxy),
        ...((stagingTestBroker || ucRead) && { env: childEnv }),
      });
      const layers = {};
      const renewalTraffic = {};
      const observations = {};
      try {
        const probe = await browser.newPage({ ignoreHTTPSErrors: local, serviceWorkers: 'block' });
        stage = name + ' origin confinement';
        const before = proxy.admitted();
        // Protected hosts can return 401 or redirect to SSO. Only a tunnel to our host may open.
        await probe
          .goto(base + '/axon-runtime-build.json', { waitUntil: 'commit', timeout: 10000 })
          .catch(() => {});
        assert(proxy.admitted() > before);
        await probe.close();
        const ctx = await browser.newContext({
          ignoreHTTPSErrors: local,
          serviceWorkers: 'block',
          viewport: { width: 1600, height: 1000 },
        });
        const page = await ctx.newPage();

        await ctx.addCookies(cookies);
        let phase = 'connect';
        let startedAtMs = Date.now();
        const trialStart = startedAtMs;
        const plans = [],
          ranges = [];
        let ucRun;
        if (ucRead) {
          ctx.on('response', (response) => {
            if (phase !== 'v7') return;
            const url = new URL(response.url());
            if (url.origin !== base) return;
            const req = response.request();
            const requestId = req.headers()['x-daxis-request-id'];
            if (
              url.pathname === planPath &&
              req.method() === 'POST' &&
              response.status() === 200 &&
              response.headers()['x-axon-snapshot-version'] === '7'
            ) {
              plans.push({ requestId, body: response.json().catch(() => null) });
            }
            const match = /^\/object-grants\/([\w-]+)\/range$/.exec(url.pathname);
            if (match && req.method() === 'GET' && response.status() === 206)
              ranges.push({
                requestId,
                grantId: match[1],
                path: url.searchParams.get('path'),
                s3RequestId: response.headers()['x-amz-request-id'],
              });
          });
        }
        if (stagingTestBroker) {
          page.on('response', (response) => {
            if (!['approved', 'denied'].includes(phase)) return;
            const url = new URL(response.url());
            if (url.origin !== base || !url.pathname.startsWith('/v1/')) return;
            const traffic = (renewalTraffic[phase] ??= {});
            const status = response.status();
            traffic[status] = (traffic[status] ?? 0) + 1;
          });
        }
        if (control || ucRead) {
          await page.addInitScript((table) => {
            window.privateGateRequests = [];
            const send = Worker.prototype.postMessage;
            Worker.prototype.postMessage = function (message, ...args) {
              if (message?.fullName === table && typeof message.requestId === 'string')
                window.privateGateRequests.push(message.requestId);
              return send.call(this, message, ...args);
            };
          }, fullName);
        }
        async function finishPhase() {
          if (!control && !ucRead) return;
          stage = name + ' ' + phase + ' evidence';
          const requestIds = await page.evaluate(() => window.privateGateRequests.splice(0));
          if (ucRead) {
            if (phase === 'v7') {
              const end = Date.now();
              assert(
                requestIds.length === 1 &&
                  plans.length === 1 &&
                  plans[0].requestId === requestIds[0],
              );
              ucRun = {
                ...browserRead(fullName, requestIds[0], await plans[0].body, ranges),
                start: startedAtMs,
                end,
              };
            }
            return;
          }
          const input = {
            action: 'collect',
            origin: base,
            fullName,
            phase,
            browser: name,
            snapshotVersion: phase.startsWith('before') ? 6 : 7,
            requestIds,
            startedAtMs,
            endedAtMs: Date.now(),
          };
          const evidence = runControl(input);
          if (stagingTestBroker && ['approved', 'denied'].includes(phase)) {
            assert(!evidence.operations.some((r) => r.status >= 500 || r.failed));
            assert(
              !Object.keys(renewalTraffic[phase] ?? {}).some((status) => Number(status) >= 500),
            );
          }
          layers[phase] = {
            ...phaseEvidence(input, evidence),
            correlationSha256: createHash('sha256')
              .update(JSON.stringify(requestIds))
              .digest('hex'),
            startedAtMs,
            endedAtMs: input.endedAtMs,
          };
        }
        stage = name + ' ' + phase;
        const moduleEvidence = observeModules(page, base, identity.workerPath, () => phase);
        await exerciseEditor({
          observations,
          page,
          base,
          fullName,
          fixtureOracle,
          workerPath: identity.workerPath,
          ...(retainFixtureIpc && {
            retainIpc(version, bytes, decodedHash) {
              // Publish no novel payload. Only the two exact synthetic streams attested
              // by the original cdb81a2 staging rehearsal may leave the browser process.
              const pinned = {
                6: '2a5ee489b5ea297931c49f439c95e385c01819126d6f1e497b7b4ffbe71c3de9',
                7: '2073e059014c218f174984fb593d103bd8010c12338927192a932fa054a6291e',
              }[version];
              assert(
                pinned &&
                  createHash('sha256').update(bytes).digest('hex') === pinned &&
                  decodedHash === pinned,
                'refusing to retain unrecognized IPC bytes',
              );
              writeFileSync(join(directory, `${name}-v${version}.arrow`), bytes, {
                mode: 0o600,
                flag: 'wx',
              });
            },
          }),
          oracleEnv:
            stagingTestBroker || ucRead
              ? { ...childEnv, UV_OFFLINE: process.env.UV_OFFLINE }
              : undefined,
          phases: renewal ? ['approved', 'denied', 'recovery', 'before'] : ['v7', 'before'],
          setPhase: async (next) => {
            await finishPhase();
            phase = next;
            stage = name + ' ' + phase;
            if (renewal && (phase === 'approved' || phase === 'denied'))
              runControl({
                action: 'arm',
                origin: base,
                fullName,
                phase,
                browser: name,
                snapshotVersion: 7,
              });
            startedAtMs = Date.now();
          },
        });
        await finishPhase();
        await page.close();
        if (ucRead) {
          const pending = {
            mode: local ? 'loopback-runner-validation' : 'hosted-uc-read',
            status: 'incomplete',
            browser: name,
            version: 7,
            origin: hash(base),
            ...ucScope,
            trialStart,
            trialEnd: Date.now(),
            ...ucRun,
            manifestSha256: identity.manifestSha256,
            ipcSha256: observations.v7.ipc.sha256,
          };
          writeFileSync(join(directory, name + '.json'), JSON.stringify(pending, null, 2) + '\n', {
            mode: 0o600,
            flag: 'wx',
          });
          console.log(
            'UC read incomplete pending authority and storage verification',
            join(directory, name + '.json'),
          );
          process.exitCode = 2;
          continue;
        }
        // Only independently verified schema, counts and hashes leave this process.
        const receipt = {
          mode,
          origin: base,
          browser: name,
          browserVersion: browser.version(),
          identity,
          stagingVerification,
          fixtureRevision,
          anonymousBrokerStatus: anonymous.status,
          authority: grant.policyAuthority.authority,
          ...(mode === 'hosted-origin' && {
            authorityEvidence: 'incomplete (plan label only)',
          }),
          exactReads: [
            [7, observations.approved ?? observations.v7],
            [6, observations.before],
          ].map(([version, run]) => ({
            version,
            plan: run.plan,
            ipc: run.ipc,
            gridRowsMatched: run.gridRowsMatched,
          })),
          reconnect: observations.reconnect,
          module: await moduleEvidence(),
          compilationTiming: 'unavailable: bindgen exposes no isolated compilation interval',
          renewalApproveDeny: renewal
            ? {
                ...(stagingTestBroker && {
                  denialCase: 'sequential renewal after typed grant expiry',
                  browserResponseStatuses: renewalTraffic,
                }),
                approvedExactRetry: true,
                denied: observations.denied,
                deniedHistoryFailures: 1,
                recoveryIpc: observations.recovery.ipc,
              }
            : 'unavailable: requires controlled staging expiry and broker evidence',
          perLayerCosts: control
            ? layers
            : 'unavailable: requires correlated broker, storage and CDN measurements',
        };
        writeFileSync(join(directory, name + '.json'), JSON.stringify(receipt, null, 2) + '\n', {
          mode: 0o600,
          flag: 'wx',
        });
        if (stagingTestBroker) console.log(mode, name, 'v7/v6 editor and IPC passed');
        else
          console.log(
            mode,
            name,
            'v7/v6 editor and IPC passed',
            ...(mode === 'hosted-origin' ? ['(provider evidence incomplete)'] : []),
            join(directory, name + '.json'),
          );
      } catch (error) {
        if (stagingTestBroker) {
          const partial = {
            mode,
            browser: name,
            stage,
            stagingVerification,
            identity,
            authority: grant.policyAuthority.authority,
            completedLayers: layers,
            browserResponseStatuses: renewalTraffic,
            ipc: Object.fromEntries(
              Object.entries(observations)
                .filter(([, run]) => run.ipc)
                .map(([phase, run]) => [phase, run.ipc]),
            ),
          };
          writeFileSync(
            join(directory, name + '.partial.json'),
            JSON.stringify(partial, null, 2) + '\n',
            { mode: 0o600, flag: 'wx' },
          );
        }
        throw error;
      } finally {
        await browser.close();
      }
    }
  } finally {
    proxy.close();
  }
}

main().catch(() => {
  // Playwright errors can contain cookies, grant URLs, rows or DOM content.
  console.error(
    (process.argv[2] === '--uc-read'
      ? 'UC read incomplete at '
      : 'Private editor gate failed at ') + stage,
  );
  process.exitCode = 1;
});
