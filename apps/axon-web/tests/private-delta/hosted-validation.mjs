// End-to-end runner validation on an explicitly loopback, protected test origin.
import assert from 'node:assert/strict';
import { hash, verifyUcRead } from './uc-read.mjs';
import { phaseEvidence } from './staging-evidence.mjs';
import { createServer } from 'node:net';
import { once } from 'node:events';
import { chromium, firefox, webkit } from '@playwright/test';
import { originProxy, browserProxyOptions, validationHost } from './hosted-origin.mjs';
import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, writeFileSync, readFileSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { promisify } from 'node:util';
import { preview } from 'vite';
import { privateFixture, fullName } from './broker.mjs';
import { CHECKSUM_SOURCE, expectedManifest } from './build-pin.mjs';

const buildSource = process.env.AXON_STAGING_BUILD_SOURCE ?? CHECKSUM_SOURCE;
const manifest = expectedManifest(buildSource);
const runtime = JSON.parse(readFileSync(resolve('dist', 'axon-runtime-build.json'), 'utf8'));
assert.equal(runtime.source_commit, buildSource, 'dist source does not match the selected build');
assert.equal(runtime.source_dirty, false, 'loopback validation requires a clean dist');
const modules = Object.keys(manifest).filter((asset) =>
  /^assets\/delta-facade-[a-f0-9]{16}\.wasm\.br$/.test(asset),
);
assert.equal(modules.length, 1);
const facadePath = '/' + modules[0];
const facadeBytes = statSync(resolve('dist', modules[0])).size;

const run = promisify(execFile);
const bypass = randomUUID(),
  deployment = randomUUID();
const fixture = await privateFixture();
fixture.control.scope = 'table';
let tamper = true;
let simulateUc = false;
let brokerRequests = 0;
let sessionsBeforeIdentity = 0;
const temp = mkdtempSync(join(tmpdir(), 'axon-origin-test-'));
const session = join(temp, 'session.json');
const outerSession = join(temp, 'outer.json');
const server = await preview({
  logLevel: 'error',
  preview: { host: '127.0.0.1', port: 0, allowedHosts: [validationHost] },
  plugins: [
    {
      name: 'protected-test-origin',
      enforce: 'pre',
      configurePreviewServer(vite) {
        vite.middlewares.use((req, res, next) => {
          if (req.url === '/runner-health') return res.end('ready');
          const cookies = (req.headers.cookie ?? '').split('; ');
          if (tamper && cookies.includes('private_session=' + fixture.control.session))
            sessionsBeforeIdentity++;
          const hasHeader = req.headers['x-vercel-protection-bypass'] === bypass;
          if (!hasHeader && !cookies.includes('deployment=' + deployment))
            return res.writeHead(401).end();
          if (hasHeader && req.headers['x-vercel-set-bypass-cookie'] === 'true')
            return res
              .writeHead(302, {
                location: '/',
                'set-cookie': 'deployment=' + deployment + '; Secure; HttpOnly; Path=/',
              })
              .end();
          if (tamper && req.url === facadePath) return res.end('wrong artifact');
          if (req.url.startsWith('/v1/catalog/') || req.url.startsWith('/object-grants/')) {
            brokerRequests++;
            fixture.control.phase = readFileSync(join(temp, 'phase'), 'utf8');
            res.on('finish', () =>
              writeFileSync(
                join(temp, 'operations.json'),
                JSON.stringify(fixture.control.records),
                { mode: 0o600 },
              ),
            );
            req.headers.cookie = cookies
              .filter((cookie) => cookie.startsWith('private_session='))
              .join('; ');
          }
          if (simulateUc && req.url === '/v1/catalog/read-access-plan') {
            const end = res.end;
            res.end = function (bytes) {
              if (res.statusCode !== 200) return end.call(this, bytes);
              const plan = JSON.parse(bytes);
              plan.policyAuthority.authority = 'unity_catalog';
              const body = JSON.stringify(plan);

              return end.call(this, body);
            };
          }
          if (simulateUc && req.url.startsWith('/object-grants/') && req.url.includes('/range?'))
            res.setHeader('x-amz-request-id', randomUUID());
          fixture.handle(req, res, next).catch(next);
        });
      },
    },
  ],
});
try {
  const origin = 'https://' + validationHost + ':' + server.httpServer.address().port;
  writeFileSync(
    session,
    JSON.stringify({
      origin,
      cookies: [{ name: 'private_session', value: fixture.control.session }],
    }),
    { mode: 0o600 },
  );
  const env = {
    ...process.env,
    AXON_STAGING_BUILD_SOURCE: buildSource,
    PLAYWRIGHT_BASE_URL: origin,
    AXON_PRIVATE_TABLE: fullName,
    AXON_PRIVATE_SESSION_FILE: session,
    VERCEL_AUTOMATION_BYPASS_SECRET: bypass,
    AXON_RECEIPTS: temp,
    AXON_DEPLOYMENT_COOKIE_FILE: '',
    AXON_PRIVATE_CONTROL: resolve('tests/private-delta/loopback-control.mjs'),
    AXON_LOOPBACK_CONTROL_DIR: temp,
  };
  const command = () =>
    run(process.execPath, ['tests/private-delta/hosted.mjs', ...process.argv.slice(2)], {
      env,
      timeout: 180000,
    });
  await assert.rejects(
    command,
    (err) =>
      err.code === 1 &&
      err.stderr.trim() ===
        'Private editor gate failed at served build identity (before project session) ' +
          facadePath,
  );
  assert.equal(brokerRequests, 0);
  assert.equal(sessionsBeforeIdentity, 0);
  assert.deepEqual(readdirSync(temp), ['session.json']);
  console.log('Altered facade rejected before any broker request.');
  // A host-scoped secure cookie would otherwise follow this host to a different TLS port.
  const proxy = await originProxy(origin);
  let connections = 0;
  const other = createServer((socket) => {
    connections++;
    socket.destroy();
  }).listen(0, '127.0.0.1');
  await once(other, 'listening');
  try {
    for (const [name, engine] of Object.entries({ chromium, firefox, webkit })) {
      if (process.argv[2] && name !== process.argv[2]) continue;
      const before = proxy.admitted();
      const browser = await engine.launch(browserProxyOptions(name, proxy));
      try {
        const page = await browser.newPage({ ignoreHTTPSErrors: true });
        console.log(name, 'checking exact-origin egress');
        assert.equal(
          (
            await page.goto(origin + '/runner-health', { waitUntil: 'commit', timeout: 10000 })
          ).status(),
          200,
        );
        await assert.rejects(
          page.goto('https://' + validationHost + ':' + other.address().port, { timeout: 3000 }),
        );
        assert(proxy.admitted() > before);
        assert.equal(connections, 0, name + ' bypassed the origin proxy');
      } finally {
        await browser.close();
      }
    }
  } finally {
    other.close();
    proxy.close();
  }
  writeFileSync(join(temp, 'phase'), 'ordinary');
  tamper = false;
  const { stdout, stderr } = await command();
  assert.equal(stderr, '');
  const runs = readdirSync(temp).filter((name) => name.startsWith('loopback-runner-validation-'));
  assert.equal(runs.length, 1);
  const receipts = join(temp, runs[0]);
  for (const file of readdirSync(receipts)) {
    const raw = readFileSync(join(receipts, file), 'utf8');
    for (const secret of [bypass, deployment, fixture.control.session])
      assert(!(raw + stdout + stderr).includes(secret));
    fixture.control.assertRedacted(raw + stdout + stderr);
    const receipt = JSON.parse(raw);
    assert.equal(receipt.mode, 'loopback-runner-validation');
    assert.deepEqual(
      receipt.exactReads.map((r) => [r.version, r.ipc.rows]),
      [
        [7, 2],
        [6, 1],
      ],
    );
    assert.equal(receipt.reconnect.staleRows, 0);
    assert.equal(receipt.renewalApproveDeny.approvedExactRetry, true);
    assert.equal(receipt.renewalApproveDeny.recoveryIpc.rows, 1);
    assert.equal(receipt.perLayerCosts.approved.cdn, null);
    assert(receipt.perLayerCosts.approved.storage.requests > 0);
    if (receipt.browser === 'chromium')
      assert(receipt.module.workers.some((w) => w.timing?.encodedBodySize === facadeBytes));
  }
  const ops = fixture.control.records.filter((r) => r.phase === 'approved');
  const id = ops[0].requestId;
  const input = { requestIds: [id], phase: 'approved' };
  const evidence = { requestIds: [id], operations: ops.filter((r) => r.requestId === id) };
  phaseEvidence(input, evidence);
  assert.throws(() => phaseEvidence({ ...input, requestIds: ['unrelated-run'] }, evidence));
  assert.throws(() =>
    phaseEvidence(input, {
      ...evidence,
      operations: evidence.operations.map((r) =>
        r.code === 'grant_expired' ? { ...r, code: 'blocked' } : r,
      ),
    }),
  );
  assert.throws(() =>
    phaseEvidence(input, {
      ...evidence,
      operations: evidence.operations.map((r) =>
        r.action === 'range' && r.generation === 2 ? { ...r, start: r.start + 1 } : r,
      ),
    }),
  );
  // Separately exercise ordinary signed-in access with generic edge protection and no adapter.
  writeFileSync(
    outerSession,
    JSON.stringify({ origin, cookies: [{ name: 'deployment', value: deployment }] }),
    { mode: 0o600 },
  );
  const plain = join(temp, 'ordinary-run');
  const ordinary = await run(
    process.execPath,
    ['tests/private-delta/hosted.mjs', process.argv[2] ?? 'chromium'],
    {
      env: {
        ...env,
        AXON_PRIVATE_CONTROL: '',
        VERCEL_AUTOMATION_BYPASS_SECRET: '',
        AXON_DEPLOYMENT_COOKIE_FILE: outerSession,
        AXON_RECEIPTS: plain,
      },
      timeout: 120000,
    },
  );
  const dir = join(plain, readdirSync(plain)[0]);
  const raw = readFileSync(join(dir, readdirSync(dir)[0]), 'utf8');
  fixture.control.assertRedacted(raw + ordinary.stdout + ordinary.stderr);
  assert(!(raw + ordinary.stdout + ordinary.stderr).includes(deployment));
  const basic = JSON.parse(raw);
  assert.deepEqual(
    basic.exactReads.map((r) => [r.version, r.ipc.rows]),
    [
      [7, 2],
      [6, 1],
    ],
  );
  assert.match(basic.renewalApproveDeny, /^unavailable/);
  assert.match(basic.perLayerCosts, /^unavailable/);
  // A working editor and a broker pretending to be UC can only create a pending capture.
  simulateUc = true;
  const ucOutput = join(temp, 'uc-capture');
  await assert.rejects(
    run(
      process.execPath,
      ['tests/private-delta/hosted.mjs', '--uc-read', process.argv[2] ?? 'chromium'],
      {
        env: {
          ...env,
          AXON_PRIVATE_CONTROL: '',
          AXON_RECEIPTS: ucOutput,
          AXON_UC_AUTHORITY_SHA256: hash('fixture'),
          AXON_UC_READER_SHA256: hash('reader'),
          AXON_UC_DENIED_SHA256: hash('denied'),
        },
        timeout: 120000,
      },
    ),
    (err) => err.code === 2 && err.stdout.includes('UC read incomplete'),
  );
  const ucDir = join(ucOutput, readdirSync(ucOutput)[0]);
  const pending = JSON.parse(readFileSync(join(ucDir, readdirSync(ucDir)[0])));
  assert.equal(pending.mode, 'loopback-runner-validation');
  assert.equal(pending.status, 'incomplete');
  assert(pending.ranges.length > 0);
  assert.throws(() => verifyUcRead(pending));
  console.log('Mock UC self-label captured a data range and remained incomplete.');
  console.log(ordinary.stdout.trim());
  console.log(stdout.trim());
} finally {
  for (const path of [session, outerSession]) rmSync(path, { force: true });
  await server.close();
  await fixture.close();
}
