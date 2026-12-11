import assert from 'node:assert/strict';
import {
  BROKER_COMMIT,
  BUILD_SOURCE,
  MANIFEST_SHA256 as manifestSha256,
  combined,
  expectedManifest,
  staticRoutes,
} from './build-pin.mjs';
import { createHash } from 'node:crypto';
import { constants, openSync, fstatSync, readFileSync, closeSync } from 'node:fs';
import { request } from 'node:https';
import { createServer, validateHeaderName } from 'node:http';
import { connect } from 'node:net';
import { once } from 'node:events';

export const fixtureRevision = '8d52f15dfd303e1dec500afc5fd4d3cc29d414e2';
export const validationHost = 'private-editor.test';
const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');
const facadeModulePath = /^\/assets\/delta-facade-[a-f0-9]{16}\.wasm\.br$/;

export function targetOrigin(input) {
  const url = new URL(input);
  assert(
    url.protocol === 'https:' && (input === url.origin || input === url.origin + '/'),
    'Expected a bare HTTPS origin',
  );
  assert(
    !/^127\./.test(url.hostname) &&
      url.hostname !== '[::1]' &&
      !/(^|\.)localhost\.?$/i.test(url.hostname),
    'Use the reserved validation host for loopback trials',
  );
  return url.origin;
}

// The operator pins a verifier receipt independently of the host being tested.
export function qualificationTarget(origin, staging) {
  if (staging) {
    const { bytes, sha256, fullName } = staging;
    assert.match(
      origin,
      /^https:\/\/axon-private-editor-staging-[a-z0-9]{9}-daxis-tech\.vercel\.app$/,
    );
    assert.equal(digest(bytes), sha256);
    expectedManifest();
    const receipt = JSON.parse(bytes);
    assert.equal(receipt.schema, 'axon.private-editor-staging-verification.v1');
    assert.equal(receipt.status, 'verified');
    assert.equal(receipt.origin, origin);
    assert.equal(receipt.expected.origin, origin);
    assert.equal(receipt.expected.stagingCommit, receipt.deployment.stagingCommit);
    if (BROKER_COMMIT)
      assert(
        receipt.deployment.stagingCommit === BROKER_COMMIT,
        'receipt broker differs from the reviewed broker pin',
      );
    assert.equal(receipt.deployment.url, new URL(origin).host);
    assert.equal(receipt.deployment.target, 'preview');
    assert.match(receipt.deployment.id, /^dpl_[A-Za-z0-9]+$/);
    for (const provider of [receipt.provider.atStart, receipt.provider.atEnd]) {
      assert.equal(provider.deploymentId, receipt.deployment.id);
      assert.equal(provider.origin, origin);
      assert.equal(provider.meta.stagingCommit, receipt.deployment.stagingCommit);
      assert.equal(provider.target, 'preview');
      assert.equal(provider.readyState, 'READY');
      assert.equal(provider.public, false);
    }
    assert.equal(receipt.health.deploymentId, receipt.deployment.id);
    assert.equal(receipt.health.stagingCommit, receipt.deployment.stagingCommit);
    assert.equal(receipt.health.authority, 'mock_broker');
    for (const check of [
      'providerTeamIsExpected',
      'providerProjectIsExpected',
      'providerTargetIsPreview',
      'providerOriginIsRequested',
      'providerCommitIsExpected',
      'providerUnchangedDuringVerification',
      'healthDeploymentIsProvider',
      'healthProjectIsProvider',
      'healthCommitIsProvider',
      'healthStackIsProvider',
      'grantRootIsStackBucket',
      'grantRootIsHealth',
      'liveInventoryIsPinnedFixture',
      'brokerInventoryIsPinnedFixture',
    ])
      assert.equal(receipt.comparisons[check], true);
    assert(Object.values(receipt.comparisons).every((passed) => passed === true));
    assert.equal(receipt.deployment.authority, 'mock_broker');
    assert.match(receipt.deployment.stagingCommit, /^[0-9a-f]{40}$/);
    // The first staging deployment was withdrawn pending a broker correction.
    assert.notEqual(receipt.deployment.stagingCommit, '622e1b57b99ceee0789996fe9d52322af79db92e');
    assert.equal(receipt.build.manifestSha256, manifestSha256);
    assert.equal(receipt.build.sourceCommit, BUILD_SOURCE);
    for (const provider of [receipt.provider.atStart, receipt.provider.atEnd])
      assert.equal(provider.meta.buildSource, BUILD_SOURCE);
    assert.equal(receipt.fixtureRevision, fixtureRevision);
    assert.equal(receipt.fullName, fullName);
    return {
      mode: 'hosted-staging-test-broker',
      authorities: ['mock_broker'],
      stagingVerification: {
        sha256,
        stagingCommit: receipt.deployment.stagingCommit,
        deploymentId: receipt.deployment.id,
      },
    };
  }
  const authorities = ['unity_catalog', 'delta_sharing'];
  if (new URL(origin).hostname === validationHost)
    return { mode: 'loopback-runner-validation', authorities: [...authorities, 'mock_broker'] };
  assert(!combined, 'combined build requires the verified staging-test-broker deployment');
  return { mode: 'hosted-origin', authorities };
}

// Explicit headers on a single TLS request. Never follow a redirect or share a cookie jar.
export async function originRequest(origin, path, { bypass, cookie, body, setBypassCookie } = {}) {
  const url = new URL(path, origin);
  assert.equal(url.origin, origin);
  const headers = { 'accept-encoding': facadeModulePath.test(url.pathname) ? 'br' : 'identity' };
  if (bypass) headers['x-vercel-protection-bypass'] = bypass;
  if (setBypassCookie) headers['x-vercel-set-bypass-cookie'] = 'true';
  if (body)
    Object.assign(headers, {
      'content-type': 'application/json',
      'x-daxis-request-id': crypto.randomUUID(),
    });
  if (cookie) headers.cookie = cookie;
  const req = request(url, {
    headers,
    method: body ? 'POST' : 'GET',
    rejectUnauthorized: url.hostname !== validationHost,
    ...(url.hostname === validationHost && {
      family: 4,
      lookup: (_host, _options, done) => done(null, '127.0.0.1', 4),
    }),
    signal: AbortSignal.timeout(60_000),
  });
  req.end(body && JSON.stringify(body));
  const [response] = await once(req, 'response');
  const chunks = [];
  let size = 0;
  for await (const chunk of response) {
    size += chunk.length;
    assert(size <= 40 * 1024 * 1024, 'Response exceeds qualification bound');
    chunks.push(chunk);
  }
  return { status: response.statusCode, headers: response.headers, bytes: Buffer.concat(chunks) };
}

export async function verifyBuild(origin, protection, onPath) {
  const hashes = expectedManifest();
  const assets = Object.keys(hashes).filter((key) => key.startsWith('assets/'));
  const routes = combined
    ? staticRoutes(hashes)
    : new Map([
        ['/', 'index.html'],
        ['/connect', 'index.html'],
        ...['axon-runtime-build.json', ...assets].map((p) => ['/' + p, p]),
      ]);
  const modules = assets.filter((key) => facadeModulePath.test('/' + key));
  assert.equal(modules.length, 1);
  const modulePath = '/' + modules[0];
  let build;
  for (const [path, file] of routes) {
    onPath(path);
    const { status, bytes, headers } = await originRequest(origin, path, protection);
    assert(status === 200 && digest(bytes) === hashes[file], 'Served build mismatch at ' + path);
    if (path === '/axon-runtime-build.json') {
      build = JSON.parse(bytes);
      assert.equal(build.source_commit, BUILD_SOURCE);
      assert.equal(build.source_dirty, false);
    }
    if (path === modulePath)
      assert(
        headers['content-encoding'] === 'br' &&
          headers['content-type']?.split(';')[0] === 'application/wasm',
        'Unexpected facade delivery headers',
      );
  }
  const workers = assets.filter((key) => /^assets\/brokered-delta-worker-.*\.js$/.test(key));
  assert.equal(workers.length, 1);
  return {
    sourceCommit: build.source_commit,
    manifestSha256,
    verifiedPaths: routes.size,
    modulePath,
    moduleWireSha256: hashes[modules[0]],
    workerPath: '/' + workers[0],
  };
}

export function readSession(path, origin, deploymentId) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = fstatSync(fd);
    assert(
      stat.isFile() &&
        stat.uid === process.getuid() &&
        (stat.mode & 0o077) === 0 &&
        stat.size <= 32768,
      'Session must be a private owner-only regular file',
    );
    const session = JSON.parse(readFileSync(fd, 'utf8'));
    assert(
      session.origin === origin && Array.isArray(session.cookies) && session.cookies.length > 0,
    );
    if (deploymentId !== undefined) assert.equal(session.deploymentId, deploymentId);
    return session.cookies.map(({ name, value }) => {
      validateHeaderName(name);
      assert(
        typeof value === 'string' && /^[\x21\x23-\x2b\x2d-\x3a\x3c-\x5b\x5d-\x7e]+$/.test(value),
      );
      return { name, value, url: origin, httpOnly: true, secure: true, sameSite: 'Strict' };
    });
  } finally {
    closeSync(fd);
  }
}

// Cookies have no port boundary. Restrict TLS tunnels to the exact origin without intercepting
// browser HTTP requests (Playwright routing disables the native cache).
export async function originProxy(origin) {
  const url = new URL(origin);
  const port = Number(url.port || 443);
  const upstreamHost =
    url.hostname === validationHost ? '127.0.0.1' : url.hostname.replace(/^\[|\]$/g, '');
  let admitted = 0;
  const server = createServer((_req, res) => res.writeHead(403).end());
  server.on('connect', (req, client, head) => {
    if (req.url !== url.hostname + ':' + port) return client.destroy();
    const upstream = connect(port, upstreamHost, () => {
      admitted++;
      client.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      if (head.length) upstream.write(head);
      client.pipe(upstream).pipe(client);
    });
    client.on('error', () => upstream.destroy());
    upstream.on('error', () => client.destroy());
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {
    server: 'http://127.0.0.1:' + server.address().port,
    admitted: () => admitted,
    close: () => server.close(),
  };
}

export function browserProxyOptions(name, proxy) {
  return {
    proxy: { server: proxy.server, ...(name === 'chromium' && { bypass: '<-loopback>' }) },
    ...(name === 'firefox' && {
      firefoxUserPrefs: { 'network.proxy.allow_hijacking_localhost': true },
    }),
  };
}
