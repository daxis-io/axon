import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { constants, openSync, fstatSync, readFileSync, closeSync } from 'node:fs';
import { request } from 'node:https';
import { createServer, validateHeaderName } from 'node:http';
import { connect } from 'node:net';
import { once } from 'node:events';
import { FACADE_MODULE } from '../../src/services/facade-assets.ts';

export const validationHost = 'private-editor.test';
const manifestSha256 = 'ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a';
const digest = (bytes) => createHash('sha256').update(bytes).digest('hex');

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

// This deployment serves the pinned app over private S3 with a first-party test broker.
export function qualificationTarget(origin, stagingTestBroker) {
  if (stagingTestBroker) {
    assert.equal(origin, 'https://axon-private-editor-staging-msitlguas-daxis-tech.vercel.app');
    return { mode: 'hosted-staging-test-broker', authorities: ['mock_broker'] };
  }
  const authorities = ['unity_catalog', 'delta_sharing'];
  if (new URL(origin).hostname === validationHost)
    return { mode: 'loopback-runner-validation', authorities: [...authorities, 'mock_broker'] };
  return { mode: 'hosted-origin', authorities };
}

// Explicit headers on a single TLS request. Never follow a redirect or share a cookie jar.
export async function originRequest(origin, path, { bypass, cookie, body, setBypassCookie } = {}) {
  const url = new URL(path, origin);
  assert.equal(url.origin, origin);
  const headers = { 'accept-encoding': url.pathname === FACADE_MODULE ? 'br' : 'identity' };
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
  const manifest = execFileSync(
    'tar',
    ['-xOzf', '../../docs/program/editor-private-delta/receipts.tar.gz', 'bundle-manifest.json'],
    { env: { PATH: process.env.PATH } },
  );
  assert.equal(digest(manifest), manifestSha256);
  const hashes = JSON.parse(manifest);
  const assets = Object.keys(hashes).filter((key) => key.startsWith('assets/'));
  const paths = ['axon-runtime-build.json', 'connect', '', ...assets];
  let build;
  for (const path of paths) {
    onPath('/' + path);
    const { status, bytes, headers } = await originRequest(origin, '/' + path, protection);
    assert(
      status === 200 &&
        digest(bytes) === hashes[path === 'connect' || path === '' ? 'index.html' : path],
      'Served #175 build mismatch at /' + path,
    );
    if (path === 'axon-runtime-build.json') build = JSON.parse(bytes);
    if ('/' + path === FACADE_MODULE)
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
    verifiedPaths: paths.length,
    moduleWireSha256: hashes[FACADE_MODULE.slice(1)],
    workerPath: '/' + workers[0],
  };
}

export function readSession(path, origin) {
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
