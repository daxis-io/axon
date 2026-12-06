#!/usr/bin/env node
// Operator commands for the private editor staging target. Secrets stay in owner-only files under
// --operator-dir (default ~/.config/axon/private-editor-staging) and are never printed.
//
//   init                      create operator.json with a fresh operator key and bypass secret
//   register-bypass           register the bypass secret as this project's automation bypass
//   set-origin --origin URL   record the deployed preview origin
//   login [--scope table|snapshot] [--ttl-seconds N] [--session-file P] [--deployment-cookie-file P]
//                             mint a project session and the Vercel protection cookie as runner files
import { execFileSync } from 'node:child_process';
import { randomBytes, randomInt } from 'node:crypto';
import { existsSync, mkdirSync, rmSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import assert from 'node:assert/strict';
import { DEFAULT_OPERATOR_DIR, readOperator, writePrivate } from './operator-files.mjs';

const PROJECT = 'axon-private-editor-staging';
const TEAM = 'daxis-tech';

export async function deploymentCookie(origin, bypass) {
  const res = await fetch(origin + '/', {
    redirect: 'manual',
    headers: { 'x-vercel-protection-bypass': bypass, 'x-vercel-set-bypass-cookie': 'true' },
    signal: AbortSignal.timeout(30_000),
  });
  assert(res.status >= 300 && res.status < 400, 'bypass did not return a cookie redirect');
  assert.equal(new URL(res.headers.get('location'), origin).origin, origin);
  const cookies = res.headers
    .getSetCookie()
    .map((c) => c.split(';')[0])
    .map((c) => ({ name: c.slice(0, c.indexOf('=')), value: c.slice(c.indexOf('=') + 1) }));
  assert(cookies.length > 0);
  return cookies;
}

export async function projectSession(origin, operator, { scope, ttlSeconds }) {
  const res = await fetch(origin + '/v1/staging-test/session', {
    method: 'POST',
    redirect: 'manual',
    headers: {
      'content-type': 'application/json',
      'x-vercel-protection-bypass': operator.bypassSecret,
      'x-axon-staging-operator': operator.operatorKey,
    },
    body: JSON.stringify({ scope, ...(ttlSeconds && { ttlSeconds }) }),
    signal: AbortSignal.timeout(30_000),
  });
  assert.equal(res.status, 201, 'session login failed with ' + res.status);
  const { expiresAtEpochMs } = await res.json();
  const cookie = res.headers.getSetCookie().find((c) => c.startsWith('private_session='));
  const value = cookie.split(';')[0].slice('private_session='.length);
  return { cookies: [{ name: 'private_session', value }], expiresAtEpochMs };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      'operator-dir': { type: 'string', default: DEFAULT_OPERATOR_DIR },
      origin: { type: 'string' },
      scope: { type: 'string', default: 'table' },
      'ttl-seconds': { type: 'string' },
      'session-file': { type: 'string' },
      'deployment-cookie-file': { type: 'string' },
    },
  });
  const dir = resolve(values['operator-dir']);
  const command = positionals[0];
  if (command === 'init') {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    assert(!existsSync(join(dir, 'operator.json')), 'operator.json already exists');
    const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789';
    writePrivate(join(dir, 'operator.json'), {
      schema: 'axon.private-editor-staging-operator.v1',
      project: TEAM + '/' + PROJECT,
      operatorKey: randomBytes(32).toString('base64url'),
      bypassSecret: Array.from({ length: 32 }, () => alphabet[randomInt(alphabet.length)]).join(''),
    });
    console.log(
      JSON.stringify({
        operatorFile: join(dir, 'operator.json'),
        operatorKeySha256: readOperator(dir).operatorKeySha256,
      }),
    );
  } else if (command === 'register-bypass') {
    const operator = readOperator(dir);
    const body = join(dir, 'bypass-request.json');
    writePrivate(body, {
      generate: { secret: operator.bypassSecret, note: 'axon #175 private editor staging runner' },
    });
    try {
      execFileSync(
        'vercel',
        [
          'api',
          `/v1/projects/${PROJECT}/protection-bypass`,
          '-X',
          'PATCH',
          '--input',
          body,
          '--silent',
          '--scope',
          TEAM,
        ],
        { stdio: ['ignore', 'ignore', 'inherit'] },
      );
    } finally {
      rmSync(body, { force: true });
    }
    console.log(JSON.stringify({ registered: true, project: TEAM + '/' + PROJECT }));
  } else if (command === 'set-origin') {
    const operator = readOperator(dir);
    const origin = new URL(values.origin).origin;
    assert.equal(origin, values.origin.replace(/\/$/, ''));
    const { dir: _d, operatorKeySha256: _h, ...stored } = operator;
    writePrivate(join(dir, 'operator.json'), { ...stored, origin });
    console.log(JSON.stringify({ origin }));
  } else if (command === 'login') {
    const operator = readOperator(dir);
    assert(operator.origin, 'run set-origin first');
    assert(['table', 'snapshot'].includes(values.scope));
    const sessionFile = resolve(values['session-file'] ?? join(dir, 'session.json'));
    const cookieFile = resolve(
      values['deployment-cookie-file'] ?? join(dir, 'deployment-cookies.json'),
    );
    const ttlSeconds = values['ttl-seconds'] ? Number(values['ttl-seconds']) : undefined;
    const outer = await deploymentCookie(operator.origin, operator.bypassSecret);
    writePrivate(cookieFile, { origin: operator.origin, cookies: outer });
    const session = await projectSession(operator.origin, operator, {
      scope: values.scope,
      ttlSeconds,
    });
    writePrivate(sessionFile, { origin: operator.origin, cookies: session.cookies });
    console.log(
      JSON.stringify({
        origin: operator.origin,
        scope: values.scope,
        sessionFile,
        sessionExpiresAt: new Date(session.expiresAtEpochMs).toISOString(),
        deploymentCookieFile: cookieFile,
      }),
    );
  } else {
    console.error('usage: operator.mjs init|register-bypass|set-origin|login [options]');
    process.exitCode = 2;
  }
}
