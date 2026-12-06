#!/usr/bin/env node
// Operator commands for the private editor staging target. Secrets stay in owner-only files under
// --operator-dir (default ~/.config/axon/private-editor-staging) and are never printed. Every
// command that sends a secret first verifies the binding against the Vercel API (binding.mjs).
//
//   init                       create operator.json with a fresh operator key and bypass secret
//   tools                      pin the Vercel CLI entry script for minimal-PATH callers
//   register-bypass            register the bypass secret on the pinned project (by project ID)
//   bind --deployment dpl_...  provider-verify a preview and write binding.json
//   reconcile [--execute]      recover from an interrupted deploy run (dry run by default)
//   retire [--execute]         remove this tool's unbound previews whose evidence was exported
//                              (dry run by default)
//   export-evidence --deployment dpl_...  preserve a deployment's broker evidence before retiring it
//   origin                     print the verified origin
//   login [--scope table|snapshot] [--ttl-seconds N] [--session-file P] [--deployment-cookie-file P]
//                              mint a deployment-bound project session and the protection cookie
//   revoke --session-file P    terminally revoke a session minted for the bound deployment
import { createHash, randomBytes, randomInt } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, realpathSync, rmSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import assert from 'node:assert/strict';
import {
  DEFAULT_OPERATOR_DIR,
  readCookieFile,
  readOperator,
  writePrivate,
} from './operator-files.mjs';
import {
  PINNED,
  bindDeployment,
  boundDeployment,
  checkProject,
  executeReconcile,
  providerApi,
  providerState,
  readBinding,
  readJournal,
  reconcilePlan,
  updateJournal,
  vercelApi,
} from './binding.mjs';
import { aws, describeOwnedStack } from './aws-operator.mjs';

// Every request below goes only to the verified binding's origin and never follows redirects.
export async function deploymentCookie(binding, operator) {
  const res = await fetch(binding.origin + '/', {
    redirect: 'manual',
    headers: {
      'x-vercel-protection-bypass': operator.bypassSecret,
      'x-vercel-set-bypass-cookie': 'true',
    },
    signal: AbortSignal.timeout(30_000),
  });
  assert(res.status >= 300 && res.status < 400, 'bypass did not return a cookie redirect');
  assert.equal(new URL(res.headers.get('location'), binding.origin).origin, binding.origin);
  const cookies = res.headers
    .getSetCookie()
    .map((c) => c.split(';')[0])
    .map((c) => ({ name: c.slice(0, c.indexOf('=')), value: c.slice(c.indexOf('=') + 1) }));
  assert(cookies.length > 0);
  return cookies;
}

export async function projectSession(binding, operator, { scope, ttlSeconds }) {
  const res = await fetch(binding.origin + '/v1/staging-test/session', {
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
  const { expiresAtEpochMs, deploymentId } = await res.json();
  // The server binds the session to its own runtime deployment ID; it must be the bound one.
  assert.equal(deploymentId, binding.deployment.id, 'session minted by another deployment');
  const cookie = res.headers.getSetCookie().find((c) => c.startsWith('private_session='));
  const value = cookie.split(';')[0].slice('private_session='.length);
  return { cookies: [{ name: 'private_session', value }], expiresAtEpochMs };
}

export async function revokeSession(binding, operator, sessionFile) {
  const res = await fetch(binding.origin + '/v1/staging-test/control', {
    method: 'POST',
    redirect: 'manual',
    headers: {
      'content-type': 'application/json',
      'x-vercel-protection-bypass': operator.bypassSecret,
      'x-axon-staging-operator': operator.operatorKey,
      cookie: readCookieFile(sessionFile, binding),
    },
    body: JSON.stringify({ action: 'revoke' }),
    signal: AbortSignal.timeout(30_000),
  });
  return res.status;
}

function reconcileCommand(dir, { retire, execute }) {
  // Retiring is only done around a binding that also passes the journal gate.
  const boundId = retire ? readBinding(dir).deployment.id : boundDeployment(dir);
  const { deployments, aliases } = providerState();
  const plan = reconcilePlan({ journal: readJournal(dir), deployments, aliases, boundId, retire });
  if (retire) {
    const exported = new Set((readJournal(dir).evidence ?? []).map((e) => e.deploymentId));
    for (const r of plan.remove)
      if (!exported.has(r.id))
        plan.refusals.push({ id: r.id, reason: 'export its evidence first (export-evidence)' });
  }
  if (execute) executeReconcile(dir, plan);
  return { boundId: boundId ?? null, executed: execute, ...plan };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { positionals, values } = parseArgs({
    allowPositionals: true,
    options: {
      'operator-dir': { type: 'string', default: DEFAULT_OPERATOR_DIR },
      deployment: { type: 'string' },
      scope: { type: 'string', default: 'table' },
      'ttl-seconds': { type: 'string' },
      'session-file': { type: 'string' },
      'deployment-cookie-file': { type: 'string' },
      execute: { type: 'boolean', default: false },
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
      project: PINNED.teamSlug + '/' + PINNED.projectName,
      operatorKey: randomBytes(32).toString('base64url'),
      bypassSecret: Array.from({ length: 32 }, () => alphabet[randomInt(alphabet.length)]).join(''),
    });
    console.log(
      JSON.stringify({
        operatorFile: join(dir, 'operator.json'),
        operatorKeySha256: readOperator(dir).operatorKeySha256,
      }),
    );
  } else if (command === 'tools') {
    // Pin the CLI entry for minimal-PATH callers such as the runner's control subprocess.
    const found = execFileSync('sh', ['-c', 'command -v vercel'], { encoding: 'utf8' }).trim();
    const vercelCli = realpathSync(found);
    assert(/\/vercel\/dist\/vc\.js$/.test(vercelCli), 'unexpected Vercel CLI layout');
    writePrivate(join(dir, 'tools.json'), { vercelCli });
    checkProject(providerApi(dir)('/v9/projects/' + PINNED.projectId));
    console.log(JSON.stringify({ toolsFile: join(dir, 'tools.json'), vercelCli }));
  } else if (command === 'register-bypass') {
    const operator = readOperator(dir);
    checkProject(vercelApi('/v9/projects/' + PINNED.projectId));
    const body = join(dir, 'bypass-request.json');
    writePrivate(body, {
      generate: { secret: operator.bypassSecret, note: 'axon #175 private editor staging runner' },
    });
    try {
      vercelApi(`/v1/projects/${PINNED.projectId}/protection-bypass`, {
        method: 'PATCH',
        input: body,
      });
    } finally {
      rmSync(body, { force: true });
    }
    console.log(JSON.stringify({ registered: true, projectId: PINNED.projectId }));
  } else if (command === 'bind') {
    assert(/^dpl_[A-Za-z0-9]+$/.test(values.deployment ?? ''), '--deployment dpl_... is required');
    const record = bindDeployment(dir, values.deployment);
    updateJournal(dir, (j) => {
      j.bindings = [...(j.bindings ?? []), { id: record.deployment.id, at: record.verifiedAt }];
    });
    console.log(
      JSON.stringify({
        bound: record.deployment.id,
        origin: record.origin,
        bindingFile: join(dir, 'binding.json'),
      }),
    );
  } else if (command === 'reconcile' || command === 'retire') {
    console.log(
      JSON.stringify(
        reconcileCommand(dir, { retire: command === 'retire', execute: values.execute }),
      ),
    );
  } else if (command === 'export-evidence') {
    // Preserves a deployment's broker evidence (sessions by token digest, executions, ordered
    // operation records) before it is retired. Grant items are capabilities and are not exported.
    assert(/^dpl_[A-Za-z0-9]+$/.test(values.deployment ?? ''), '--deployment dpl_... is required');
    const api = providerApi(dir);
    const d = api('/v13/deployments/' + values.deployment);
    assert(
      d.projectId === PINNED.projectId &&
        d.ownerId === PINNED.teamId &&
        d.meta?.purpose === PINNED.purpose,
      'not a deployment of this project created by this tool',
    );
    const stack = describeOwnedStack(d.meta.stack);
    const items = aws('dynamodb', 'scan', '--table-name', stack.Table).Items.map((i) =>
      Object.fromEntries(Object.entries(i).map(([k, v]) => [k, Object.values(v)[0]])),
    );
    const sessions = items.filter((i) => i.kind === 'session' && i.deploymentId === d.id);
    const ids = new Set(sessions.map((i) => i.pk.slice('session#'.length)));
    const executions = items
      .filter((i) => i.kind === 'execution' && ids.has(i.pk.slice('exec#'.length)))
      .map((i) => ({
        session: i.pk.slice(5),
        requestId: i.sk,
        version: Number(i.version),
        scope: i.scope,
        mode: i.mode,
        generation: Number(i.generation),
        denied: i.denied === true,
      }));
    const partitions = {};
    for (const i of items.filter((i) => i.pk.startsWith('ops#') && ids.has(i.pk.split('#')[1]))) {
      const part = (partitions[i.pk.slice(4)] ??= { started: 0, records: [] });
      if (i.sk.startsWith('b#')) part.started++;
      else if (i.sk.startsWith('r#')) part.records.push([i.sk, JSON.parse(i.data)]);
    }
    for (const part of Object.values(partitions))
      part.records = part.records.sort(([a], [b]) => (a < b ? -1 : 1)).map(([, r]) => r);
    const evidence = {
      schema: 'axon.private-editor-staging-evidence.v1',
      deployment: {
        id: d.id,
        url: d.url,
        projectId: d.projectId,
        ownerId: d.ownerId,
        target: (d.target ?? null) === null ? 'preview' : d.target,
        meta: d.meta,
      },
      stack: { name: stack.name, id: stack.id, table: stack.Table },
      exportedAt: new Date().toISOString(),
      sessions: sessions.map((i) => ({
        id: i.pk.slice(8),
        scope: i.scope,
        createdAt: Number(i.createdAt),
        expiresAt: Number(i.expiresAt),
        revoked: i.revoked === true,
      })),
      executions,
      partitions,
    };
    const text = JSON.stringify(evidence, null, 2) + '\n';
    mkdirSync(join(dir, 'evidence'), { recursive: true, mode: 0o700 });
    const out = join(dir, 'evidence', d.id + '.json');
    writeFileSync(out, text, { mode: 0o600, flag: 'wx' });
    const sha256 = createHash('sha256').update(text).digest('hex');
    updateJournal(dir, (j) => {
      j.evidence = [
        ...(j.evidence ?? []),
        { deploymentId: d.id, file: out, sha256, at: evidence.exportedAt },
      ];
    });
    console.log(
      JSON.stringify({
        deploymentId: d.id,
        file: out,
        sha256,
        sessions: sessions.length,
        executions: executions.length,
        records: Object.values(partitions).reduce((n, p) => n + p.records.length, 0),
      }),
    );
  } else if (command === 'origin') {
    console.log(readBinding(dir).origin);
  } else if (command === 'login') {
    const binding = readBinding(dir);
    const operator = readOperator(dir);
    assert(['table', 'snapshot'].includes(values.scope));
    const sessionFile = resolve(values['session-file'] ?? join(dir, 'session.json'));
    const cookieFile = resolve(
      values['deployment-cookie-file'] ?? join(dir, 'deployment-cookies.json'),
    );
    const ttlSeconds = values['ttl-seconds'] ? Number(values['ttl-seconds']) : undefined;
    const bound = { origin: binding.origin, deploymentId: binding.deployment.id };
    writePrivate(cookieFile, { ...bound, cookies: await deploymentCookie(binding, operator) });
    const session = await projectSession(binding, operator, { scope: values.scope, ttlSeconds });
    writePrivate(sessionFile, { ...bound, cookies: session.cookies });
    console.log(
      JSON.stringify({
        origin: binding.origin,
        deploymentId: binding.deployment.id,
        scope: values.scope,
        sessionFile,
        sessionExpiresAt: new Date(session.expiresAtEpochMs).toISOString(),
        deploymentCookieFile: cookieFile,
      }),
    );
  } else if (command === 'revoke') {
    const binding = readBinding(dir);
    const status = await revokeSession(binding, readOperator(dir), resolve(values['session-file']));
    console.log(JSON.stringify({ revoked: status === 200, status }));
  } else {
    console.error(
      'usage: operator.mjs init|register-bypass|bind|reconcile|retire|origin|login|revoke',
    );
    process.exitCode = 2;
  }
}
