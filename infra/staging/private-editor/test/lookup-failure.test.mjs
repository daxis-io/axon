// Inconclusive provider and AWS lookups during recovery and resumed teardown. Synthetic provider
// doubles only: no provider, AWS or live deployment is called, and nothing live is destroyed.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  PINNED,
  bindDeployment,
  readBinding,
  readJournal,
  reconcileOnce,
  updateJournal,
  writeJournal,
} from '../binding.mjs';
import { writePrivate } from '../operator-files.mjs';
import { LookupError, classifyAwsFailure, classifyVercelFailure, parseOutput } from '../lookup.mjs';

const absent = (what) => new LookupError('absent', what + ': not found');
const inconclusive = (what) => new LookupError('inconclusive', what + ': timed out');

test('only service-confirmed not-found is absence; everything else is inconclusive', () => {
  assert.equal(classifyVercelFailure('Error: Deployment not found (404)\n').kind, 'absent');
  assert.equal(classifyVercelFailure('Error: Project not found. (404)').kind, 'absent');
  for (const stderr of [
    'Error: Not authorized (403)',
    'Error: Request timed out',
    'Error: Internal (500)',
    '',
    undefined,
  ])
    assert.equal(classifyVercelFailure(stderr).kind, 'inconclusive', String(stderr));
  assert.equal(
    classifyAwsFailure(
      'An error occurred (ValidationError) when calling the DescribeStacks operation: Stack with id arn:aws:cloudformation:us-east-2:1:stack/x/y does not exist',
    ).kind,
    'absent',
  );
  assert.equal(
    classifyAwsFailure(
      'An error occurred (NoSuchBucket) when calling the ListObjectsV2 operation: The specified bucket does not exist',
    ).kind,
    'absent',
  );
  for (const stderr of [
    'An error occurred (AccessDenied) when calling the ListObjectsV2 operation: Access Denied',
    'An error occurred (ExpiredToken) when calling the DescribeStacks operation: expired',
    'An error occurred (Throttling) when calling the DescribeStacks operation: Rate exceeded',
    'Could not connect to the endpoint URL: "https://cloudformation.us-east-2.amazonaws.com/"',
    'An error occurred (ValidationError) when calling the DescribeStacks operation: 1 validation error',
    '',
  ])
    assert.equal(classifyAwsFailure(stderr).kind, 'inconclusive', stderr);
  assert.throws(
    () => parseOutput('<html>gateway</html>', 'provider'),
    (e) => e.kind === 'inconclusive',
  );
});

// ---- Reconciliation with an existing binding --------------------------------------------------

const COMMIT = 'a'.repeat(40);
const STACK = 'axon-private-editor-stg-20261206t2024z';
const preview = (id, hash, over = {}) => ({
  id,
  url: `axon-private-editor-staging-${hash}-daxis-tech.vercel.app`,
  name: PINNED.projectName,
  projectId: PINNED.projectId,
  ownerId: PINNED.teamId,
  team: { id: PINNED.teamId, slug: PINNED.teamSlug },
  target: null,
  readyState: 'READY',
  public: false,
  alias: [],
  automaticAliases: [],
  createdAt: 600,
  meta: { purpose: PINNED.purpose, stagingCommit: COMMIT, stack: STACK },
  oidcTokenClaims: {
    sub: PINNED.oidcSubject,
    environment: 'preview',
    project_id: PINNED.projectId,
    owner_id: PINNED.teamId,
  },
  ...over,
});

function provider() {
  const deployments = new Map([
    ['dpl_New', preview('dpl_New', 'new000003')],
    ['dpl_Prod', preview('dpl_Prod', 'prod00003', { target: 'production', createdAt: 550 })],
  ]);
  const p = { deployments, mode: 'healthy', gone: new Set() };
  p.api = (path) => {
    if (path.startsWith('/v6/deployments'))
      return {
        deployments: [...deployments.values()].map((d) => ({
          uid: d.id,
          url: d.url,
          target: d.target,
          meta: d.meta,
          createdAt: d.createdAt,
        })),
        pagination: {},
      };
    if (path.startsWith('/v4/aliases')) return { aliases: [] };
    const id = path.replace('/v13/deployments/', '');
    if (id === 'dpl_New' && p.mode === 'timeout') throw inconclusive('provider');
    if (id === 'dpl_New' && p.mode === 'denied')
      throw new LookupError('inconclusive', 'provider: 403');
    if (id === 'dpl_New' && p.mode === 'malformed') return { id: 'dpl_New', url: 'x' };
    if (p.gone.has(id) || !deployments.has(id)) throw absent('provider');
    return deployments.get(id);
  };
  return p;
}

function interruptedAfterBinding() {
  const dir = mkdtempSync(join(tmpdir(), 'axon-lookup-test-'));
  writePrivate(join(dir, 'operator.json'), {
    schema: 'axon.private-editor-staging-operator.v1',
    project: 'daxis-tech/axon-private-editor-staging',
  });
  const p = provider();
  bindDeployment(dir, 'dpl_New', p.api);
  writeJournal(dir, {
    schema: 'axon.private-editor-staging-journal.v1',
    projectId: PINNED.projectId,
    runs: [],
  });
  updateJournal(dir, (j) =>
    j.runs.push({
      runId: 'r1',
      status: 'deployed',
      startedAt: 500,
      before: [],
      bindingIntent: 'dpl_New',
      deployments: [
        { id: 'dpl_Prod', target: 'production', disposition: 'pending' },
        { id: 'dpl_New', target: null, disposition: 'pending' },
      ],
    }),
  );
  return { dir, p };
}

for (const mode of ['timeout', 'denied', 'malformed'])
  test(`a ${mode} binding lookup halts reconciliation and preserves journal and preview; a later retry recovers`, () => {
    const { dir, p } = interruptedAfterBinding();
    const journalBefore = readFileSync(join(dir, 'journal.json'));
    const bindingBefore = readFileSync(join(dir, 'binding.json'));
    const removed = [];
    p.mode = mode;
    assert.throws(
      () => reconcileOnce(dir, { api: p.api, execute: true, remove: (url) => removed.push(url) }),
      /reconciliation halted/,
    );
    assert.deepEqual(removed, []);
    assert.deepEqual(readFileSync(join(dir, 'journal.json')), journalBefore);
    assert.deepEqual(readFileSync(join(dir, 'binding.json')), bindingBefore);
    // Later, the provider answers.
    p.mode = 'healthy';
    const result = reconcileOnce(dir, {
      api: p.api,
      execute: true,
      remove: (url) => removed.push(url),
    });
    assert.equal(result.boundId, 'dpl_New');
    assert.deepEqual(removed, [p.deployments.get('dpl_Prod').url]);
    assert.equal(readJournal(dir).runs[0].status, 'bound');
    assert.equal(readBinding(dir, p.api).deployment.id, 'dpl_New');
  });

test('a confirmed-absent binding unblocks reconciliation but its deployment is still never removed', () => {
  const { dir, p } = interruptedAfterBinding();
  p.gone.add('dpl_New'); // the provider says 404, yet the listing still shows it
  const removed = [];
  const result = reconcileOnce(dir, {
    api: p.api,
    execute: true,
    remove: (url) => removed.push(url),
  });
  assert.equal(result.boundId, null);
  assert.deepEqual(removed, [p.deployments.get('dpl_Prod').url]);
  assert(result.unbound.some((u) => u.id === 'dpl_New' && u.protected));
});
