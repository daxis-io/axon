// Inconclusive provider and AWS lookups during recovery and resumed teardown. Synthetic provider
// doubles only: no provider, AWS or live deployment is called, and nothing live is destroyed.
import test from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync } from 'node:fs';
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
import {
  confirmations,
  observeWith,
  operatorDirPlan,
  runTeardown,
  teardownPlan,
} from '../teardown.mjs';
import { fixture } from './harness.mjs';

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

// ---- Resumed teardown -----------------------------------------------------------------------

const ownedStack = (status = 'UPDATE_COMPLETE') => ({
  StackName: STACK,
  StackId: 'arn:aws:cloudformation:us-east-2:1:stack/' + STACK + '/one',
  StackStatus: status,
  Tags: [
    { Key: 'Project', Value: 'Axon' },
    { Key: 'Environment', Value: 'staging' },
    { Key: 'Purpose', Value: 'private-editor-qualification' },
    { Key: 'PullRequest', Value: 'daxis-io/axon/pull/175' },
  ],
  Outputs: [
    { OutputKey: 'Bucket', OutputValue: 'bucket-one' },
    { OutputKey: 'Table', OutputValue: 'table' },
    { OutputKey: 'RoleArn', OutputValue: 'arn:role/broker' },
    { OutputKey: 'OidcProviderArn', OutputValue: 'arn:oidc' },
  ],
});

// A synthetic world with per-operation fault budgets: faults.name = number of inconclusive
// answers to give before answering normally.
function world() {
  const dir = mkdtempSync(join(tmpdir(), 'axon-teardown-test-'));
  writePrivate(join(dir, 'operator.json'), {
    schema: 'axon.private-editor-staging-operator.v1',
    project: 'daxis-tech/axon-private-editor-staging',
  });
  writePrivate(join(dir, 'session.json'), {});
  writePrivate(join(dir, 'binding.json'), {});
  const w = {
    dir,
    project: { id: PINNED.projectId, accountId: PINNED.teamId, name: PINNED.projectName },
    stack: ownedStack(),
    objects: fixture.objects.map((o) => ({
      key: 'orders/' + o.path,
      sizeBytes: o.sizeBytes,
      etag: o.etag,
    })),
    faults: {},
    calls: { removeProject: 0, deleteObject: 0, deleteStack: 0 },
    journal: undefined,
  };
  const fault = (name) => {
    if (w.faults[name] > 0) {
      w.faults[name]--;
      throw inconclusive(name);
    }
  };
  w.o = {
    getProject: () => {
      fault('getProject');
      if (!w.project) throw absent('project');
      return w.project;
    },
    projectState: () => ({
      deployments: w.project ? [{ id: 'dpl_Bound', meta: { purpose: PINNED.purpose } }] : [],
      aliases: [],
    }),
    getDomains: () => [],
    hasBinding: () => existsSync(join(dir, 'binding.json')),
    verifyBinding: () => {
      fault('verifyBinding');
      if (!w.project) throw absent('deployment');
      return { deployment: { id: 'dpl_Bound' }, meta: { stack: STACK } };
    },
    describeStack: () => {
      fault('describeStack');
      if (w.stack === 'absent') throw absent('stack');
      return w.stack;
    },
    getTemplate: () =>
      'VercelOidcProvider:\n    Type: AWS::IAM::OIDCProvider\n    DeletionPolicy: Retain\n',
    listBucket: () => {
      fault('listBucket');
      return w.objects;
    },
    getOidcProvider: () => ({}),
    rolesTrusting: () => ['arn:role/broker'],
    pinned: () => fixture.objects,
    operatorDir: () => operatorDirPlan(dir),
    fileAbsent: (p) => !existsSync(p),
  };
  w.deps = {
    save: (state) => (w.journal = structuredClone(state)),
    removeProject: () => {
      fault('removeProject');
      w.calls.removeProject++;
      w.project = null;
    },
    deleteObject: (bucket, key) => {
      fault('deleteObject');
      w.calls.deleteObject++;
      w.objects = w.objects.filter((o) => o.key !== key);
    },
    deleteStack: () => {
      fault('deleteStack');
      w.calls.deleteStack++;
      w.stack = ownedStack('DELETE_COMPLETE');
    },
    removeFile: (p) => {
      const { unlinkSync } = fsSync;
      unlinkSync(p);
    },
    confirm: confirmations(w.o),
  };
  w.attempt = async () => {
    const record = w.journal && structuredClone(w.journal);
    const plan = teardownPlan(
      observeWith({ stackName: STACK, record, deleteOidcProvider: false }, w.o),
      record,
    );
    return runTeardown(plan, record, w.deps);
  };
  w.statuses = () => w.journal.steps.map((s) => s.status);
  w.credentialsPresent = () =>
    existsSync(join(dir, 'session.json')) && existsSync(join(dir, 'operator.json'));
  return w;
}
const fsSync = await import('node:fs');

test('an inconclusive describe-stacks on resume halts without marking steps or cleaning credentials', async () => {
  const w = world();
  w.faults.deleteStack = 1; // the delete call times out
  await assert.rejects(w.attempt(), /timed out/);
  assert.deepEqual(w.statuses(), ['done', 'done', 'started', 'pending']);
  const journal = structuredClone(w.journal);
  w.faults.describeStack = 1; // resume: the stack lookup is inconclusive
  await assert.rejects(w.attempt(), /describeStack: timed out/);
  assert.deepEqual(w.journal, journal, 'journal untouched');
  assert(w.credentialsPresent());
  // A later attempt sees the stack still live, deletes it and confirms.
  const done = await w.attempt();
  assert.deepEqual(
    done.steps.map((s) => s.status),
    ['done', 'done', 'done', 'done'],
  );
  assert.equal(w.calls.deleteStack, 1);
  assert.equal(w.calls.removeProject, 1);
  assert.equal(w.calls.deleteObject, fixture.objects.length);
  assert(!w.credentialsPresent());
});

test('an effect that cannot be confirmed leaves its step started and keeps credentials', async () => {
  const w = world();
  // The delete succeeds, but the confirming describe-stacks right after it is inconclusive.
  const describe = w.o.describeStack;
  let confirmFailures = 1;
  w.o.describeStack = (id) => {
    if (w.calls.deleteStack === 1 && confirmFailures-- > 0) throw inconclusive('describeStack');
    return describe(id);
  };
  w.deps.confirm = confirmations(w.o);
  await assert.rejects(w.attempt(), /describeStack: timed out/);
  assert.deepEqual(w.statuses(), ['done', 'done', 'started', 'pending']);
  assert(w.credentialsPresent());
  // Retry: the stack is DELETE_COMPLETE, positively observed; nothing is deleted twice.
  await w.attempt();
  assert.deepEqual(w.statuses(), ['done', 'done', 'done', 'done']);
  assert.equal(w.calls.deleteStack, 1);
  assert(!w.credentialsPresent());
});

test('denied or timed-out bucket and project reads are never treated as absence', async () => {
  for (const name of ['listBucket', 'getProject', 'verifyBinding']) {
    const w = world();
    w.faults[name] = 1;
    await assert.rejects(w.attempt(), new RegExp(name + ': timed out'));
    assert.equal(w.journal, undefined, name + ': nothing journaled');
    assert.deepEqual(w.calls, { removeProject: 0, deleteObject: 0, deleteStack: 0 });
    assert(w.credentialsPresent());
  }
  // A project that is still visible after removal is not confirmed; the step stays started.
  const w = world();
  w.deps.removeProject = () => w.calls.removeProject++; // eventual consistency: still listed
  await assert.rejects(w.attempt(), /remove-vercel-project: effect not confirmed/);
  assert.deepEqual(w.statuses(), ['started', 'pending', 'pending', 'pending']);
  w.project = null; // later the provider confirms it is gone
  await w.attempt();
  assert.deepEqual(w.statuses(), ['done', 'done', 'done', 'done']);
  assert.equal(w.calls.removeProject, 1, 'a confirmed-absent project is not removed again');
});
