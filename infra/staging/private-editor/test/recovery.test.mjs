// Interrupted deploy and teardown recovery, on synthetic provider and AWS state. Nothing here
// calls a provider, AWS or a live deployment; the operator directory is a real temp directory.
import test from 'node:test';
import assert from 'node:assert/strict';
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  symlinkSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  PINNED,
  bindDeployment,
  boundDeployment,
  executeReconcile,
  readBinding,
  readJournal,
  reconcilePlan,
  updateJournal,
  writeJournal,
} from '../binding.mjs';
import { writePrivate } from '../operator-files.mjs';
import { operatorDirPlan, runTeardown, teardownPlan } from '../teardown.mjs';
import { fixture } from './harness.mjs';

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
  createdAt: 1000,
  meta: { purpose: PINNED.purpose, stagingCommit: COMMIT, stack: STACK },
  oidcTokenClaims: {
    sub: PINNED.oidcSubject,
    environment: 'preview',
    project_id: PINNED.projectId,
    owner_id: PINNED.teamId,
  },
  ...over,
});
const operatorDir = () => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-operator-test-'));
  writePrivate(join(dir, 'operator.json'), {
    schema: 'axon.private-editor-staging-operator.v1',
    project: PINNED.teamSlug + '/' + PINNED.projectName,
  });
  return dir;
};
const world = (...deployments) => {
  const byId = new Map(deployments.map((d) => [d.id, d]));
  const api = (path) => {
    const d = byId.get(path.replace('/v13/deployments/', ''));
    if (!d) throw new Error('404');
    return d;
  };
  const listing = () =>
    [...byId.values()].map((d) => ({
      id: d.id,
      url: d.url,
      target: d.target,
      meta: d.meta,
      createdAt: d.createdAt,
    }));
  return { byId, api, listing };
};

test('a deploy interrupted after binding.json is written keeps the provider-verified preview', () => {
  const dir = operatorDir();
  const w = world(
    preview('dpl_Old', 'old000001', { createdAt: 100 }),
    preview('dpl_New', 'new000001', { createdAt: 600 }),
    preview('dpl_Prod', 'prod00001', { createdAt: 550, target: 'production' }),
  );
  bindDeployment(dir, 'dpl_Old', w.api);
  writeJournal(dir, {
    schema: 'axon.private-editor-staging-journal.v1',
    projectId: PINNED.projectId,
    runs: [
      {
        runId: 'r0',
        status: 'bound',
        startedAt: 50,
        before: [],
        deployments: [{ id: 'dpl_Old', disposition: 'bound' }],
      },
    ],
  });
  // deploy.mjs: journal the run and its deployments, journal the intent, write binding.json ...
  updateJournal(dir, (j) =>
    j.runs.push({
      runId: 'r1',
      status: 'deployed',
      startedAt: 500,
      before: ['dpl_Old'],
      bindingIntent: 'dpl_New',
      deployments: [
        { id: 'dpl_Prod', target: 'production', disposition: 'pending' },
        { id: 'dpl_New', target: null, disposition: 'pending' },
      ],
    }),
  );
  bindDeployment(dir, 'dpl_New', w.api);
  // ... and stop before the journal records the run as bound.
  assert.throws(() => readBinding(dir, w.api), /interrupted/);
  const boundId = boundDeployment(dir, w.api);
  assert.equal(boundId, 'dpl_New');
  const plan = reconcilePlan({
    journal: readJournal(dir),
    deployments: w.listing(),
    aliases: [],
    boundId,
  });
  assert.deepEqual(
    plan.remove.map((r) => r.id),
    ['dpl_Prod'],
  );
  const removed = [];
  executeReconcile(dir, plan, { api: w.api, remove: (url) => removed.push(url) });
  assert.deepEqual(removed, [w.byId.get('dpl_Prod').url]);
  const run = readJournal(dir).runs.find((r) => r.runId === 'r1');
  assert.equal(run.status, 'bound');
  assert.equal(run.deployments.find((d) => d.id === 'dpl_New').disposition, 'bound');
  assert.equal(readBinding(dir, w.api).deployment.id, 'dpl_New');
  // The executor refuses to remove the bound deployment even if a plan named it.
  assert.throws(
    () =>
      executeReconcile(
        dir,
        { ...plan, remove: [{ id: 'dpl_New', url: 'x' }], settle: [] },
        { api: w.api, remove: () => {} },
      ),
    /bound/,
  );
});

test('a deploy interrupted before binding.json is written removes the new preview and keeps the old binding', () => {
  const dir = operatorDir();
  const w = world(
    preview('dpl_Old', 'old000002', { createdAt: 100 }),
    preview('dpl_New', 'new000002', { createdAt: 600 }),
  );
  bindDeployment(dir, 'dpl_Old', w.api);
  writeJournal(dir, {
    schema: 'axon.private-editor-staging-journal.v1',
    projectId: PINNED.projectId,
    runs: [
      { runId: 'r1', status: 'started', startedAt: 500, before: ['dpl_Old'], deployments: [] },
    ],
  });
  const boundId = boundDeployment(dir, w.api);
  assert.equal(boundId, 'dpl_Old');
  const plan = reconcilePlan({
    journal: readJournal(dir),
    deployments: w.listing(),
    aliases: [],
    boundId,
  });
  assert.deepEqual(
    plan.remove.map((r) => [r.id, r.reason]),
    [['dpl_New', 'interrupted run r1']],
  );
  executeReconcile(dir, plan, { api: w.api, remove: () => {} });
  assert.equal(readJournal(dir).runs[0].status, 'recovered');
  assert.equal(readBinding(dir, w.api).deployment.id, 'dpl_Old');
});

test('teardown lists only recognized credential files and never removes the directory', async () => {
  const dir = operatorDir();
  for (const f of [
    'session.json',
    'deployment-cookies.json',
    'binding.json',
    'journal.json',
    'verification.json',
  ])
    writePrivate(join(dir, f), { f });
  mkdirSync(join(dir, 'evidence'), { mode: 0o700 });
  writeFileSync(join(dir, 'evidence', 'dpl_Old.json'), '{}', { mode: 0o600 });
  writeFileSync(join(dir, 'notes.txt'), 'keep', { mode: 0o600 });
  mkdirSync(join(dir, 'other-tool'), { mode: 0o700 });
  writeFileSync(join(dir, 'other-tool', 'state'), 'keep', { mode: 0o600 });
  const outside = mkdtempSync(join(tmpdir(), 'axon-outside-'));
  writeFileSync(join(outside, 'tools.json'), 'keep');
  symlinkSync(join(outside, 'tools.json'), join(dir, 'tools.json'));
  const plan = operatorDirPlan(dir);
  assert.equal(plan.refusal, undefined);
  assert.deepEqual(plan.remove, [
    'binding.json',
    'deployment-cookies.json',
    'operator.json',
    'session.json',
  ]);
  assert.deepEqual(plan.retained, ['evidence', 'journal.json', 'verification.json']);
  assert.deepEqual(plan.preserved, ['notes.txt', 'other-tool', 'tools.json']);
  const step = {
    kind: 'remove-operator-credentials',
    dir: plan.path,
    files: plan.remove,
    status: 'pending',
  };
  await runTeardown({ identity: {}, steps: [step], refusals: [] }, undefined, {
    save: () => {},
    removeFile: (p) => unlinkSync(p),
    confirm: async (st) => st.files.every((f) => !existsSync(join(st.dir, f))),
  });
  assert.deepEqual(readdirSync(dir).sort(), [
    'evidence',
    'journal.json',
    'notes.txt',
    'other-tool',
    'tools.json',
    'verification.json',
  ]);
  assert(existsSync(join(dir, 'other-tool', 'state')) && existsSync(join(outside, 'tools.json')));
});

test('teardown refuses an operator directory it cannot prove it owns', () => {
  const loose = operatorDir();
  writePrivate(join(loose, 'session.json'), {});
  chmodSync(loose, 0o755);
  assert.match(operatorDirPlan(loose).refusal, /owner-only/);
  const foreign = mkdtempSync(join(tmpdir(), 'axon-operator-test-'));
  writePrivate(join(foreign, 'operator.json'), { schema: 'other', project: 'x/y' });
  assert.match(operatorDirPlan(foreign).refusal, /another tool/);
  const orphan = mkdtempSync(join(tmpdir(), 'axon-operator-test-'));
  writePrivate(join(orphan, 'session.json'), {});
  assert.match(operatorDirPlan(orphan).refusal, /without this tool/);
});

const ownedStack = (over = {}) => ({
  StackName: STACK,
  StackId: 'arn:aws:cloudformation:us-east-2:1:stack/' + STACK + '/one',
  StackStatus: 'UPDATE_COMPLETE',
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
  ...over,
});
const fixtureObjects = () =>
  fixture.objects.map((o) => ({ key: 'orders/' + o.path, sizeBytes: o.sizeBytes, etag: o.etag }));
const bound = preview('dpl_Bound', 'bound0001');
const binding = { deployment: { id: 'dpl_Bound' }, meta: { stack: STACK } };
const observed = (dir, over = {}) => ({
  binding,
  project: { id: PINNED.projectId, accountId: PINNED.teamId, name: PINNED.projectName },
  deployments: [{ id: 'dpl_Bound', meta: bound.meta }],
  aliases: [],
  domains: [{ name: 'axon-private-editor-staging.vercel.app' }],
  stack: ownedStack(),
  template: 'VercelOidcProvider:\n    Type: AWS::IAM::OIDCProvider\n    DeletionPolicy: Retain\n',
  objects: fixtureObjects(),
  pinned: fixture.objects,
  consumers: ['arn:role/broker'],
  operatorDir: operatorDirPlan(dir),
  ...over,
});

test('an interrupted teardown resumes from the journaled identity without repeating steps', async () => {
  const dir = operatorDir();
  writePrivate(join(dir, 'session.json'), {});
  const first = teardownPlan(observed(dir));
  assert.deepEqual(first.refusals, []);
  assert.deepEqual(first.identity, {
    projectId: PINNED.projectId,
    deploymentId: 'dpl_Bound',
    stackName: STACK,
    stackId: ownedStack().StackId,
    bucket: 'bucket-one',
    roleArn: 'arn:role/broker',
    oidcProviderArn: 'arn:oidc',
  });
  assert.deepEqual(
    first.retained.map((r) => r.kind),
    ['oidc-provider', 'operator-directory'],
  );
  let saved;
  const calls = { project: 0, objects: [], stack: 0, files: [] };
  const deps = (failAfter = Infinity) => ({
    save: (s) => (saved = structuredClone(s)),
    removeProject: () => calls.project++,
    deleteObject: (bucket, key) => {
      if (calls.objects.length >= failAfter) throw new Error('interrupted');
      calls.objects.push(key);
    },
    deleteStack: () => calls.stack++,
    removeFile: (p) => {
      calls.files.push(p);
      unlinkSync(p);
    },
    // Effects are confirmed by the synthetic world: every call above takes effect immediately.
    confirm: async (step) =>
      step.kind !== 'remove-operator-credentials' ||
      step.files.every((f) => !existsSync(join(step.dir, f))),
  });
  await assert.rejects(runTeardown(first, undefined, deps(4)), /interrupted/);
  assert.deepEqual(
    saved.steps.map((s) => s.status),
    ['done', 'started', 'pending', 'pending'],
  );
  assert.deepEqual(saved.identity, first.identity, 'identity journaled before destructive steps');
  // Resume: the project is gone, four objects are gone, the stack and the rest remain.
  const left = fixtureObjects().filter((o) => !calls.objects.includes(o.key));
  const resumed = teardownPlan(
    observed(dir, {
      binding: null,
      project: null,
      deployments: [],
      domains: [],
      objects: left,
      operatorDir: operatorDirPlan(dir),
    }),
    saved,
  );
  assert.deepEqual(resumed.refusals, []);
  await runTeardown(resumed, saved, deps());
  assert.equal(calls.project, 1, 'the project was removed once');
  assert.equal(new Set(calls.objects).size, fixture.objects.length);
  assert.equal(calls.objects.length, fixture.objects.length, 'each object deleted once');
  assert.equal(calls.stack, 1);
  assert.deepEqual(
    saved.steps.map((s) => s.status),
    ['done', 'done', 'done', 'done'],
  );
  assert.deepEqual(readdirSync(dir), [], 'only recognized files were removed');
  assert(existsSync(dir), 'the directory itself is kept');
});

test('teardown fails closed on any identity mismatch, before or after interruption', () => {
  const dir = operatorDir();
  const record = {
    identity: teardownPlan(observed(dir)).identity,
    steps: [
      { kind: 'remove-vercel-project', status: 'done' },
      { kind: 'delete-fixture-objects', status: 'started' },
    ],
  };
  const refused = (over, rec = record) => teardownPlan(observed(dir, over), rec).refusals;
  // After interruption.
  assert.match(
    refused({
      project: null,
      stack: ownedStack({ StackId: 'arn:aws:cloudformation:us-east-2:1:stack/' + STACK + '/two' }),
    }).join(),
    /stack identity changed/,
  );
  assert.match(
    refused({
      project: null,
      stack: ownedStack({
        Outputs: [
          ...ownedStack().Outputs.slice(1),
          { OutputKey: 'Bucket', OutputValue: 'bucket-two' },
        ],
      }),
    }).join(),
    /bucket changed/,
  );
  assert.match(
    refused({
      project: null,
      objects: [...fixtureObjects().slice(3), { key: 'orders/extra', sizeBytes: 1, etag: '"e"' }],
    }).join(),
    /other than the pinned/,
  );
  assert.match(
    refused({ binding: { deployment: { id: 'dpl_Other' }, meta: { stack: STACK } } }).join(),
    /another deployment/,
  );
  // Before starting.
  assert.match(
    refused(
      { binding: { ...binding, meta: { stack: 'axon-private-editor-stg-20990101t0000z' } } },
      null,
    ).join(),
    /another stack/,
  );
  assert.match(refused({ deployments: [] }, null).join(), /bound deployment/);
  assert.match(
    refused({ deployments: [...observed(dir).deployments, { id: 'x', meta: {} }] }, null).join(),
    /not created by this tool/,
  );
  assert.match(refused({ domains: [{ name: 'staging.example' }] }, null).join(), /custom domains/);
  assert.match(refused({ objects: fixtureObjects().slice(1) }, null).join(), /full pinned fixture/);
  assert.match(
    refused({ template: 'VercelOidcProvider:\n    Type: AWS::IAM::OIDCProvider\n' }, null).join(),
    /retain/,
  );
  assert.match(
    refused(
      { deleteOidcProvider: true, consumers: ['arn:role/broker', 'arn:role/other'] },
      null,
    ).join(),
    /other roles/,
  );
  assert.deepEqual(refused({ binding: null }, null), ['identity: no verified binding']);
});
