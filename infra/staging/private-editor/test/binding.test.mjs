// Binding, recovery and teardown decisions on synthetic provider state. No network.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  PINNED,
  bindDeployment,
  checkDeployment,
  readBinding,
  reconcilePlan,
  writeJournal,
} from '../binding.mjs';
import { writePrivate } from '../operator-files.mjs';
import { teardownPlan } from '../teardown.mjs';
import { fixture } from './harness.mjs';

const COMMIT = 'a'.repeat(40);
const deployment = (over = {}) => ({
  id: 'dpl_Good1',
  url: 'axon-private-editor-staging-abc123-daxis-tech.vercel.app',
  name: PINNED.projectName,
  projectId: PINNED.projectId,
  ownerId: PINNED.teamId,
  team: { id: PINNED.teamId, slug: PINNED.teamSlug, name: 'daxis-tech' },
  target: null,
  readyState: 'READY',
  deletedAt: null,
  public: false,
  alias: [],
  automaticAliases: [],
  createdAt: 1000,
  meta: {
    purpose: PINNED.purpose,
    stagingCommit: COMMIT,
    stack: 'axon-private-editor-stg-20261206t2024z',
    buildSource: 'b',
    fixture: 'f',
  },
  oidcTokenClaims: {
    sub: PINNED.oidcSubject,
    environment: 'preview',
    project_id: PINNED.projectId,
    owner_id: PINNED.teamId,
  },
  ...over,
});
const tempDir = () => mkdtempSync(join(tmpdir(), 'axon-binding-test-'));

test('only a ready, private, alias-free preview of the pinned project and team binds', () => {
  assert.doesNotThrow(() => checkDeployment(deployment()));
  const bad = {
    'other team': { ownerId: 'team_other' },
    'other project': { projectId: 'prj_other' },
    production: { target: 'production' },
    building: { readyState: 'BUILDING' },
    deleted: { deletedAt: 5 },
    public: { public: true },
    'foreign host': { url: 'axon-private-editor-staging-abc123-evil.vercel.app' },
    'other purpose': { meta: { ...deployment().meta, purpose: 'x' } },
    'production oidc': {
      oidcTokenClaims: { ...deployment().oidcTokenClaims, environment: 'production' },
    },
    alias: { alias: ['axon-private-editor-staging.vercel.app'] },
  };
  for (const [name, over] of Object.entries(bad))
    assert.throws(() => checkDeployment(deployment(over)), /binding rejected/, name);
  assert.throws(
    () => checkDeployment(deployment(), { stagingCommit: 'b'.repeat(40) }),
    /broker commit changed/,
  );
});

test('credential-bearing reads of the binding fail closed before anything is sent', () => {
  const dir = tempDir();
  const sent = [];
  const api = (path) => {
    sent.push(path);
    return deployment();
  };
  const record = bindDeployment(dir, 'dpl_Good1', api);
  assert.equal(record.origin, 'https://' + deployment().url);
  assert.equal(readBinding(dir, api).deployment.id, 'dpl_Good1');
  // The provider now reports a different commit, a production target, or an outage.
  for (const provider of [
    () => deployment({ meta: { ...deployment().meta, stagingCommit: 'c'.repeat(40) } }),
    () => deployment({ target: 'production' }),
    () => {
      throw new Error('provider unavailable');
    },
  ])
    assert.throws(() => readBinding(dir, provider));
  // A tampered record is rejected before the provider is even asked.
  writePrivate(join(dir, 'binding.json'), { ...record, origin: 'https://attacker.example' });
  const before = sent.length;
  assert.throws(() => readBinding(dir, api), /origin/);
  assert.equal(sent.length, before);
  // An unreconciled interrupted run blocks every credential-bearing command.
  writePrivate(join(dir, 'binding.json'), record);
  writeJournal(dir, {
    schema: 'axon.private-editor-staging-journal.v1',
    projectId: PINNED.projectId,
    runs: [{ runId: 'r1', status: 'started', startedAt: 0, before: [], deployments: [] }],
  });
  assert.throws(() => readBinding(dir, api), /interrupted/);
});

test('an interrupted run is recovered from journaled and provider-observed deployments', () => {
  const journal = {
    runs: [
      {
        runId: 'done',
        status: 'bound',
        startedAt: 100,
        before: [],
        deployments: [{ id: 'dpl_bound' }],
      },
      {
        runId: 'cut',
        status: 'started',
        startedAt: 500,
        before: ['dpl_bound', 'dpl_old'],
        deployments: [],
      },
    ],
  };
  const owned = { purpose: PINNED.purpose };
  const deployments = [
    { id: 'dpl_bound', target: null, meta: owned, createdAt: 200 },
    { id: 'dpl_old', target: null, meta: owned, createdAt: 50 },
    { id: 'dpl_prod', target: 'production', meta: owned, createdAt: 600, url: 'p' },
    { id: 'dpl_new', target: null, meta: owned, createdAt: 700, url: 'n' },
  ];
  const aliases = [{ alias: 'axon-private-editor-staging.vercel.app', deploymentId: 'dpl_prod' }];
  const plan = reconcilePlan({ journal, deployments, aliases, boundId: 'dpl_bound' });
  assert.deepEqual(
    plan.remove.map((r) => [r.id, r.reason]),
    [
      ['dpl_prod', 'production promotion'],
      ['dpl_new', 'interrupted run cut'],
    ],
  );
  assert.deepEqual(
    plan.unbound.map((u) => u.id),
    ['dpl_old'],
  );
  assert.deepEqual(plan.settle, ['cut']);
  assert.deepEqual(plan.refusals, []);
  // Retiring removes superseded previews but never the bound one.
  const retire = reconcilePlan({
    journal: { runs: [] },
    deployments,
    aliases: [],
    boundId: 'dpl_bound',
    retire: true,
  });
  assert(!retire.remove.some((r) => r.id === 'dpl_bound'));
  assert(retire.remove.some((r) => r.id === 'dpl_old'));
  // Deployments this tool did not create, or aliases that would survive, block the plan.
  const foreign = reconcilePlan({
    journal,
    deployments: [...deployments, { id: 'dpl_x', meta: {} }],
    aliases,
    boundId: 'dpl_bound',
  });
  assert.deepEqual(foreign.refusals, [{ id: 'dpl_x', reason: 'not created by this tool' }]);
  const kept = reconcilePlan({
    journal: { runs: [] },
    deployments,
    aliases: [{ alias: 'a', deploymentId: 'dpl_bound' }],
    boundId: 'dpl_bound',
  });
  assert.equal(kept.refusals.length, 1);
});

const STACK = 'axon-private-editor-stg-20261206t2024z';
const ownedStack = (over = {}) => ({
  StackName: STACK,
  StackId: 'arn:stack',
  StackStatus: 'UPDATE_COMPLETE',
  Tags: [
    { Key: 'Project', Value: 'Axon' },
    { Key: 'Environment', Value: 'staging' },
    { Key: 'Purpose', Value: 'private-editor-qualification' },
    { Key: 'PullRequest', Value: 'daxis-io/axon/pull/175' },
  ],
  Outputs: [
    { OutputKey: 'Bucket', OutputValue: 'bucket' },
    { OutputKey: 'Table', OutputValue: 'table' },
    { OutputKey: 'RoleArn', OutputValue: 'arn:role/broker' },
    { OutputKey: 'OidcProviderArn', OutputValue: 'arn:oidc' },
  ],
  ...over,
});
const retaining =
  'VercelOidcProvider:\n    Type: AWS::IAM::OIDCProvider\n    DeletionPolicy: Retain\n';
const objects = fixture.objects.map((o) => ({
  key: 'orders/' + o.path,
  sizeBytes: o.sizeBytes,
  etag: o.etag,
}));
const base = {
  project: { id: PINNED.projectId, accountId: PINNED.teamId, name: PINNED.projectName },
  deployments: [{ id: 'dpl_a', meta: { purpose: PINNED.purpose } }],
  aliases: [],
  domains: [],
  stack: ownedStack(),
  template: retaining,
  objects,
  pinned: fixture.objects,
  consumers: ['arn:role/broker'],
};

test('teardown removes only proven-owned resources and retains the OIDC provider by default', () => {
  const plan = teardownPlan(base);
  assert.deepEqual(plan.refusals, []);
  assert.deepEqual(
    plan.actions.map((a) => a.kind),
    ['remove-vercel-project', 'delete-fixture-objects', 'delete-stack'],
  );
  assert.deepEqual(
    plan.retained.map((r) => r.kind),
    ['oidc-provider'],
  );
  const refusal = (over) => teardownPlan({ ...base, ...over }).refusals;
  assert.notDeepEqual(refusal({ deployments: [{ id: 'x', meta: {} }] }), []);
  assert.notDeepEqual(refusal({ domains: [{ name: 'staging.example' }] }), []);
  assert.deepEqual(refusal({ domains: [{ name: 'axon-private-editor-staging.vercel.app' }] }), []);
  assert.notDeepEqual(
    refusal({ objects: [...objects, { key: 'orders/extra', sizeBytes: 1, etag: '"e"' }] }),
    [],
  );
  assert.notDeepEqual(refusal({ stack: ownedStack({ Tags: [] }) }), []);
  assert.notDeepEqual(
    refusal({ template: 'VercelOidcProvider:\n    Type: AWS::IAM::OIDCProvider\n' }),
    [],
  );
  assert.notDeepEqual(refusal({ project: { ...base.project, id: 'prj_other' } }), []);
  // Deleting the shared provider needs an explicit request and no other consumer.
  assert.deepEqual(refusal({ deleteOidcProvider: true }), []);
  assert(
    teardownPlan({ ...base, deleteOidcProvider: true }).actions.some(
      (a) => a.kind === 'delete-oidc-provider',
    ),
  );
  assert.notDeepEqual(
    refusal({ deleteOidcProvider: true, consumers: ['arn:role/broker', 'arn:role/other'] }),
    [],
  );
});
