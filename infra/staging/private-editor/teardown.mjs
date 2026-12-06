#!/usr/bin/env node
// Ownership-verified, resumable teardown. Dry run by default; --execute performs the plan.
//
// Identity: the plan is tied to the pinned project, the exact bound deployment (provider-verified
// binding), the stack's immutable ID and its bucket. Before anything destructive, that identity and
// the step list are saved in the retained journal (journal.json). Each step is marked started and
// done, so an interrupted teardown resumes from the journal. On resume, everything still present
// must match the recorded identity, or the plan refuses.
//
// Scope: the Vercel project (only this tool's deployments, no aliases or custom domains), the
// fixture objects (only pinned fixture keys), the stack (by ID; it retains the team OIDC provider),
// optionally the provider (--delete-oidc-provider, only with no other consumer), and finally the
// recognized credential files in the operator directory. The directory is never removed
// recursively: evidence, the journal and unknown entries are kept.
//
//   node infra/staging/private-editor/teardown.mjs --stack <name> [--execute] [--delete-oidc-provider]
import { execFileSync } from 'node:child_process';
import { existsSync, lstatSync, readdirSync, unlinkSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import {
  PINNED,
  checkProject,
  providerApi,
  providerState,
  readJournal,
  updateJournal,
  verifyBindingRecord,
} from './binding.mjs';
import { DEFAULT_OPERATOR_DIR, readPrivate } from './operator-files.mjs';
import { aws, bucketObjects, checkStack, rolesTrusting } from './aws-operator.mjs';
import { loadFixture } from './fixture.mjs';
import { isAbsent } from './lookup.mjs';

export const CREDENTIAL_FILES = Object.freeze([
  'operator.json',
  'session.json',
  'deployment-cookies.json',
  'binding.json',
  'tools.json',
]);
const RETAINED = new Set(['journal.json', 'verification.json', 'evidence']);
const PREFIX = 'orders/';
const OWN_DOMAINS = new Set([
  `${PINNED.projectName}.vercel.app`,
  `${PINNED.projectName}-${PINNED.teamSlug}.vercel.app`,
]);

// Which entries of the operator directory teardown may remove. Only an owner-only real directory
// holding this tool's operator.json qualifies; only recognized regular files are listed.
export function operatorDirPlan(dir, uid = process.getuid()) {
  const path = resolve(dir);
  const empty = { path, remove: [], retained: [], preserved: [] };
  let stat;
  try {
    stat = lstatSync(path);
  } catch {
    return { ...empty, refusal: 'operator directory is missing' };
  }
  if (!stat.isDirectory() || stat.uid !== uid || (stat.mode & 0o077) !== 0)
    return { ...empty, refusal: 'operator directory is not an owner-only directory' };
  const remove = [];
  const retained = [];
  const preserved = [];
  for (const entry of readdirSync(path).sort()) {
    const s = lstatSync(join(path, entry));
    if (CREDENTIAL_FILES.includes(entry) && s.isFile() && s.uid === uid) remove.push(entry);
    else if (RETAINED.has(entry)) retained.push(entry);
    else preserved.push(entry);
  }
  let refusal;
  if (remove.includes('operator.json')) {
    try {
      const op = readPrivate(join(path, 'operator.json'));
      if (
        op.schema !== 'axon.private-editor-staging-operator.v1' ||
        op.project !== PINNED.teamSlug + '/' + PINNED.projectName
      )
        refusal = 'operator.json belongs to another tool or project';
    } catch {
      refusal = 'operator.json is unreadable';
    }
  } else if (remove.length) refusal = "credential files without this tool's operator.json";
  return { path, refusal, remove, retained, preserved };
}

// Pure plan. `record` is the saved teardown identity and step state from a previous run, if any.
export function teardownPlan(observed, record) {
  const refusals = [];
  const retained = [];
  const { binding, project, deployments, aliases, domains, stack, template, objects } = observed;
  const { pinned, consumers, operatorDir } = observed;
  const pinnedKeys = new Map(pinned.map((o) => [PREFIX + o.path, o]));
  let identity = record?.identity;
  if (!identity) {
    try {
      if (!binding) throw new Error('no verified binding');
      const owned = checkStack(stack, stack?.StackName);
      if (binding.meta.stack !== owned.name) throw new Error('binding names another stack');
      identity = {
        projectId: PINNED.projectId,
        deploymentId: binding.deployment.id,
        stackName: owned.name,
        stackId: owned.id,
        bucket: owned.Bucket,
        roleArn: owned.RoleArn,
        oidcProviderArn: owned.OidcProviderArn,
      };
    } catch (e) {
      return { identity: null, steps: [], retained, refusals: ['identity: ' + e.message] };
    }
  }
  const done = (kind) => record?.steps?.find((s) => s.kind === kind)?.status === 'done';

  // Project and the exact bound deployment, while the project still exists.
  if (project) {
    try {
      checkProject(project);
      if (project.id !== identity.projectId) throw new Error('project changed');
      if (!deployments.some((d) => d.id === identity.deploymentId))
        throw new Error('bound deployment is not in the project');
      if (binding && binding.deployment.id !== identity.deploymentId)
        throw new Error('binding names another deployment');
      if (deployments.some((d) => d.meta?.purpose !== PINNED.purpose))
        throw new Error('project has deployments not created by this tool');
      if (aliases.length || domains.some((d) => !OWN_DOMAINS.has(d.name)))
        throw new Error('project has aliases or custom domains');
    } catch (e) {
      refusals.push('project: ' + e.message);
    }
  } else if (!record) refusals.push('project: not found');

  // Stack by immutable ID, and its bucket.
  const stackGone = !stack || stack.StackStatus === 'DELETE_COMPLETE';
  if (!stackGone) {
    try {
      const owned = checkStack(stack, stack.StackName);
      if (owned.id !== identity.stackId || owned.name !== identity.stackName)
        throw new Error('stack identity changed');
      if (owned.Bucket !== identity.bucket) throw new Error('stack bucket changed');
      if (
        !/VercelOidcProvider:\s*\n\s*Type: AWS::IAM::OIDCProvider\s*\n\s*DeletionPolicy: Retain/.test(
          template,
        )
      )
        throw new Error('stack would delete the OIDC provider; update it to retain the provider');
    } catch (e) {
      refusals.push('stack: ' + e.message);
    }
  } else if (!record) refusals.push('stack: not found');
  const remaining = objects ?? [];
  if (objects?.length && stackGone) refusals.push('bucket: objects remain after its stack is gone');
  if (
    remaining.some((o) => {
      const p = pinnedKeys.get(o.key);
      return !p || p.sizeBytes !== o.sizeBytes || p.etag !== o.etag;
    })
  )
    refusals.push('bucket: holds objects other than the pinned fixture');
  if (!record && remaining.length !== pinned.length)
    refusals.push('bucket: does not hold the full pinned fixture');

  const others = consumers.filter((arn) => arn !== identity.roleArn);
  if (observed.deleteOidcProvider && others.length)
    refusals.push('oidc provider: trusted by other roles: ' + others.length);
  if (!observed.deleteOidcProvider)
    retained.push({
      kind: 'oidc-provider',
      arn: identity.oidcProviderArn,
      reason: 'shared team issuer',
    });
  if (operatorDir.refusal) refusals.push('operator directory: ' + operatorDir.refusal);

  const steps = [
    {
      kind: 'remove-vercel-project',
      id: identity.projectId,
      deploymentId: identity.deploymentId,
      present: Boolean(project),
    },
    { kind: 'delete-fixture-objects', bucket: identity.bucket, keys: remaining.map((o) => o.key) },
    { kind: 'delete-stack', id: identity.stackId, name: identity.stackName, present: !stackGone },
    ...(observed.deleteOidcProvider
      ? [{ kind: 'delete-oidc-provider', arn: identity.oidcProviderArn }]
      : []),
    {
      kind: 'remove-operator-credentials',
      dir: operatorDir.path,
      files: operatorDir.remove,
      retained: operatorDir.retained,
      preserved: operatorDir.preserved,
    },
  ].map((step) => ({ ...step, status: done(step.kind) ? 'done' : 'pending' }));
  retained.push({
    kind: 'operator-directory',
    path: operatorDir.path,
    entries: [...operatorDir.retained, ...operatorDir.preserved],
  });
  return { identity, steps, retained, refusals };
}

// Executes pending steps in order, journaling identity first and each step's progress. A step is
// marked done only after `deps.confirm` positively observes its effect in this same operation
// (absence confirmed by the service, not inferred from a failed lookup). An inconclusive
// confirmation throws and leaves the step started. Credentials are removed only after every
// earlier step is confirmed done.
export async function runTeardown(plan, record, deps) {
  if (plan.refusals.length) throw new Error('teardown refused: ' + plan.refusals.join('; '));
  const state = record ?? {
    schema: 'axon.private-editor-staging-teardown.v1',
    identity: plan.identity,
    startedAt: new Date().toISOString(),
    steps: [],
  };
  for (const { kind } of plan.steps)
    if (!state.steps.some((s) => s.kind === kind)) state.steps.push({ kind, status: 'pending' });
  deps.save(state);
  for (const step of plan.steps) {
    const entry = state.steps.find((s) => s.kind === step.kind);
    if (entry.status === 'done') continue;
    if (step.kind === 'remove-operator-credentials') {
      const unconfirmed = state.steps.filter((s) => s !== entry && s.status !== 'done');
      if (unconfirmed.length)
        throw new Error('credentials kept: earlier steps are not confirmed done');
    }
    entry.status = 'started';
    deps.save(state);
    if (step.kind === 'remove-vercel-project' && step.present) await deps.removeProject(step.id);
    if (step.kind === 'delete-fixture-objects')
      for (const key of step.keys) await deps.deleteObject(step.bucket, key);
    if (step.kind === 'delete-stack' && step.present) await deps.deleteStack(step.id);
    if (step.kind === 'delete-oidc-provider') await deps.deleteOidcProvider(step.arn);
    if (step.kind === 'remove-operator-credentials')
      for (const f of step.files) await deps.removeFile(join(step.dir, f));
    if ((await deps.confirm(step)) !== true) throw new Error(step.kind + ': effect not confirmed');
    entry.status = 'done';
    deps.save(state);
  }
  return state;
}

// Confirmations of each step's effect, built on classified observations.
export function confirmations(o) {
  const gone = async (read) => {
    try {
      await read();
      return false;
    } catch (error) {
      if (isAbsent(error)) return true;
      throw error;
    }
  };
  return async (step) => {
    switch (step.kind) {
      case 'remove-vercel-project':
        return gone(() => o.getProject());
      case 'delete-fixture-objects': {
        const left = await o.listBucket(step.bucket);
        return left === null || !left.some((x) => step.keys.includes(x.key));
      }
      case 'delete-stack': {
        let stack;
        try {
          stack = await o.describeStack(step.id);
        } catch (error) {
          if (isAbsent(error)) return true;
          throw error;
        }
        return stack.StackStatus === 'DELETE_COMPLETE';
      }
      case 'delete-oidc-provider':
        return gone(() => o.getOidcProvider(step.arn));
      case 'remove-operator-credentials':
        return step.files.every((f) => o.fileAbsent(join(step.dir, f)));
      default:
        return false;
    }
  };
}

// Observes current state through classified reads: confirmed absence becomes null; anything
// inconclusive throws, so no plan (and no step) is built on unknown state.
export function observeWith({ stackName, record, deleteOidcProvider }, o) {
  const absentAsNull = (read) => {
    try {
      return read();
    } catch (error) {
      if (isAbsent(error)) return null;
      throw error;
    }
  };
  const project = absentAsNull(() => o.getProject());
  const { deployments, aliases } = project ? o.projectState() : { deployments: [], aliases: [] };
  const domains = project ? o.getDomains() : [];
  const binding = o.hasBinding() ? absentAsNull(() => o.verifyBinding()) : null;
  const stack = absentAsNull(() => o.describeStack(record?.identity?.stackId ?? stackName));
  const live = stack && stack.StackStatus !== 'DELETE_COMPLETE';
  const template = live ? o.getTemplate(stack.StackId) : '';
  const output = (k) => (stack?.Outputs ?? []).find((x) => x.OutputKey === k)?.OutputValue;
  const bucket = record?.identity?.bucket ?? output('Bucket');
  const objects = bucket ? o.listBucket(bucket) : null;
  const arn = record?.identity?.oidcProviderArn ?? output('OidcProviderArn');
  return {
    binding,
    project,
    deployments,
    aliases,
    domains,
    stack,
    template: typeof template === 'string' ? template : JSON.stringify(template),
    objects,
    pinned: o.pinned(),
    consumers: arn ? o.rolesTrusting(arn) : [],
    operatorDir: o.operatorDir(),
    deleteOidcProvider,
  };
}

// Live observations: provider and AWS reads with classified failures. A missing bucket is the
// only lookup that returns null; every other confirmed absence is a LookupError('absent').
export function liveObservations(dir) {
  const api = providerApi(dir);
  return {
    getProject: () => api('/v9/projects/' + PINNED.projectId),
    projectState: () => providerState(api),
    getDomains: () => api(`/v9/projects/${PINNED.projectId}/domains`).domains ?? [],
    hasBinding: () => existsSync(join(dir, 'binding.json')),
    verifyBinding: () => verifyBindingRecord(dir, api),
    describeStack: (id) => aws('cloudformation', 'describe-stacks', '--stack-name', id).Stacks[0],
    getTemplate: (id) => aws('cloudformation', 'get-template', '--stack-name', id).TemplateBody,
    listBucket: (bucket) => {
      try {
        return bucketObjects(bucket);
      } catch (error) {
        if (isAbsent(error)) return null;
        throw error;
      }
    },
    getOidcProvider: (arn) =>
      aws('iam', 'get-open-id-connect-provider', '--open-id-connect-provider-arn', arn),
    rolesTrusting,
    pinned: () => loadFixture().objects,
    operatorDir: () => operatorDirPlan(dir),
    fileAbsent: (path) => {
      try {
        lstatSync(path);
        return false;
      } catch (error) {
        if (error.code === 'ENOENT') return true;
        throw error;
      }
    },
  };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { values } = parseArgs({
    options: {
      stack: { type: 'string' },
      execute: { type: 'boolean', default: false },
      'delete-oidc-provider': { type: 'boolean', default: false },
      'operator-dir': { type: 'string', default: DEFAULT_OPERATOR_DIR },
    },
  });
  const dir = resolve(values['operator-dir']);
  const record = readJournal(dir).teardown;
  if (record && record.identity.stackName !== values.stack)
    throw new Error('a teardown of another stack is in progress');
  const o = liveObservations(dir);
  const plan = teardownPlan(
    observeWith(
      { stackName: values.stack, record, deleteOidcProvider: values['delete-oidc-provider'] },
      o,
    ),
    record,
  );
  console.log(
    JSON.stringify({ execute: values.execute, resuming: Boolean(record), ...plan }, null, 2),
  );
  if (values.execute) {
    const api = providerApi(dir);
    await runTeardown(plan, record, {
      save: (state) => updateJournal(dir, (j) => (j.teardown = state)),
      removeProject: (id) => api('/v9/projects/' + id, { method: 'DELETE', confirm: true }),
      deleteObject: (bucket, key) =>
        aws('s3api', 'delete-object', '--bucket', bucket, '--key', key),
      deleteStack: (id) => {
        aws('cloudformation', 'delete-stack', '--stack-name', id);
        execFileSync('aws', [
          '--region',
          'us-east-2',
          'cloudformation',
          'wait',
          'stack-delete-complete',
          '--stack-name',
          id,
        ]);
      },
      deleteOidcProvider: (arn) =>
        aws('iam', 'delete-open-id-connect-provider', '--open-id-connect-provider-arn', arn),
      removeFile: (path) => unlinkSync(path),
      confirm: confirmations(o),
    });
  }
}
