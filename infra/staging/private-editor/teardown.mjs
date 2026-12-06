#!/usr/bin/env node
// Ownership-verified teardown. Dry run by default; --execute performs the printed plan.
//
// Only what this tool provably created is removed: the pinned Vercel project (every deployment
// must carry this tool's purpose, with no aliases or domains), the fixture objects (the bucket must
// hold exactly the pinned fixture inventory), and the tagged stack. The team-scoped Vercel OIDC
// provider is retained by default (the stack marks it DeletionPolicy: Retain). It is deleted only
// with --delete-oidc-provider and only when no other IAM role trusts it.
//
//   node infra/staging/private-editor/teardown.mjs --stack <name> [--execute] [--delete-oidc-provider]
import { execFileSync } from 'node:child_process';
import { rmSync } from 'node:fs';
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { PINNED, checkProject, providerState, vercelApi } from './binding.mjs';
import { DEFAULT_OPERATOR_DIR } from './operator-files.mjs';
import { aws, bucketObjects, checkStack, rolesTrusting } from './aws-operator.mjs';
import { loadFixture } from './fixture.mjs';
import { inventorySha256 } from './broker/lib/inventory.mjs';

// Pure planner over observed state. Refusals block execution entirely.
export function teardownPlan({
  project,
  deployments,
  aliases,
  domains,
  stack,
  template,
  objects,
  pinned,
  consumers,
  deleteOidcProvider = false,
}) {
  const actions = [];
  const refusals = [];
  const retained = [];
  try {
    checkProject(project);
    const foreign = deployments.filter((d) => d.meta?.purpose !== PINNED.purpose);
    // The project's own default vercel.app domains go with the project; anything else is foreign.
    const own = new Set([
      `${PINNED.projectName}.vercel.app`,
      `${PINNED.projectName}-${PINNED.teamSlug}.vercel.app`,
    ]);
    if (foreign.length) refusals.push('project has deployments not created by this tool');
    else if (aliases.length || domains.some((d) => !own.has(d.name)))
      refusals.push('project has aliases or custom domains');
    else
      actions.push({
        kind: 'remove-vercel-project',
        id: PINNED.projectId,
        deployments: deployments.length,
      });
  } catch (e) {
    refusals.push(e.message);
  }
  let owned;
  try {
    owned = checkStack(stack, stack?.StackName);
  } catch (e) {
    refusals.push(e.message);
  }
  if (owned) {
    const prefix = 'orders/';
    const rows = objects.map((o) => ({
      path: o.key.slice(prefix.length),
      sizeBytes: o.sizeBytes,
      etag: o.etag,
    }));
    if (
      !objects.every((o) => o.key.startsWith(prefix)) ||
      inventorySha256(rows) !== inventorySha256(pinned)
    )
      refusals.push('bucket holds objects other than the pinned fixture');
    else
      actions.push({
        kind: 'delete-fixture-objects',
        bucket: owned.Bucket,
        keys: objects.map((o) => o.key),
      });
    const retainsProvider =
      /VercelOidcProvider:\s*\n\s*Type: AWS::IAM::OIDCProvider\s*\n\s*DeletionPolicy: Retain/.test(
        template,
      );
    if (!retainsProvider)
      refusals.push('stack would delete the OIDC provider; update the stack to retain it first');
    actions.push({ kind: 'delete-stack', name: owned.name, id: owned.id });
    const others = consumers.filter((arn) => arn !== owned.RoleArn);
    if (!deleteOidcProvider)
      retained.push({
        kind: 'oidc-provider',
        arn: owned.OidcProviderArn,
        reason: 'shared team issuer; retained by default',
      });
    else if (others.length)
      refusals.push('OIDC provider is trusted by other roles: ' + others.length);
    else actions.push({ kind: 'delete-oidc-provider', arn: owned.OidcProviderArn });
  }
  return { actions, retained, refusals };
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
  const project = vercelApi('/v9/projects/' + PINNED.projectId);
  const { deployments, aliases } = providerState();
  const domains = vercelApi(`/v9/projects/${PINNED.projectId}/domains`).domains ?? [];
  const stack = aws('cloudformation', 'describe-stacks', '--stack-name', values.stack).Stacks[0];
  const template = aws('cloudformation', 'get-template', '--stack-name', values.stack).TemplateBody;
  const outputs = Object.fromEntries(
    (stack.Outputs ?? []).map((o) => [o.OutputKey, o.OutputValue]),
  );
  const plan = teardownPlan({
    project,
    deployments,
    aliases,
    domains,
    stack,
    template: typeof template === 'string' ? template : JSON.stringify(template),
    objects: outputs.Bucket ? bucketObjects(outputs.Bucket) : [],
    pinned: loadFixture().objects,
    consumers: outputs.OidcProviderArn ? rolesTrusting(outputs.OidcProviderArn) : [],
    deleteOidcProvider: values['delete-oidc-provider'],
  });
  console.log(JSON.stringify({ execute: values.execute, ...plan }, null, 2));
  if (values.execute) {
    if (plan.refusals.length) throw new Error('teardown refused');
    for (const a of plan.actions) {
      if (a.kind === 'remove-vercel-project')
        vercelApi('/v9/projects/' + a.id, { method: 'DELETE', confirm: true });
      if (a.kind === 'delete-fixture-objects')
        for (const key of a.keys) aws('s3api', 'delete-object', '--bucket', a.bucket, '--key', key);
      if (a.kind === 'delete-stack') {
        aws('cloudformation', 'delete-stack', '--stack-name', a.name);
        execFileSync('aws', [
          '--region',
          'us-east-2',
          'cloudformation',
          'wait',
          'stack-delete-complete',
          '--stack-name',
          a.name,
        ]);
      }
      if (a.kind === 'delete-oidc-provider')
        aws('iam', 'delete-open-id-connect-provider', '--open-id-connect-provider-arn', a.arn);
    }
    rmSync(resolve(values['operator-dir']), { recursive: true, force: true });
  }
}
