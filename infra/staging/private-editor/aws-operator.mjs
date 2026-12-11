// Operator-side AWS reads (the operator's own CLI identity, read-only). Shared by deploy, verify and
// teardown so all three judge the same stack, bucket and inventory.
import { execFileSync } from 'node:child_process';
import { classifyAwsFailure, parseOutput } from './lookup.mjs';

export const REGION = 'us-east-2';
export const STACK_NAME = /^axon-private-editor-stg-\d{8}t\d{4}z$/;
export const STACK_TAGS = Object.freeze({
  Project: 'Axon',
  Environment: 'staging',
  Purpose: 'private-editor-qualification',
  PullRequest: 'daxis-io/axon/pull/175',
});

// Read-only by default; failures are classified (confirmed absence versus inconclusive) and the
// CLI's stderr is never printed.
export function aws(...args) {
  let out;
  try {
    out = execFileSync('aws', ['--region', REGION, '--output', 'json', ...args], {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      timeout: 120_000,
      maxBuffer: 32 * 1024 * 1024,
    });
  } catch (error) {
    throw classifyAwsFailure(error.stderr);
  }
  return out.trim() ? parseOutput(out, 'aws') : null;
}

// Pure ownership check of a described stack. Returns its identity or throws.
export function checkStack(stack, name) {
  const problems = [];
  if (!STACK_NAME.test(name) || stack?.StackName !== name) problems.push('name');
  if (!['CREATE_COMPLETE', 'UPDATE_COMPLETE'].includes(stack?.StackStatus)) problems.push('status');
  const tags = Object.fromEntries((stack?.Tags ?? []).map((t) => [t.Key, t.Value]));
  for (const [k, v] of Object.entries(STACK_TAGS)) if (tags[k] !== v) problems.push('tag ' + k);
  const outputs = Object.fromEntries(
    (stack?.Outputs ?? []).map((o) => [o.OutputKey, o.OutputValue]),
  );
  for (const k of ['Bucket', 'Table', 'RoleArn', 'OidcProviderArn'])
    if (!outputs[k]) problems.push('output ' + k);
  if (problems.length) throw new Error('stack ownership rejected: ' + problems.join(', '));
  return { name, id: stack.StackId, status: stack.StackStatus, ...outputs };
}

export function describeOwnedStack(name) {
  return checkStack(aws('cloudformation', 'describe-stacks', '--stack-name', name).Stacks[0], name);
}

export function bucketObjects(bucket) {
  const objects = [];
  let token;
  do {
    const page = aws(
      's3api',
      'list-objects-v2',
      '--bucket',
      bucket,
      ...(token ? ['--continuation-token', token] : []),
    );
    objects.push(
      ...(page?.Contents ?? []).map((o) => ({ key: o.Key, sizeBytes: o.Size, etag: o.ETag })),
    );
    token = page?.NextContinuationToken;
  } while (token);
  return objects;
}

export function bucketPrivacy(bucket) {
  const block = aws(
    's3api',
    'get-public-access-block',
    '--bucket',
    bucket,
  ).PublicAccessBlockConfiguration;
  let policyIsPublic = null;
  try {
    policyIsPublic = aws('s3api', 'get-bucket-policy-status', '--bucket', bucket).PolicyStatus
      .IsPublic;
  } catch {
    policyIsPublic = null; // unknown, never assumed private
  }
  const ownership = aws('s3api', 'get-bucket-ownership-controls', '--bucket', bucket)
    .OwnershipControls.Rules[0].ObjectOwnership;
  return {
    blockPublicAcls: block.BlockPublicAcls,
    ignorePublicAcls: block.IgnorePublicAcls,
    blockPublicPolicy: block.BlockPublicPolicy,
    restrictPublicBuckets: block.RestrictPublicBuckets,
    policyIsPublic,
    objectOwnership: ownership,
  };
}

// Every IAM role whose trust policy names this OIDC provider (consumer check for teardown).
export function rolesTrusting(providerArn) {
  const roles = [];
  let marker;
  do {
    const page = aws(
      'iam',
      'list-roles',
      ...(marker ? ['--starting-token', marker] : []),
      '--max-items',
      '1000',
    );
    for (const r of page.Roles ?? []) {
      const doc =
        typeof r.AssumeRolePolicyDocument === 'string'
          ? decodeURIComponent(r.AssumeRolePolicyDocument)
          : JSON.stringify(r.AssumeRolePolicyDocument);
      if (doc.includes(providerArn)) roles.push(r.Arn);
    }
    marker = page.NextToken;
  } while (marker);
  return roles;
}
