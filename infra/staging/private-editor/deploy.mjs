#!/usr/bin/env node
// Assembles and deploys the protected staging preview: the verified #175 enabled dist, unchanged,
// plus the same-origin staging broker. It never deploys to production and never assigns a domain.
//
// Recovery: an interrupted earlier run is reconciled first. Each run is journaled before Vercel is
// called, every deployment ID is journaled as soon as it is known, and the new preview is bound
// through the provider (binding.mjs) at the end. Superseded previews are retired separately, after
// verification, with `operator.mjs retire --execute`.
//
//   node infra/staging/private-editor/deploy.mjs --stack <name> --dist <apps/axon-web/dist> \
//     --out <empty scratch dir> --operator-dir <owner-only dir created by operator.mjs init>
import { execFileSync } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { brotliDecompressSync } from 'node:zlib';
import {
  cpSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  writeFileSync,
  existsSync,
  realpathSync,
} from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import assert from 'node:assert/strict';
import { loadFixture, FIXTURE_REVISION } from './fixture.mjs';
import { DEFAULT_OPERATOR_DIR, readOperator } from './operator-files.mjs';
import { describeOwnedStack } from './aws-operator.mjs';
import { inventorySha256 } from './broker/lib/inventory.mjs';
import {
  PINNED,
  bindDeployment,
  checkProject,
  executeReconcile,
  providerState,
  boundDeployment,
  readBinding,
  bindingRecordId,
  readJournal,
  reconcilePlan,
  updateJournal,
  vercelApi,
} from './binding.mjs';

import {
  BROKER_COMMIT,
  BUILD_SOURCE,
  MANIFEST_SHA256,
  combined,
  expectedManifest,
  staticRoutes,
} from '../../../apps/axon-web/tests/private-delta/build-pin.mjs';

export const PROJECT = PINNED.projectName;
export const TEAM = PINNED.teamSlug;
export const FULL_NAME = 'axon_staging.analytics.orders';
export { BUILD_SOURCE, MANIFEST_SHA256, expectedManifest };
export const WASM_SHA256 = '26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a';
const here = dirname(fileURLToPath(import.meta.url));
const repo = resolve(here, '../../..');
const sha256 = (b) => createHash('sha256').update(b).digest('hex');

export function verifyDist(dist) {
  const manifest = expectedManifest();
  const routes = staticRoutes(manifest);
  const entries = readdirSync(dist, { recursive: true, withFileTypes: true });
  assert(
    entries.every((entry) => entry.isFile() || entry.isDirectory()),
    'unexpected non-file entry',
  );
  const files = entries
    .filter((f) => f.isFile())
    .map((f) => resolve(f.parentPath, f.name).slice(resolve(dist).length + 1))
    .sort();
  assert.deepEqual(files, Object.keys(manifest).sort(), 'static paths differ from the manifest');
  const actual = Object.fromEntries(files.map((p) => [p, sha256(readFileSync(join(dist, p)))]));
  assert.deepEqual(actual, manifest, 'dist differs from the selected manifest');
  assert.equal(sha256(JSON.stringify(actual) + '\n'), MANIFEST_SHA256);
  const build = JSON.parse(readFileSync(join(dist, 'axon-runtime-build.json'), 'utf8'));
  assert.equal(build.source_commit, BUILD_SOURCE);
  assert.equal(build.source_dirty, false);
  const module = files.filter((p) => /^assets\/delta-facade-.*\.wasm\.br$/.test(p));
  assert.equal(module.length, 1);
  assert.equal(sha256(brotliDecompressSync(readFileSync(join(dist, module[0])))), WASM_SHA256);
  return {
    files: files.length,
    verifiedRoutePlan: routes.size,
    supplementalRoutes: { '/': 'index.html', '/connect': 'index.html' },
    manifestSha256: MANIFEST_SHA256,
    sourceCommit: BUILD_SOURCE,
    module: module[0],
  };
}

function vercel(cwd, ...args) {
  return execFileSync('vercel', [...args, '--scope', TEAM, '--cwd', cwd], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
    maxBuffer: 16 * 1024 * 1024,
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { values } = parseArgs({
    options: {
      stack: { type: 'string' },
      dist: { type: 'string' },
      out: { type: 'string' },
      'operator-dir': { type: 'string' },
    },
  });
  const dir = resolve(values['operator-dir']);
  const out = resolve(values.out);
  assert(!existsSync(out) || readdirSync(out).length === 0, '--out must be empty');

  const dist = verifyDist(values.dist);
  if (combined) assert.notEqual(realpathSync(dir), realpathSync(DEFAULT_OPERATOR_DIR));

  // The deployed broker must be exactly the committed infra code.
  const head = execFileSync('git', ['-C', repo, 'rev-parse', 'HEAD'], {
    encoding: 'utf8',
  }).trim();
  assert.equal(
    execFileSync(
      'git',
      [
        '-C',
        repo,
        'status',
        '--porcelain',
        ...(combined ? [] : ['--', 'infra/staging/private-editor']),
      ],
      {
        encoding: 'utf8',
      },
    ),
    '',
    'commit infra/staging/private-editor before deploying',
  );
  const stagingCommit = BROKER_COMMIT ?? head;
  if (BROKER_COMMIT) {
    const broker = 'infra/staging/private-editor/broker';
    execFileSync('git', ['-C', repo, 'diff', '--exit-code', stagingCommit, '--', broker]);
    assert.equal(
      execFileSync('git', ['-C', repo, 'ls-files', '--others', '--', broker], { encoding: 'utf8' }),
      '',
      'unexpected files in the reviewed broker tree',
    );
  }

  // Project by pinned ID. Served bytes must equal the recorded build, so preview feedback (which
  // injects a script into HTML at deploy time) must be off.
  const project = checkProject(vercelApi('/v9/projects/' + PINNED.projectId));
  assert.equal(project.ssoProtection?.deploymentType, 'all_except_custom_domains');
  assert.deepEqual(project.oidcTokenConfig, { enabled: true, issuerMode: 'team' });
  assert.equal(project.enablePreviewFeedback, false, 'disable preview feedback first');
  assert.equal(project.nodeVersion, '24.x');
  assert.equal(project.passwordProtection ?? null, null);
  assert.equal(
    (project.env ?? []).length,
    0,
    'the staging project carries no environment variables',
  );

  // Recover any interrupted run before creating anything new. Never touches the bound preview or
  // deployments this tool did not create; refuses on any alias.
  // An inconclusive binding lookup throws here and stops the deploy before anything changes.
  const prior = combined ? readBinding(dir) : null;
  const boundId = prior?.deployment.id ?? boundDeployment(dir);
  if (prior) assert.equal(prior.meta.stack, values.stack);
  const protect = [bindingRecordId(dir)].filter(Boolean);
  {
    const { deployments, aliases } = providerState();
    const plan = reconcilePlan({
      journal: readJournal(dir),
      deployments,
      aliases,
      boundId,
      protect,
    });
    if (combined) {
      assert.equal(plan.remove.length + plan.settle.length + plan.refusals.length, 0);
    } else if (plan.remove.length || plan.settle.length || plan.refusals.length)
      executeReconcile(dir, plan);
  }

  const stack = describeOwnedStack(values.stack);
  const operator = readOperator(dir);
  const { objects, removedKey } = loadFixture();
  const inventory = objects.map(({ path, sizeBytes, etag }) => ({ path, sizeBytes, etag }));

  mkdirSync(out, { recursive: true });
  // APFS clones keep the reused build free of extra disk use and byte-identical.
  execFileSync('cp', ['-cRp', resolve(values.dist), join(out, 'dist')]);
  cpSync(join(here, 'broker/api'), join(out, 'api'), { recursive: true });
  cpSync(join(here, 'broker/lib'), join(out, 'lib'), { recursive: true });
  const config = {
    region: 'us-east-2',
    stack: stack.name,
    stackId: stack.id,
    bucket: stack.Bucket,
    table: stack.Table,
    roleArn: stack.RoleArn,
    prefix: 'orders/',
    fullName: FULL_NAME,
    tableId: 'tbl-axon-staging-orders-148',
    tableRoot: `s3://${stack.Bucket}/orders`,
    versions: [6, 7],
    grantMs: 60_000,
    armedGrantMs: 8_000,
    maxGenerations: 4,
    listPageSize: 2,
    // The only honest value in the editor's enum for a first-party test broker. See README.
    authority: 'mock_broker',
    inventory,
    inventorySha256: inventorySha256(inventory),
    removedKey,
    operatorKeySha256: operator.operatorKeySha256,
    fixtureRevision: FIXTURE_REVISION,
    stagingCommit,
    buildSourceCommit: BUILD_SOURCE,
    manifestSha256: MANIFEST_SHA256,
  };
  writeFileSync(
    join(out, 'lib/staging-config.mjs'),
    'export default ' + JSON.stringify(config, null, 2) + ';\n',
  );

  const production = JSON.parse(readFileSync(join(repo, 'vercel.json'), 'utf8'));
  const vercelJson = {
    $schema: production.$schema,
    installCommand: '',
    buildCommand: '',
    outputDirectory: 'dist',
    regions: ['cle1'],
    functions: { 'api/*.mjs': { maxDuration: 60, memory: 1024 } },
    rewrites: [
      { source: '/v1/catalog/read-access-plan', destination: '/api/broker?__op=plan' },
      {
        source: '/object-grants/:grant/:action',
        destination: '/api/broker?__op=object&__grant=:grant&__action=:action',
      },
      { source: '/v1/staging-test/:op', destination: '/api/staging?__op=:op' },
      ...production.rewrites,
    ],
    headers: production.headers,
  };
  writeFileSync(join(out, 'vercel.json'), JSON.stringify(vercelJson, null, 2) + '\n');

  vercel(out, 'link', '--yes', '--project', PROJECT);
  const link = JSON.parse(readFileSync(join(out, '.vercel/project.json'), 'utf8'));
  assert.equal(link.projectId, PINNED.projectId);
  assert.equal(link.orgId, PINNED.teamId);
  vercel(out, 'pull', '--yes', '--environment=preview');
  vercel(out, 'build', '--yes');
  verifyDist(join(out, '.vercel/output/static'));

  // Journal the run before Vercel creates anything, with the deployments that already exist.
  const { deployments: before, aliases } = providerState();
  if (combined) {
    assert(before.some((d) => d.id === prior.deployment.id && d.state === 'READY'));
    assert(before.every((d) => d.target === null && d.meta?.purpose === PINNED.purpose));
    assert.equal(aliases.length, 0);
  }
  const runId = randomUUID();
  updateJournal(dir, (j) => {
    j.runs.push({
      runId,
      startedAt: Date.now(),
      stagingCommit,
      stack: stack.name,
      status: 'started',
      before: before.map((d) => d.id),
      deployments: [],
    });
  });
  const run = (change) => updateJournal(dir, (j) => change(j.runs.find((r) => r.runId === runId)));

  // While a project has no production deployment, Vercel promotes the next CLI deployment to
  // production even with --target=preview. Such a deployment is inert here (the broker role trusts
  // only the preview OIDC subject) and protected; it is journaled and then removed.
  const deploy = () => {
    const output = vercel(
      out,
      'deploy',
      '--prebuilt',
      '--target=preview',
      '--yes',
      '--meta',
      'purpose=' + PINNED.purpose,
      '--meta',
      'buildSource=' + BUILD_SOURCE,
      '--meta',
      'fixture=' + FIXTURE_REVISION,
      '--meta',
      'stagingCommit=' + stagingCommit,
      '--meta',
      'stack=' + stack.name,
    ).trim();
    const url = output.startsWith('{')
      ? JSON.parse(output).deployment.url.replace(/^https:\/\//, '')
      : new URL(output.split('\n').pop()).host;
    const d = vercelApi('/v13/deployments/' + url);
    run((r) =>
      r.deployments.push({
        id: d.id,
        url: d.url,
        target: d.target ?? null,
        aliases: [...(d.alias ?? []), ...(d.automaticAliases ?? [])],
        createdAt: d.createdAt,
        disposition: 'pending',
      }),
    );
    return d;
  };
  let deployed = deploy();
  if (!combined && (deployed.target ?? null) === 'production') deployed = deploy();
  assert.equal(deployed.target ?? null, null, 'deployment is not a preview');
  if (combined) {
    assert(!before.some((d) => d.id === deployed.id));
    assert.equal(deployed.meta.buildSource, BUILD_SOURCE);
    assert.equal(deployed.meta.stagingCommit, stagingCommit);
    assert.equal(deployed.meta.stack, stack.name);
    assert.equal(deployed.meta.fixture, FIXTURE_REVISION);
  }
  run((r) => (r.status = 'deployed'));
  if (!combined) {
    const { deployments, aliases } = providerState();
    const plan = reconcilePlan({
      journal: readJournal(dir),
      deployments: deployments.filter((d) => d.id !== deployed.id),
      aliases,
      boundId,
      protect,
    });
    // Only this run's production promotions are removed here; the new preview is bound below.
    const promotions = plan.remove.filter((x) => x.reason === 'production promotion');
    executeReconcile(dir, { ...plan, remove: promotions, settle: [] });
  }
  // Journal the intent first. If the run stops after binding.json is written, reconcile keeps the
  // provider-verified preview and settles this run as bound.
  run((r) => (r.bindingIntent = deployed.id));
  const binding = bindDeployment(dir, deployed.id);
  run((r) => {
    r.status = 'bound';
    for (const x of r.deployments) if (x.id === deployed.id) x.disposition = 'bound';
  });
  const record = {
    schema: 'axon.private-editor-staging-deployment.v1',
    origin: binding.origin,
    teamId: binding.team.id,
    projectId: binding.project.id,
    deploymentId: binding.deployment.id,
    target: binding.target,
    stack: stack.name,
    stackId: stack.id,
    bucket: stack.Bucket,
    table: stack.Table,
    tableRoot: config.tableRoot,
    inventorySha256: config.inventorySha256,
    fullName: FULL_NAME,
    fixtureRevision: FIXTURE_REVISION,
    dist,
    stagingCommit,
    runId,
    bindingFile: join(dir, 'binding.json'),
  };
  writeFileSync(join(out, 'deployment.json'), JSON.stringify(record, null, 2) + '\n');
  console.log(JSON.stringify(record));
}
