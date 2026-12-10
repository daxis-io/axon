// Trusted, provider-verified binding to one immutable Vercel preview deployment.
//
// The expected team, project, target, OIDC subject and purpose are pinned here, not read from
// files. A binding record (binding.json, owner-only) names one deployment ID. Before any command
// sends a secret, readBinding() re-fetches that deployment from the Vercel API by ID and checks
// every pinned field, the recorded URL, origin and broker commit. Any mismatch or provider error
// throws, so nothing is sent.
//
// The deploy journal (journal.json, owner-only) records every deployment a run creates as soon as
// its ID is known, so an interrupted run can be reconciled before anything else proceeds.
import { execFileSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { isAbsolute, join, resolve } from 'node:path';
import { readPrivate, writePrivate } from './operator-files.mjs';
import { classifyVercelFailure, isAbsent, parseOutput } from './lookup.mjs';

export const PINNED = Object.freeze({
  teamId: 'team_6IZpCCCwp6s0gWM5gVGSCQOo',
  teamSlug: 'daxis-tech',
  projectId: 'prj_gRVB3XOA2cm3WxMtl9v6Op9slfin',
  projectName: 'axon-private-editor-staging',
  purpose: 'axon-175-private-editor-staging',
  oidcSubject: 'owner:daxis-tech:project:axon-private-editor-staging:environment:preview',
});
const PREVIEW_HOST = /^axon-private-editor-staging-[a-z0-9]+-daxis-tech\.vercel\.app$/;
const BINDING_SCHEMA = 'axon.private-editor-staging-binding.v1';
const JOURNAL_SCHEMA = 'axon.private-editor-staging-journal.v1';

// Authenticated Vercel REST call through the operator's CLI login. Output is parsed, never printed.
// `cli` is an absolute path to the CLI entry script, run with this Node, for callers (such as the
// #178 runner's control subprocess) whose minimal PATH does not include `vercel`.
export function vercelApi(path, { method, input, confirm = false, cli } = {}) {
  const args = ['api', path, '--scope', PINNED.teamSlug, '--raw'];
  if (method) args.push('-X', method);
  if (input) args.push('--input', input);
  // The CLI asks before DELETE; only an explicit teardown --execute confirms on the operator's behalf.
  if (method === 'DELETE' && confirm) args.push('--dangerously-skip-permissions');
  const [command, argv] = cli ? [process.execPath, [cli, ...args]] : ['vercel', args];
  let out;
  try {
    out = execFileSync(command, argv, {
      encoding: 'utf8',
      stdio: ['ignore', 'pipe', 'pipe'],
      timeout: 60_000,
      maxBuffer: 32 * 1024 * 1024,
    });
  } catch (error) {
    // stderr is classified, never printed.
    throw classifyVercelFailure(error.stderr);
  }
  return parseOutput(out, 'provider');
}

// Provider access for a given operator directory. tools.json (owner-only, written by
// `operator.mjs tools`) may pin the CLI entry script; otherwise `vercel` must be on PATH.
export function providerApi(dir) {
  const path = join(resolve(dir), 'tools.json');
  const cli = existsSync(path) ? readPrivate(path).vercelCli : undefined;
  if (
    cli !== undefined &&
    !(isAbsolute(cli) && /\/vercel\/dist\/vc\.js$/.test(cli) && existsSync(cli))
  )
    throw new Error('tools.json names no usable Vercel CLI');
  return (apiPath, options = {}) => vercelApi(apiPath, { ...options, cli });
}

export function checkProject(p) {
  const problems = [];
  if (p.id !== PINNED.projectId) problems.push('project id');
  if (p.accountId !== PINNED.teamId) problems.push('project team');
  if (p.name !== PINNED.projectName) problems.push('project name');
  if (problems.length) throw new Error('project rejected: ' + problems.join(', '));
  return p;
}

// Accepts only a ready, protected, alias-free preview of the pinned project in the pinned team,
// whose OIDC subject is the one the broker role trusts.
export function checkDeployment(d, expect = {}) {
  const problems = [];
  const need = (ok, what) => ok || problems.push(what);
  const c = d?.oidcTokenClaims ?? {};
  need(/^dpl_[A-Za-z0-9]+$/.test(d?.id ?? ''), 'deployment id');
  need(
    d?.ownerId === PINNED.teamId &&
      d?.team?.id === PINNED.teamId &&
      d?.team?.slug === PINNED.teamSlug,
    'team',
  );
  need(d?.projectId === PINNED.projectId && d?.name === PINNED.projectName, 'project');
  need((d?.target ?? null) === null, 'target is not preview');
  need(d?.readyState === 'READY', 'not ready');
  need(!d?.deletedAt, 'deleted');
  need(d?.public === false, 'public');
  need(PREVIEW_HOST.test(d?.url ?? ''), 'url');
  need(d?.meta?.purpose === PINNED.purpose, 'purpose');
  need(/^[0-9a-f]{40}$/.test(d?.meta?.stagingCommit ?? ''), 'broker commit');
  need(
    c.sub === PINNED.oidcSubject &&
      c.environment === 'preview' &&
      c.project_id === PINNED.projectId &&
      c.owner_id === PINNED.teamId,
    'oidc subject',
  );
  need((d?.alias ?? []).length === 0 && (d?.automaticAliases ?? []).length === 0, 'aliases');
  if (expect.id !== undefined) need(d?.id === expect.id, 'deployment changed');
  if (expect.url !== undefined) need(d?.url === expect.url, 'url changed');
  if (expect.stagingCommit !== undefined)
    need(d?.meta?.stagingCommit === expect.stagingCommit, 'broker commit changed');
  if (expect.stack !== undefined) need(d?.meta?.stack === expect.stack, 'stack changed');
  if (problems.length) throw new Error('deployment binding rejected: ' + problems.join(', '));
  return d;
}

export function bindingRecord(d) {
  checkDeployment(d);
  return {
    schema: BINDING_SCHEMA,
    team: { id: PINNED.teamId, slug: PINNED.teamSlug },
    project: { id: PINNED.projectId, name: PINNED.projectName },
    deployment: { id: d.id, url: d.url, createdAt: d.createdAt },
    target: 'preview',
    origin: 'https://' + d.url,
    oidcSubject: PINNED.oidcSubject,
    meta: {
      stagingCommit: d.meta.stagingCommit,
      buildSource: d.meta.buildSource,
      fixture: d.meta.fixture,
      stack: d.meta.stack,
    },
  };
}

export function bindDeployment(dir, deploymentId, api = vercelApi) {
  const record = {
    ...bindingRecord(api('/v13/deployments/' + deploymentId)),
    verifiedAt: new Date().toISOString(),
  };
  writePrivate(join(resolve(dir), 'binding.json'), record);
  return record;
}

// The only way credential-bearing commands learn the origin. Throws before anything is sent.
export function readBinding(dir, api = providerApi(dir)) {
  assertJournalSettled(dir);
  return verifyBindingRecord(dir, api);
}

// The binding checked against the pins and the provider, without the journal gate. Recovery uses
// this: a provider-verified binding.json is authoritative even when the run that wrote it was
// interrupted before journaling it as bound.
export function verifyBindingRecord(dir, api = providerApi(dir)) {
  const record = readPrivate(join(resolve(dir), 'binding.json'));
  const problems = [];
  if (record.schema !== BINDING_SCHEMA) problems.push('schema');
  if (record.team?.id !== PINNED.teamId || record.team?.slug !== PINNED.teamSlug)
    problems.push('team');
  if (record.project?.id !== PINNED.projectId || record.project?.name !== PINNED.projectName)
    problems.push('project');
  if (record.target !== 'preview') problems.push('target');
  if (record.oidcSubject !== PINNED.oidcSubject) problems.push('oidc subject');
  if (
    !PREVIEW_HOST.test(record.deployment?.url ?? '') ||
    record.origin !== 'https://' + record.deployment.url
  )
    problems.push('origin');
  if (problems.length) throw new Error('binding record rejected: ' + problems.join(', '));
  checkDeployment(api('/v13/deployments/' + record.deployment.id), {
    id: record.deployment.id,
    url: record.deployment.url,
    stagingCommit: record.meta?.stagingCommit,
    stack: record.meta?.stack,
  });
  return record;
}

export function readJournal(dir) {
  const path = join(resolve(dir), 'journal.json');
  if (!existsSync(path)) return { schema: JOURNAL_SCHEMA, projectId: PINNED.projectId, runs: [] };
  const journal = readPrivate(path, 1024 * 1024);
  if (journal.schema !== JOURNAL_SCHEMA || journal.projectId !== PINNED.projectId)
    throw new Error('journal rejected');
  return journal;
}

export function writeJournal(dir, journal) {
  writePrivate(join(resolve(dir), 'journal.json'), journal);
}

export function updateJournal(dir, change) {
  const journal = readJournal(dir);
  change(journal);
  writeJournal(dir, journal);
  return journal;
}

export const pendingRuns = (journal) =>
  journal.runs.filter((r) => r.status === 'started' || r.status === 'deployed');

export function assertJournalSettled(dir) {
  const pending = pendingRuns(readJournal(dir));
  if (pending.length)
    throw new Error(
      'an interrupted deployment run is unreconciled (' +
        pending.map((r) => r.runId).join(', ') +
        '); run operator.mjs reconcile first',
    );
}

// Pure plan over provider state. Deployments not created by this tool are never touched; their
// presence (or any alias) blocks the plan. Production promotions and deployments from interrupted
// runs are removed. Other unbound previews are removed only when `retire` is set.
export function reconcilePlan({
  journal,
  deployments,
  aliases,
  boundId,
  retire = false,
  protect = [],
}) {
  const pending = pendingRuns(journal);
  const remove = [];
  const unbound = [];
  const refusals = [];
  for (const d of deployments) {
    if (d.projectId !== undefined && d.projectId !== PINNED.projectId) {
      refusals.push({ id: d.id, reason: 'other project' });
      continue;
    }
    if (protect.includes(d.id) && d.id !== boundId) {
      unbound.push({ id: d.id, url: d.url, protected: true });
      continue;
    }
    if (d.id === boundId) {
      if ((d.target ?? null) !== null)
        refusals.push({ id: d.id, reason: 'bound deployment is not a preview' });
      continue;
    }
    if (d.meta?.purpose !== PINNED.purpose) {
      refusals.push({ id: d.id, reason: 'not created by this tool' });
      continue;
    }
    const run = pending.find(
      (r) =>
        r.deployments.some((x) => x.id === d.id) ||
        (!r.before.includes(d.id) && d.createdAt >= r.startedAt),
    );
    if ((d.target ?? null) === 'production')
      remove.push({ id: d.id, url: d.url, reason: 'production promotion' });
    else if (run) remove.push({ id: d.id, url: d.url, reason: 'interrupted run ' + run.runId });
    else if (retire) remove.push({ id: d.id, url: d.url, reason: 'superseded preview' });
    else unbound.push({ id: d.id, url: d.url });
  }
  const removing = new Set(remove.map((r) => r.id));
  for (const a of aliases)
    if (!removing.has(a.deploymentId))
      refusals.push({
        id: a.deploymentId,
        reason: 'alias ' + a.alias + ' outside a removed deployment',
      });
  return { boundId, protect, remove, unbound, refusals, settle: pending.map((r) => r.runId) };
}

export function providerState(api = vercelApi) {
  const deployments = [];
  let until;
  for (let page = 0; page < 10; page++) {
    const q =
      `/v6/deployments?projectId=${PINNED.projectId}&limit=100` + (until ? `&until=${until}` : '');
    const body = api(q);
    deployments.push(
      ...body.deployments.map((d) => ({
        id: d.uid,
        url: d.url,
        target: d.target ?? null,
        meta: d.meta,
        createdAt: d.createdAt ?? d.created,
        state: d.state ?? d.readyState,
      })),
    );
    until = body.pagination?.next;
    if (!until) break;
  }
  const aliases = (api(`/v4/aliases?projectId=${PINNED.projectId}&limit=100`).aliases ?? []).map(
    (a) => ({ alias: a.alias, deploymentId: a.deploymentId }),
  );
  return { deployments, aliases };
}

// The deployment the binding names, if binding.json exists and verifies with the provider.
// When binding.json exists, reconciliation may proceed only if the binding verifies, or if the
// provider positively confirms its deployment no longer exists. Any inconclusive lookup (timeout,
// denied, malformed, unreadable record, failed check) throws and halts destructive work.
export function boundDeployment(dir, api = providerApi(dir)) {
  if (!existsSync(join(resolve(dir), 'binding.json'))) return undefined;
  try {
    return verifyBindingRecord(dir, api).deployment.id;
  } catch (error) {
    if (isAbsent(error)) return undefined;
    throw new Error('binding could not be verified; reconciliation halted (' + error.message + ')');
  }
}

// The deployment named by binding.json, read locally. It is never removed by reconciliation,
// whatever the provider says. An unreadable record throws.
export function bindingRecordId(dir) {
  const path = join(resolve(dir), 'binding.json');
  if (!existsSync(path)) return undefined;
  const id = readPrivate(path).deployment?.id;
  if (!/^dpl_[A-Za-z0-9]+$/.test(id ?? '')) throw new Error('binding.json names no deployment');
  return id;
}

// One reconciliation pass with injectable provider access, used by operator.mjs and deploy.mjs.
export function reconcileOnce(
  dir,
  { api = providerApi(dir), retire = false, execute = false, remove } = {},
) {
  const protect = [bindingRecordId(dir)].filter(Boolean);
  const boundId = retire ? readBinding(dir, api).deployment.id : boundDeployment(dir, api);
  const { deployments, aliases } = providerState(api);
  const journal = readJournal(dir);
  const plan = reconcilePlan({ journal, deployments, aliases, boundId, retire, protect });
  if (retire) {
    const exported = new Set((journal.evidence ?? []).map((e) => e.deploymentId));
    for (const r of plan.remove)
      if (!exported.has(r.id))
        plan.refusals.push({ id: r.id, reason: 'export its evidence first (export-evidence)' });
  }
  if (execute) executeReconcile(dir, plan, { api, ...(remove && { remove }) });
  return { executed: execute, ...plan, boundId: boundId ?? null };
}

const removeDeployment = (url) =>
  execFileSync('vercel', ['remove', url, '--yes', '--scope', PINNED.teamSlug], {
    stdio: ['ignore', 'ignore', 'ignore'],
  });

// Removes the planned deployments after re-checking each one's ownership by ID, then settles the
// interrupted runs: a run whose deployment is the verified binding is settled as bound.
export function executeReconcile(
  dir,
  plan,
  { api = providerApi(dir), remove = removeDeployment } = {},
) {
  if (plan.refusals.length) throw new Error('reconcile refused: ' + JSON.stringify(plan.refusals));
  for (const { id, url } of plan.remove) {
    if (id === plan.boundId || (plan.protect ?? []).includes(id))
      throw new Error('refusing to remove the bound deployment');
    const d = api('/v13/deployments/' + id);
    if (
      d.projectId !== PINNED.projectId ||
      d.ownerId !== PINNED.teamId ||
      d.meta?.purpose !== PINNED.purpose
    )
      throw new Error('ownership changed for ' + id);
    remove(url);
    updateJournal(dir, (j) => {
      for (const r of j.runs)
        for (const x of r.deployments) if (x.id === id) x.disposition = 'removed';
      j.removed = [...(j.removed ?? []), { id, url, at: new Date().toISOString() }];
    });
  }
  updateJournal(dir, (j) => {
    for (const r of j.runs) {
      if (!plan.settle.includes(r.runId)) continue;
      const bound = r.deployments.find((x) => x.id === plan.boundId);
      if (bound) bound.disposition = 'bound';
      r.status = bound ? 'bound' : 'recovered';
    }
  });
}
