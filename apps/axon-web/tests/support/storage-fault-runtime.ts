import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync, readdirSync } from 'node:fs';

const WEB = new URL('../../', import.meta.url);
export const WASM_PATH = '/src/wasm/axon_web_wasm_bg.wasm';

export const sha256Hex = (bytes: Uint8Array): string =>
  createHash('sha256').update(bytes).digest('hex');

type Manifest = {
  schema_version?: number;
  tier?: string;
  browser_external_memory?: boolean;
  source_commit?: string;
  source_dirty?: boolean;
};

export function storageFaultRuntimeIdentity(env: NodeJS.ProcessEnv = process.env) {
  const read_errors: string[] = [];
  function read<T>(name: string, load: () => T): T | null {
    try {
      return load();
    } catch (error) {
      read_errors.push(`${name}: ${String(error)}`);
      return null;
    }
  }
  const event_name = env.GITHUB_EVENT_NAME ?? null;
  const pr =
    event_name === 'pull_request'
      ? read('GitHub PR event', () => {
          if (!env.GITHUB_EVENT_PATH) throw new Error('GITHUB_EVENT_PATH missing');
          const event: {
            number?: number;
            pull_request?: { base?: { sha?: string }; head?: { sha?: string } };
          } = JSON.parse(readFileSync(env.GITHUB_EVENT_PATH, 'utf8'));
          return {
            number: event.number ?? null,
            base: event.pull_request?.base?.sha ?? null,
            head: event.pull_request?.head?.sha ?? null,
          };
        })
      : null;
  const dist_wasm = read('production bundle WASM', () => {
    const assets = new URL('dist/assets/', WEB);
    const paths = readdirSync(assets).filter((path) => path.endsWith('.wasm'));
    assert.equal(paths.length, 1, 'expected one production bundle WASM');
    return { path: paths[0], sha256: sha256Hex(readFileSync(new URL(paths[0], assets))) };
  });
  const checkout = read('git HEAD', () =>
    execFileSync('git', ['rev-parse', 'HEAD'], { cwd: WEB, encoding: 'utf8' }).trim(),
  );
  // The raw commit header retains parent IDs in the workflow's shallow checkout.
  const parents: readonly string[] | null = checkout
    ? read('checkout parent IDs', () =>
        execFileSync('git', ['cat-file', 'commit', checkout], { cwd: WEB, encoding: 'utf8' })
          .split('\n\n', 1)[0]
          .split('\n')
          .filter((line) => line.startsWith('parent '))
          .map((line) => line.slice('parent '.length)),
      )
    : null;
  return {
    qualification:
      env.CI || env.GITHUB_ACTIONS === 'true' ? ('ci' as const) : ('local_unqualified' as const),
    checkout_commit: checkout,
    checkout_parents: parents,
    github_event_name: event_name,
    github_event_sha: env.GITHUB_SHA ?? null,
    github_event_ref: env.GITHUB_REF ?? null,
    github_event_pr_number: pr?.number ?? null,
    github_event_pr_base: pr?.base ?? null,
    github_event_pr_head: pr?.head ?? null,
    build: read(
      'runtime build manifest',
      (): Manifest =>
        JSON.parse(readFileSync(new URL('dist/axon-runtime-build.json', WEB), 'utf8')),
    ),
    generated_wasm_sha256: read('generated dev-server WASM', () =>
      sha256Hex(readFileSync(new URL(WASM_PATH.slice(1), WEB))),
    ),
    dist_wasm,
    read_errors,
  };
}

export type StorageFaultRuntimeIdentity = ReturnType<typeof storageFaultRuntimeIdentity>;

export function assertStorageFaultRuntimeIdentity(runtime: StorageFaultRuntimeIdentity): void {
  if (runtime.qualification === 'local_unqualified') return;
  assert.deepEqual(runtime.read_errors, [], 'CI runtime identity files must be readable');
  const sha = /^[0-9a-f]{40}$/;
  assert.match(runtime.checkout_commit ?? '', sha, 'checkout commit is required');
  assert.equal(
    runtime.github_event_sha,
    runtime.checkout_commit,
    'checkout must match GitHub event SHA',
  );
  if (runtime.github_event_name === 'pull_request') {
    const prNumber = runtime.github_event_pr_number;
    assert(
      prNumber !== null && Number.isSafeInteger(prNumber) && prNumber > 0,
      'PR event number is required',
    );
    assert.equal(
      runtime.github_event_ref,
      `refs/pull/${prNumber}/merge`,
      'expected the PR synthetic merge ref',
    );
    assert.match(runtime.github_event_pr_base ?? '', sha, 'PR event base is required');
    assert.match(runtime.github_event_pr_head ?? '', sha, 'PR event head is required');
    const parents = runtime.checkout_parents;
    assert(parents?.length === 2, 'expected two synthetic merge parents');
    // GitHub can synthesize the merge on a newer base than the PR event snapshot.
    assert.match(parents[0], sha, 'first merge parent must identify the checkout base');
    assert.equal(
      parents[1],
      runtime.github_event_pr_head,
      'second merge parent must match PR event head',
    );
  } else {
    assert(
      runtime.github_event_name === 'workflow_dispatch' || runtime.github_event_name === 'push',
      'expected a GitHub PR, push, or exact-head dispatch event',
    );
  }
  const build = runtime.build;
  assert(build, 'runtime build manifest is required');
  assert.equal(build.schema_version, 1);
  assert.equal(build.tier, 'external-memory');
  assert.equal(build.browser_external_memory, true);
  assert.equal(
    build.source_commit,
    runtime.checkout_commit,
    'runtime build must match the checkout',
  );
  assert.equal(build.source_dirty, false, 'a clean runtime build is required');
  const digest = /^[0-9a-f]{64}$/;
  assert.match(runtime.generated_wasm_sha256 ?? '', digest, 'generated WASM hash is required');
  assert.match(runtime.dist_wasm?.sha256 ?? '', digest, 'bundle WASM hash is required');
  assert.equal(
    runtime.dist_wasm?.sha256,
    runtime.generated_wasm_sha256,
    'generated and bundled WASM must match',
  );
}
