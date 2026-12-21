import { describe, expect, it } from 'vitest';
import {
  assertStorageFaultRuntimeIdentity,
  type StorageFaultRuntimeIdentity,
} from '../tests/support/storage-fault-runtime.ts';

const checkout = 'a'.repeat(40);
const prHead = 'b'.repeat(40);
const base = 'd'.repeat(40);
const hash = 'c'.repeat(64);
const valid = {
  qualification: 'ci',
  checkout_commit: checkout,
  checkout_parents: [base, prHead],
  github_event_name: 'pull_request',
  github_event_sha: checkout,
  github_event_ref: 'refs/pull/326/merge',
  github_event_pr_number: 326,
  github_event_pr_base: base,
  github_event_pr_head: prHead,
  build: {
    schema_version: 1,
    tier: 'external-memory',
    browser_external_memory: true,
    source_commit: checkout,
    source_dirty: false,
  },
  generated_wasm_sha256: hash,
  dist_wasm: { path: 'engine.wasm', sha256: hash },
  read_errors: [],
} satisfies StorageFaultRuntimeIdentity;

describe('storage fault replay runtime identity', () => {
  it('accepts a synthetic PR checkout when the build matches the checkout', () => {
    expect(() => assertStorageFaultRuntimeIdentity(valid)).not.toThrow();
  });

  it('accepts a direct workflow dispatch on the checked-out commit', () => {
    expect(() =>
      assertStorageFaultRuntimeIdentity({
        ...valid,
        checkout_parents: [base],
        github_event_name: 'workflow_dispatch',
        github_event_ref: 'refs/heads/polly/axon-opfs-quota-replay',
        github_event_pr_number: null,
        github_event_pr_base: null,
        github_event_pr_head: null,
      }),
    ).not.toThrow();
  });

  it('accepts a synthetic merge based on a newer base than the PR event snapshot', () => {
    expect(() =>
      assertStorageFaultRuntimeIdentity({ ...valid, checkout_parents: ['e'.repeat(40), prHead] }),
    ).not.toThrow();
  });

  it('rejects a different second parent even when the event SHA and build match the checkout', () => {
    expect(() =>
      assertStorageFaultRuntimeIdentity({ ...valid, checkout_parents: [base, 'e'.repeat(40)] }),
    ).toThrow('second merge parent must match PR event head');
  });

  it.each([
    ['missing checkout', { checkout_commit: null }],
    ['missing build', { build: null }],
    ['missing build source', { build: { ...valid.build, source_commit: undefined } }],
    ['missing dirty bit', { build: { ...valid.build, source_dirty: undefined } }],
    ['dirty build', { build: { ...valid.build, source_dirty: true } }],
    ['missing PR head', { github_event_pr_head: null }],
    ['incorrect PR merge ref', { github_event_ref: 'refs/pull/327/merge' }],
    ['missing PR base', { github_event_pr_base: null }],
    ['invalid first parent', { checkout_parents: ['invalid', prHead] }],
    ['single parent checkout', { checkout_parents: [prHead] }],
    ['missing event SHA', { github_event_sha: null }],
    ['build from PR head', { build: { ...valid.build, source_commit: prHead } }],
    ['missing generated hash', { generated_wasm_sha256: null }],
    ['missing bundle artifact', { dist_wasm: null }],
    ['different bundle hash', { dist_wasm: { path: 'engine.wasm', sha256: 'd'.repeat(64) } }],
  ] as const)('rejects %s in CI', (_name, change) => {
    expect(() => assertStorageFaultRuntimeIdentity({ ...valid, ...change })).toThrow();
  });

  it('permits missing hosted provenance only with an explicit unqualified local receipt', () => {
    expect(() =>
      assertStorageFaultRuntimeIdentity({
        ...valid,
        qualification: 'local_unqualified',
        build: null,
        dist_wasm: null,
        read_errors: ['no local build'],
      }),
    ).not.toThrow();
  });
});
