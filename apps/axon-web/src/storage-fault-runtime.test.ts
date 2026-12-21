import { describe, expect, it } from 'vitest';
import {
  assertStorageFaultRuntimeIdentity,
  type StorageFaultRuntimeIdentity,
} from '../tests/support/storage-fault-runtime.ts';

const checkout = 'a'.repeat(40);
const prHead = 'b'.repeat(40);
const hash = 'c'.repeat(64);
const valid = {
  qualification: 'ci',
  checkout_commit: checkout,
  github_event_name: 'pull_request',
  github_event_sha: checkout,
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
        github_event_name: 'workflow_dispatch',
        github_event_pr_head: null,
      }),
    ).not.toThrow();
  });

  it.each([
    ['missing checkout', { checkout_commit: null }],
    ['missing build', { build: null }],
    ['missing build source', { build: { ...valid.build, source_commit: undefined } }],
    ['missing dirty bit', { build: { ...valid.build, source_dirty: undefined } }],
    ['dirty build', { build: { ...valid.build, source_dirty: true } }],
    ['missing PR head', { github_event_pr_head: null }],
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
