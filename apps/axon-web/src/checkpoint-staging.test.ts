import { describe, expect, it } from 'vitest';
import { encodeCheckpointRequest, MAX_CHECKPOINT_STAGED_BYTES } from './checkpoint-staging';

describe('checkpoint request transport budget', () => {
  it('admits the raw maximum with worst-case decimal bytes and metadata', () => {
    const encoded = encodeCheckpointRequest([
      {
        relative_path: '_delta_log/checkpoint.parquet',
        bytes: Array(MAX_CHECKPOINT_STAGED_BYTES).fill(255),
      },
    ]);
    expect(new TextEncoder().encode(encoded).byteLength).toBeLessThan(32 * 1024 * 1024);
  });

  it('rejects an 8 MiB decimal byte array before it reaches WASM', () => {
    expect(() => encodeCheckpointRequest([{ bytes: Array(8 * 1024 * 1024).fill(255) }])).toThrow(
      'checkpoint request exceeds its encoded byte limit',
    );
  });

  it('counts UTF-8 metadata bytes rather than JavaScript characters', () => {
    expect(() =>
      encodeCheckpointRequest([{ relative_path: 'é'.repeat(16 * 1024 * 1024) }]),
    ).toThrow('checkpoint request exceeds its encoded byte limit');
  });
});
