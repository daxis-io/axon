// Decimal byte arrays need up to four JSON bytes per staged byte. Leave room for metadata.
export const MAX_CHECKPOINT_STAGED_BYTES = 7 * 1024 * 1024;

export function encodeCheckpointRequest(objects: readonly unknown[]): string {
  const encoded = JSON.stringify(objects);
  if (new TextEncoder().encode(encoded).byteLength > 32 * 1024 * 1024) {
    throw new Error('checkpoint request exceeds its encoded byte limit');
  }
  return encoded;
}
