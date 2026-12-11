import { createHash } from 'node:crypto';

// Canonical digest of a fixture inventory: [path, sizeBytes, etag] tuples sorted by path. The same
// digest is computed from the pinned Git blobs, from the broker's baked config and from the live
// bucket listing, so all three can be compared in one receipt.
export function inventorySha256(objects) {
  const rows = objects
    .map(({ path, sizeBytes, etag }) => [path, sizeBytes, etag])
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  return createHash('sha256').update(JSON.stringify(rows)).digest('hex');
}
