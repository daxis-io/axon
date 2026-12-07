import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const COMBINED_SOURCE = 'cdaefab1ea2a36c5450761193e3dafd47b1d8b85';
const historicalSource = 'f4b6516a33259a9b1806e24607df16cfaac8fbd6';
export const BUILD_SOURCE = process.env.AXON_STAGING_BUILD_SOURCE ?? historicalSource;
assert([COMBINED_SOURCE, historicalSource].includes(BUILD_SOURCE), 'unknown staging build pin');
export const combined = BUILD_SOURCE === COMBINED_SOURCE;
export const MANIFEST_SHA256 = combined
  ? 'be949298aed73f1cbdfeb7aeb21e25d0188d505db14c9b48201f2d218d86b796'
  : 'ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a';

export function expectedManifest() {
  const directory = new URL('../../../../docs/program/editor-private-delta/', import.meta.url);
  const bytes = combined
    ? readFileSync(new URL('combined-183-179/bundle-manifest.json', directory))
    : execFileSync(
        'tar',
        ['-xOzf', fileURLToPath(new URL('receipts.tar.gz', directory)), 'bundle-manifest.json'],
        { env: { PATH: process.env.PATH } },
      );
  assert.equal(createHash('sha256').update(bytes).digest('hex'), MANIFEST_SHA256);
  return JSON.parse(bytes);
}
