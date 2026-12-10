import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const COMBINED_SOURCE = 'cdaefab1ea2a36c5450761193e3dafd47b1d8b85';
const historicalSource = 'f4b6516a33259a9b1806e24607df16cfaac8fbd6';
const builds = new Map([
  [
    historicalSource,
    { sha256: 'ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a' },
  ],
  [
    COMBINED_SOURCE,
    {
      directory: 'combined-183-179',
      sha256: 'be949298aed73f1cbdfeb7aeb21e25d0188d505db14c9b48201f2d218d86b796',
    },
  ],
  [
    '5f550a42dc8f20295c504dc3f38d81eaaf2fcc12',
    {
      directory: 'main-ce01460',
      sha256: '0dc1a6baa4a08171c58e92acc30f3c3afb49d507804da964edc988f1b54c2ece',
    },
  ],
]);
export const BUILD_SOURCE = process.env.AXON_STAGING_BUILD_SOURCE ?? historicalSource;
const selected = builds.get(BUILD_SOURCE);
assert(selected, 'unknown staging build pin');
export const combined = BUILD_SOURCE !== historicalSource;
export const MANIFEST_SHA256 = selected.sha256;

export function expectedManifest() {
  const directory = new URL('../../../../docs/program/editor-private-delta/', import.meta.url);
  const bytes = combined
    ? readFileSync(new URL(selected.directory + '/bundle-manifest.json', directory))
    : execFileSync(
        'tar',
        ['-xOzf', fileURLToPath(new URL('receipts.tar.gz', directory)), 'bundle-manifest.json'],
        { env: { PATH: process.env.PATH } },
      );
  assert.equal(createHash('sha256').update(bytes).digest('hex'), MANIFEST_SHA256);
  return JSON.parse(bytes);
}
