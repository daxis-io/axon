import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export const COMBINED_SOURCE = 'cdaefab1ea2a36c5450761193e3dafd47b1d8b85';
export const CHECKSUM_SOURCE = '93e6740f629ffc741b51283db1b25cdc9b019d79';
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
  [
    '0ba49d420c6c4c2ddd0643caffd21a3626fb9d10',
    {
      directory: 'published-main-cdb81a2',
      sha256: 'f97c061fe6f8a819be34b7c5c8033f9e746e78810a8b05e62bb2616747022103',
      brokerCommit: '48e09d9bd5f820b47ffe900643503d5dfa83239c',
    },
  ],
  [
    '77d5c5fdac6ded0b2edd170047a36458b5166368',
    {
      directory: 'published-main-cdb81a2/guarded-77d5c5f',
      sha256: '222bc500f1912f0e0abab4284769426f3d4898a9fa9ee560d87b456729d2d56d',
      brokerCommit: '48e09d9bd5f820b47ffe900643503d5dfa83239c',
    },
  ],
  [
    CHECKSUM_SOURCE,
    {
      directory: 'checksum-package-93e6740',
      sha256: 'e447d4f6ec2a7d92ff346df48b2dd6cde4f37768eb54368258f09c2686f43fba',
      wasmSha256: '3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019',
      brokerCommit: '48e09d9bd5f820b47ffe900643503d5dfa83239c',
    },
  ],
]);
export const BUILD_SOURCE = process.env.AXON_STAGING_BUILD_SOURCE ?? historicalSource;
const selected = builds.get(BUILD_SOURCE);
assert(selected, 'unknown staging build pin');
export const combined = BUILD_SOURCE !== historicalSource;
export const MANIFEST_SHA256 = selected.sha256;
export const BROKER_COMMIT = selected.brokerCommit;
export const WASM_SHA256 =
  selected.wasmSha256 ?? '26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a';

export function staticRoutes(manifest) {
  assert(Object.hasOwn(manifest, 'index.html'), 'missing index.html in the static manifest');
  const routes = new Map([
    ['/', 'index.html'],
    ['/connect', 'index.html'],
  ]);
  for (const file of Object.keys(manifest)) {
    assert(!routes.has('/' + file), 'static path conflicts with a supplemental route');
    routes.set('/' + file, file);
  }
  return routes;
}

export function expectedManifest(source = BUILD_SOURCE) {
  const build = builds.get(source);
  assert(build, 'unknown staging build pin');
  const directory = new URL('../../../../docs/program/editor-private-delta/', import.meta.url);
  const bytes = build.directory
    ? readFileSync(new URL(build.directory + '/bundle-manifest.json', directory))
    : execFileSync(
        'tar',
        ['-xOzf', fileURLToPath(new URL('receipts.tar.gz', directory)), 'bundle-manifest.json'],
        { env: { PATH: process.env.PATH } },
      );
  assert.equal(createHash('sha256').update(bytes).digest('hex'), build.sha256);
  return JSON.parse(bytes);
}
