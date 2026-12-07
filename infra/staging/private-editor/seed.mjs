#!/usr/bin/env node
// Seeds the synthetic #148 fixture into the private staging bucket and verifies the stored
// inventory (keys, sizes, ETags) against the pinned Git blobs. Uses the operator's AWS CLI identity.
//   node infra/staging/private-editor/seed.mjs <bucket>
import { execFileSync } from 'node:child_process';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import assert from 'node:assert/strict';
import { loadFixture, FIXTURE_REVISION } from './fixture.mjs';

const bucket = process.argv[2];
assert(
  /^axon-private-editor-stg-\d{12}-\d{8}t\d{4}z$/.test(bucket ?? ''),
  'expected the staging bucket',
);
const region = 'us-east-2';
const aws = (...args) =>
  execFileSync('aws', ['--region', region, '--output', 'json', ...args], { encoding: 'utf8' });
const { objects } = loadFixture();
const temp = mkdtempSync(join(tmpdir(), 'axon-staging-seed-'));
try {
  for (const [i, o] of objects.entries()) {
    const file = join(temp, String(i));
    writeFileSync(file, o.bytes);
    aws(
      's3api',
      'put-object',
      '--bucket',
      bucket,
      '--key',
      'orders/' + o.path,
      '--body',
      file,
      '--content-type',
      o.path.endsWith('.json') ? 'application/json' : 'application/octet-stream',
      '--tagging',
      'Fixture=axon-148-' + FIXTURE_REVISION.slice(0, 12),
    );
  }
} finally {
  rmSync(temp, { recursive: true, force: true });
}
const listed = JSON.parse(aws('s3api', 'list-objects-v2', '--bucket', bucket)).Contents ?? [];
const stored = listed.map((o) => [o.Key, o.Size, o.ETag]).sort();
const expected = objects.map((o) => ['orders/' + o.path, o.sizeBytes, o.etag]).sort();
assert.deepEqual(stored, expected);
console.log(JSON.stringify({ bucket, fixtureRevision: FIXTURE_REVISION, objects: stored.length }));
