// The synthetic #148 V2 checkpoint/sidecar/tail fixture, read straight from its pinned Git revision.
// v8 is a fixture-only copy of the v6 removal, exactly as tests/private-delta/minio.py seeds it.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';

export const FIXTURE_REVISION = '8d52f15dfd303e1dec500afc5fd4d3cc29d414e2';
const ROOT = 'apps/axon-web/tests/fixtures/canonical-checkpoint-v2-parquet-sidecar-tail/';
const git = (...args) => execFileSync('git', args, { maxBuffer: 64 * 1024 * 1024 });

export function loadFixture() {
  const table = ROOT + 'table/';
  const paths = git(
    'ls-tree',
    '--full-tree',
    '-r',
    '--name-only',
    FIXTURE_REVISION,
    '--',
    ':(top)' + table,
  )
    .toString()
    .split('\n')
    .filter(Boolean);
  const objects = paths.map((path) => ({
    path: path.slice(table.length),
    bytes: git('show', FIXTURE_REVISION + ':' + path),
  }));
  const v6 = objects.find((o) => o.path === '_delta_log/00000000000000000006.json');
  objects.push({ path: '_delta_log/00000000000000000008.json', bytes: v6.bytes });
  const removedKey = decodeURIComponent(JSON.parse(v6.bytes).remove.path);
  for (const o of objects) {
    o.sizeBytes = o.bytes.length;
    // Single-part S3 uploads use the quoted MD5 of the body as their ETag.
    o.etag = '"' + createHash('md5').update(o.bytes).digest('hex') + '"';
    o.sha256 = createHash('sha256').update(o.bytes).digest('hex');
  }
  objects.sort((a, b) => (a.path < b.path ? -1 : 1));
  const oracle = JSON.parse(git('show', FIXTURE_REVISION + ':' + ROOT + 'independent-oracle.json'));
  return { objects, removedKey, oracle };
}
