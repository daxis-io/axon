import assert from 'node:assert/strict';
import { posix } from 'node:path';

export function checkWorkerAssets(js, worker, packaged, emitted) {
  assert(!js.includes('/assets/'), `unexpected root asset reference in ${worker}`);
  const siblings = packaged.map((path) => './' + posix.basename(path));
  // A module-relative URL is a packaged asset. A storage-relative URL is runtime data.
  const operands = /\b(?:from\s*|import\s*(?:\(\s*)?)(["'`])([^"'`\r\n]+)\1/g;
  const moduleUrls =
    /\bnew\s+URL\s*\(\s*(["'`])([^"'`\r\n]+)\1\s*,\s*import\s*\.\s*meta\s*\.\s*url\b/g;
  const literals = /(["'`])((?:\.{0,2}\/|[\w-]+[./])[\w./%+~@?&#=-]+)\1/g;
  for (const [, , literal] of js.matchAll(operands)) {
    const [path] = literal.split(/[?#]/);
    assert(siblings.includes(path), `unpackaged asset reference ${literal} in ${worker}`);
  }
  for (const [, , literal] of js.matchAll(moduleUrls)) {
    if (URL.canParse(literal)) continue;
    const [path] = literal.split(/[?#]/);
    assert(siblings.includes(path), `unpackaged asset reference ${literal} in ${worker}`);
  }
  for (const [, , literal] of js.matchAll(literals)) {
    const [path] = literal.split(/[?#]/);
    const root = path.startsWith('/');
    const entry = root ? 'static' + path : posix.join(posix.dirname(worker), path);
    if (emitted.has(entry) || (root && posix.extname(path))) {
      assert(siblings.includes(path), `unexpected asset reference ${literal} in ${worker}`);
    }
  }
}
