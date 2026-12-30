import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { build, checkSurface } from './cloudflare.mjs';

test('reject missing arguments and unpinned tools before writing output', t => {
  const dir = mkdtempSync(join(tmpdir(), 'axon-test-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const out = join(dir, 'out');
  const fake = join(dir, 'wasm-opt');
  writeFileSync(fake, 'untrusted');
  assert.throws(() => build(undefined, out), /WASM_OPT/);
  assert.throws(() => build(fake, undefined), /output directory/);
  assert.throws(() => build(fake, out), /SHA-256 for optimizer/);
  assert.equal(existsSync(out), false);
});

test('require a valid module with matching import and export names and kinds', () => {
  // (module (import "m" "f" (func)) (export "x" (func 0)))
  const module = Buffer.from('0061736d01000000010401600000020701016d0166000007050101780000', 'hex');
  assert.deepEqual(checkSurface(module, module), { imports: 1, exports: 1 });
  for (const name of ['m', 'f', 'x']) {
    const changed = Buffer.from(module);
    changed[changed.indexOf(name, 8)] = 0x7a;
    assert.throws(() => checkSurface(module, changed), /mismatch/);
  }
  assert.throws(() => checkSurface(module, module.subarray(1)), WebAssembly.CompileError);
});
