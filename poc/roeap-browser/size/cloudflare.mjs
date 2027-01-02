// Offline, opt-in derivative for the private Worker experiment.
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { brotliDecompressSync } from 'node:zlib';

const archive = new URL('../kernel-candidate/checksum-package.tar.gz', import.meta.url);
export const pins = {
  archive: 'ed430d7c2647da27f72f37eaa32f7d37dc04a001d0553c2fe7f353ee3d6f9835',
  glue: '7e31a4608d7b8f934e39937a16c167c711986ea6c2eb099f1a09f20d2a74540f',
  source: '3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019',
  optimizer: '3836c83e2b8999d48013334f7e97bf5078f3fa81c9beb9df5cdcef8df8202fdf',
  compact: '899a7cbad4d2e9bd89632cbe96ea536a166e85725a46ac95c6e95ae4c0d4d907',
};

function checked(name, bytes) {
  if (createHash('sha256').update(bytes).digest('hex') !== pins[name]) {
    throw new Error('Unexpected SHA-256 for ' + name);
  }
  return bytes;
}

export function checkSurface(source, compact) {
  function describe(bytes) {
    const mod = new WebAssembly.Module(bytes);
    const sorted = entries => entries.map(e => JSON.stringify(e)).sort();
    return {
      imports: sorted(WebAssembly.Module.imports(mod)),
      exports: sorted(WebAssembly.Module.exports(mod)),
    };
  }
  const a = describe(source);
  const b = describe(compact);
  if (JSON.stringify(a) !== JSON.stringify(b)) throw new Error('Wasm import/export mismatch');
  return { imports: a.imports.length, exports: a.exports.length };
}

export function build(optimizer, out) {
  if (!optimizer || !out) throw new Error('Specify WASM_OPT and a new output directory');
  const tool = resolve(optimizer);
  checked('optimizer', readFileSync(tool));
  const input = checked('archive', readFileSync(archive));
  const member = name => execFileSync('tar', ['-xOzf', '-', 'pkg/' + name], {
    input, maxBuffer: 8 * 1024 * 1024,
  });
  const glue = checked('glue', member('proof.js'));
  const source = checked('source', brotliDecompressSync(member('proof_bg.wasm.br')));
  const work = mkdtempSync(join(tmpdir(), 'axon-delta-'));
  try {
    const before = join(work, 'source.wasm');
    const after = join(work, 'compact.wasm');
    writeFileSync(before, source);
    execFileSync(tool, ['-Oz', before, '-o', after], {
      env: { ...process.env, BINARYEN_CORES: '2' }, stdio: 'inherit',
    });
    const compact = checked('compact', readFileSync(after));
    if (compact.length >= source.length) throw new Error('Expected a smaller module');
    const manifest = {
      sha256: pins, binaryen: '129 -Oz', sourceBytes: source.length,
      compactBytes: compact.length, surface: checkSurface(source, compact),
    };
    // An existing directory, including the browser package, is never a target.
    mkdirSync(out);
    try {
      writeFileSync(join(out, 'proof.js'), glue, { flag: 'wx' });
      writeFileSync(join(out, 'proof_bg.wasm'), compact, { flag: 'wx' });
      writeFileSync(join(out, 'manifest.json'), JSON.stringify(manifest, null, 2) + '\n', { flag: 'wx' });
    } catch (err) {
      rmSync(out, { recursive: true, force: true });
      throw err;
    }
    return manifest;
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

if (import.meta.main) console.log(build(process.env.WASM_OPT, process.argv[2]));
