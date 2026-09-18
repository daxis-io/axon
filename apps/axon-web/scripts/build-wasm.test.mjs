import assert from 'node:assert/strict';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const app = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const command = JSON.parse(readFileSync(join(app, 'package.json'), 'utf8')).scripts['build:wasm'];

test('build:wasm consumes Cargo-selected output and stops on build failure', () => {
  const cargo = execFileSync('which', ['cargo'], { encoding: 'utf8' }).trim();
  const root = mkdtempSync(join(tmpdir(), 'axon wasm target '));
  try {
    const cwd = join(root, 'apps', 'axon-web');
    const bin = join(root, 'bin');
    mkdirSync(cwd, { recursive: true });
    mkdirSync(bin);
    mkdirSync(join(root, '.cargo'));
    mkdirSync(join(root, 'src'));
    writeFileSync(
      join(root, 'Cargo.toml'),
      '[package]\nname = "axon-web-wasm"\nversion = "0.0.0"\nedition = "2021"\n',
    );
    writeFileSync(join(root, 'src/lib.rs'), '');
    execFileSync(cargo, ['generate-lockfile', '--offline'], { cwd });
    // Run the real entry point in a disposable app with a stale default artifact.
    mkdirSync(join(cwd, 'scripts'));
    const script = join(app, 'scripts', 'build-wasm.mjs');
    try {
      writeFileSync(join(cwd, 'scripts', 'build-wasm.mjs'), readFileSync(script));
    } catch (error) {
      if (error.code !== 'ENOENT') throw error;
    }
    writeFileSync(
      join(bin, 'cargo'),
      `#!${process.execPath}
const fs = require('node:fs');
const path = require('node:path');
const target = process.env.SELECTED_TARGET;
if (process.argv[2] === 'metadata') {
  const result = require('node:child_process').spawnSync(process.env.REAL_CARGO, process.argv.slice(2), {stdio: 'inherit'});
  process.exit(result.status ?? 1);
} else {
  const index = process.argv.indexOf('--target-dir');
  if (index < 0 || path.resolve(process.argv[index + 1]) !== target) throw new Error('build did not receive the Cargo-selected target');
  if (process.env.FAIL_BUILD === '1') process.exit(17);
  const output = path.join(target, 'wasm32-unknown-unknown/release/axon_web_wasm.wasm');
  fs.mkdirSync(path.dirname(output), {recursive: true});
  fs.writeFileSync(output, 'fresh selected artifact');
}
`,
      { mode: 0o755 },
    );
    writeFileSync(
      join(bin, 'wasm-bindgen'),
      `#!${process.execPath}
const fs = require('node:fs');
fs.writeFileSync(process.env.BINDGEN_RECEIPT, fs.readFileSync(process.argv[2]));
`,
      { mode: 0o755 },
    );
    const stale = join(root, 'target/wasm32-unknown-unknown/release');
    mkdirSync(stale, { recursive: true });
    writeFileSync(join(stale, 'axon_web_wasm.wasm'), 'stale default artifact');
    const receipt = join(root, 'receipt');
    for (const selection of ['default', 'absolute', 'relative', 'cargo-config']) {
      const env = {
        ...process.env,
        PATH: `${bin}:${process.env.PATH}`,
        SELECTED_TARGET: join(
          root,
          selection === 'default' ? 'target' : `${selection} fresh target`,
        ),
        REAL_CARGO: cargo,
        BINDGEN_RECEIPT: receipt,
      };
      delete env.CARGO_TARGET_DIR;
      if (selection === 'absolute') env.CARGO_TARGET_DIR = env.SELECTED_TARGET;
      if (selection === 'relative') env.CARGO_TARGET_DIR = `../../${selection} fresh target`;
      writeFileSync(
        join(root, '.cargo/config.toml'),
        selection === 'cargo-config' ? '[build]\ntarget-dir = "cargo-config fresh target"\n' : '',
      );
      const result = spawnSync(command, { cwd, env, shell: true, encoding: 'utf8' });
      assert.equal(result.status, 0, result.stderr);
      assert.equal(readFileSync(receipt, 'utf8'), 'fresh selected artifact', selection);
      rmSync(receipt);
      const failed = spawnSync(command, {
        cwd,
        env: { ...env, FAIL_BUILD: '1' },
        shell: true,
        encoding: 'utf8',
      });
      assert.notEqual(failed.status, 0);
      assert.throws(() => readFileSync(receipt), { code: 'ENOENT' });
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
