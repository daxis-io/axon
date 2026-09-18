import { execFileSync } from 'node:child_process';
import { join } from 'node:path';

// Cargo resolves environment and .cargo/config target directories, including relative paths.
const { target_directory: target } = JSON.parse(
  execFileSync('cargo', ['metadata', '--format-version', '1', '--no-deps', '--locked'], {
    encoding: 'utf8',
    stdio: ['inherit', 'pipe', 'inherit'],
  }),
);
execFileSync(
  'cargo',
  [
    'build',
    '-p',
    'axon-web-wasm',
    '--target',
    'wasm32-unknown-unknown',
    '--release',
    '--locked',
    '--target-dir',
    target,
  ],
  { stdio: 'inherit' },
);
execFileSync(
  'wasm-bindgen',
  [
    join(target, 'wasm32-unknown-unknown', 'release', 'axon_web_wasm.wasm'),
    '--target',
    'web',
    '--out-dir',
    'src/wasm',
    '--typescript',
  ],
  { stdio: 'inherit' },
);
