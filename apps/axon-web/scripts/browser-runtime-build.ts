import { createHash } from 'node:crypto';
import { mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { brotliDecompressSync } from 'node:zlib';
import { connectorFeaturesFromEnv } from '../src/services/connector-features.ts';
import { FACADE_GLUE, FACADE_MODULE, FACADE_MODULE_SHA256 } from '../src/services/facade-assets.ts';
import { FACADE_GLUE_SHA256, FACADE_WASM_BROTLI_SHA256 } from './facade-assets.ts';

export type BrowserRuntimeBuildManifest = {
  schema_version: 1;
  tier: 'external-memory';
  browser_external_memory: true;
  source_commit: string | null;
  source_dirty: boolean;
};

type SourceProvenance = { sourceCommit: string | null; sourceDirty: boolean };

export function browserRuntimeBuildManifest(
  provenance: SourceProvenance = resolvedSourceProvenance(),
): BrowserRuntimeBuildManifest {
  return {
    schema_version: 1,
    tier: 'external-memory',
    browser_external_memory: true,
    source_commit: provenance.sourceCommit,
    source_dirty: provenance.sourceDirty,
  };
}

export function verifyBrowserRuntimeBuildManifest(
  value: unknown,
): asserts value is BrowserRuntimeBuildManifest {
  const expected = browserRuntimeBuildManifest();
  if (
    typeof value !== 'object' ||
    value === null ||
    !('schema_version' in value) ||
    value.schema_version !== expected.schema_version ||
    !('tier' in value) ||
    value.tier !== expected.tier ||
    !('browser_external_memory' in value) ||
    value.browser_external_memory !== expected.browser_external_memory ||
    !('source_commit' in value) ||
    (value.source_commit !== null &&
      (typeof value.source_commit !== 'string' || !/^[0-9a-f]{40}$/.test(value.source_commit))) ||
    !('source_dirty' in value) ||
    typeof value.source_dirty !== 'boolean'
  ) {
    throw new Error('browser runtime build manifest did not match the spill-capable artifact');
  }
}

export function verifyQualificationRuntimeBuildManifest(
  value: unknown,
  expectedCommit: string,
): asserts value is BrowserRuntimeBuildManifest {
  verifyBrowserRuntimeBuildManifest(value);
  const manifest = value as BrowserRuntimeBuildManifest;
  if (manifest.source_commit !== expectedCommit) {
    throw new Error(
      'browser runtime build commit did not match the requested qualification commit',
    );
  }
  if (manifest.source_dirty) {
    throw new Error('browser runtime build was dirty and cannot produce qualification evidence');
  }
}

function resolvedSourceProvenance(): SourceProvenance {
  const resolvedCommit = process.env.AXON_RUNTIME_BUILD_RESOLVED_COMMIT;
  const resolvedDirty = process.env.AXON_RUNTIME_BUILD_RESOLVED_DIRTY;
  if (resolvedCommit !== undefined || resolvedDirty !== undefined) {
    return {
      sourceCommit: resolvedCommit && /^[0-9a-f]{40}$/.test(resolvedCommit) ? resolvedCommit : null,
      sourceDirty: resolvedDirty !== 'false',
    };
  }
  return gitSourceProvenance();
}

function gitSourceProvenance(): SourceProvenance {
  const commit = git(['rev-parse', 'HEAD']);
  const status = git(['status', '--porcelain', '--untracked-files=all']);
  return {
    sourceCommit: commit && /^[0-9a-f]{40}$/.test(commit) ? commit : null,
    sourceDirty: status === null || status.length > 0,
  };
}

function git(args: string[]): string | null {
  const result = spawnSync('git', args, { encoding: 'utf8' });
  if (result.status !== 0 || result.error) return null;
  return result.stdout.trim();
}

function buildEnvironment(requireClean = false): NodeJS.ProcessEnv {
  const provenance = requireClean ? gitSourceProvenance() : resolvedSourceProvenance();
  const expectedCommit = process.env.AXON_RUNTIME_BUILD_SOURCE_COMMIT;
  if (requireClean && !/^[0-9a-f]{40}$/.test(expectedCommit ?? '')) {
    throw new Error('Axon candidate build requires AXON_RUNTIME_BUILD_SOURCE_COMMIT');
  }
  if (expectedCommit && provenance.sourceCommit !== expectedCommit) {
    throw new Error('resolved Axon source commit did not match AXON_RUNTIME_BUILD_SOURCE_COMMIT');
  }
  if (
    (requireClean || process.env.AXON_RUNTIME_BUILD_REQUIRE_CLEAN === '1') &&
    provenance.sourceDirty
  ) {
    throw new Error('Axon qualification build requires a clean source checkout');
  }
  return {
    ...process.env,
    AXON_RUNTIME_BUILD_RESOLVED_COMMIT: provenance.sourceCommit ?? '',
    AXON_RUNTIME_BUILD_RESOLVED_DIRTY: String(provenance.sourceDirty),
  };
}

function runBuild(): void {
  const environment = buildEnvironment();
  run('npm', ['run', 'build:fixture'], environment);
  run('npm', ['run', 'build:wasm'], environment);
  run('npm', ['exec', '--', 'tsc', '--noEmit'], environment);
  run('npm', ['exec', '--', 'vite', 'build'], environment);
  run('bash', ['scripts/verify-build-output.sh', 'dist'], environment);
}

function runCandidateBuild(directory: string): void {
  const environment = buildEnvironment(true);
  const commit = environment.AXON_RUNTIME_BUILD_SOURCE_COMMIT!;
  const rawOrigin = environment.VITE_AXON_TURNTABLE_PREVIEW_ORIGIN;
  const { turntablePreviewOrigin: origin } = connectorFeaturesFromEnv(environment);
  const systemFonts = environment.AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS === '1';
  if (rawOrigin && !origin) {
    throw new Error('VITE_AXON_TURNTABLE_PREVIEW_ORIGIN must be an exact HTTPS origin');
  }
  if (systemFonts && !origin) {
    throw new Error('AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS requires a Turntable Preview origin');
  }
  if (rawOrigin === '') delete environment.VITE_AXON_TURNTABLE_PREVIEW_ORIGIN;
  verifyBuildOutput('dist', commit);
  if (readdirSync('dist/assets').some((file) => file.startsWith('delta-facade-'))) {
    throw new Error('The default dist must not contain a private Delta facade');
  }
  // Keep the evidence out of the directory the protected host will serve.
  const staticDir = origin ? resolve(directory, 'static') : directory;
  if (origin) mkdirSync(directory);
  run('npm', ['exec', '--', 'vite', 'build', '--outDir', staticDir], environment);
  run('bash', ['scripts/verify-build-output.sh', staticDir], environment);
  verifyBuildOutput(staticDir, commit);
  const facade = verifyStagedFacade(staticDir);
  if (origin) attestTurntableCandidate(directory, staticDir, commit, origin, facade, environment);
}

const sha256 = (bytes: Buffer) => createHash('sha256').update(bytes).digest('hex');

function verifyStagedFacade(staticDir: string) {
  const glue_path = FACADE_GLUE.slice(1);
  const wasm_brotli_path = FACADE_MODULE.slice(1);
  const glue_sha256 = sha256(readFileSync(resolve(staticDir, glue_path)));
  if (glue_sha256 !== FACADE_GLUE_SHA256) {
    throw new Error('Staged private facade glue digest does not match the package pin');
  }
  const wire = readFileSync(resolve(staticDir, wasm_brotli_path));
  const wasm_brotli_sha256 = sha256(wire);
  if (wasm_brotli_sha256 !== FACADE_WASM_BROTLI_SHA256) {
    throw new Error('Staged private facade Brotli WASM digest does not match the package pin');
  }
  const wasm_decoded_sha256 = sha256(brotliDecompressSync(wire));
  if (wasm_decoded_sha256 !== FACADE_MODULE_SHA256) {
    throw new Error('Staged private facade decoded WASM digest does not match the package pin');
  }
  return { glue_path, glue_sha256, wasm_brotli_path, wasm_brotli_sha256, wasm_decoded_sha256 };
}

function attestTurntableCandidate(
  directory: string,
  staticDir: string,
  commit: string,
  origin: string,
  facade: ReturnType<typeof verifyStagedFacade>,
  environment: NodeJS.ProcessEnv,
): void {
  const entries = readdirSync(staticDir, { recursive: true, withFileTypes: true });
  if (!entries.every((entry) => entry.isFile() || entry.isDirectory())) {
    throw new Error('Unexpected non-file entry in the Turntable candidate');
  }
  const files = entries
    .filter((entry) => entry.isFile())
    .map((entry) => relative(staticDir, resolve(entry.parentPath, entry.name)))
    .sort();
  const systemFonts = environment.AXON_TURNTABLE_BENCHMARK_SYSTEM_FONTS === '1';
  if (systemFonts) {
    for (const file of files.filter((file) => file.endsWith('.html'))) {
      const path = resolve(staticDir, file);
      const html = readFileSync(path, 'utf8');
      const stripped = html.replace(
        /^[ \t]*<link\b[^>]*\bhref="https:\/\/fonts\.(?:googleapis|gstatic)\.com(?:\/[^"]*)?"[^>]*>[ \t]*\r?\n/gm,
        '',
      );
      if (/fonts\.(?:googleapis|gstatic)\.com/i.test(stripped)) {
        throw new Error(`Turntable benchmark has an external Google Fonts reference in ${file}`);
      }
      if (stripped !== html) writeFileSync(path, stripped);
    }
  }
  const index = readFileSync(resolve(staticDir, 'index.html'), 'utf8').replace(
    /<!--[\s\S]*?-->/g,
    '',
  );
  // Match the single Vite module entry emitted for the editor.
  const entriesInHtml = [
    ...index.matchAll(/<script type="module" crossorigin src="\/(assets\/[\w-]+\.js)"><\/script>/g),
  ];
  const appEntry = entriesInHtml[0]?.[1];
  if (entriesInHtml.length !== 1 || !files.includes(appEntry)) {
    throw new Error('Turntable candidate index.html must reference one built Vite module entry');
  }
  const originBinding = `VITE_AXON_TURNTABLE_PREVIEW_ORIGIN:${JSON.stringify(origin)}`;
  const app = readFileSync(resolve(staticDir, appEntry), 'utf8');
  if (!app.includes(originBinding)) {
    throw new Error('Turntable candidate app entry did not embed the requested origin');
  }
  const workers = [
    ...app.matchAll(
      /new Worker\(new URL\("\/(assets\/brokered-delta-worker-[\w-]+\.js)",import\.meta\.url\)/g,
    ),
  ];
  const worker = workers[0]?.[1];
  if (
    workers.length !== 1 ||
    !files.includes(worker) ||
    !readFileSync(resolve(staticDir, worker), 'utf8').includes(originBinding)
  ) {
    throw new Error(
      'Turntable candidate app must reference a built private worker with the requested origin',
    );
  }
  const wasm = files.filter((file) => file.endsWith('.wasm'));
  const hashFile = (file: string) => sha256(readFileSync(file));
  const manifest = Object.fromEntries(
    files.map((file) => [file, hashFile(resolve(staticDir, file))]),
  );
  if (wasm.length !== 1 || manifest[wasm[0]] !== hashFile(resolve('dist', wasm[0]))) {
    throw new Error('Turntable candidate must reuse the default build WASM');
  }

  const compressed = resolve(directory, 'engine.wasm.br');
  const attestation = resolve(directory, 'engine-wasm-stack-attestation.json');
  run('brotli', ['-q', '11', '-o', compressed, resolve(staticDir, wasm[0])], environment);
  run(
    'bash',
    [
      '../../tests/conformance/generate_wasm_stack_attestation.sh',
      '--output',
      attestation,
      '--axon-commit',
      commit,
      '--stack-lock',
      '../../wasm-stack.lock.toml',
      '--cargo-lock',
      '../../Cargo.lock',
      '--wasm',
      resolve(staticDir, wasm[0]),
      '--compressed-asset',
      compressed,
    ],
    environment,
  );
  const inventory = resolve(directory, 'bundle-manifest.json');
  writeFileSync(inventory, `${JSON.stringify(manifest, null, 2)}\n`);
  writeFileSync(
    resolve(directory, 'candidate.json'),
    `${JSON.stringify(
      {
        schema: 'axon.turntable-staging-candidate.v2',
        axon_commit: commit,
        app_version: JSON.parse(readFileSync('package.json', 'utf8')).version,
        turntable_origin: origin,
        ...(systemFonts ? { editor_font_policy: 'system-fallback' } : {}),
        app_entry_path: appEntry,
        worker_path: worker,
        engine_wasm_path: wasm[0],
        engine_wasm_attestation_sha256: hashFile(attestation),
        private_facade: facade,
        bundle_manifest_sha256: hashFile(inventory),
      },
      null,
      2,
    )}\n`,
  );
}

export function verifyBuildOutput(directory: string, expectedCommit?: string): void {
  let value: unknown;
  try {
    value = JSON.parse(readFileSync(resolve(directory, 'axon-runtime-build.json'), 'utf8'));
  } catch (error) {
    throw new Error(`browser runtime build manifest could not be read from '${directory}'`, {
      cause: error,
    });
  }
  if (expectedCommit === undefined) {
    verifyBrowserRuntimeBuildManifest(value);
  } else {
    verifyQualificationRuntimeBuildManifest(value, expectedCommit);
  }
}

function run(command: string, args: string[], environment: NodeJS.ProcessEnv): void {
  const result = spawnSync(command, args, { env: environment, stdio: 'inherit' });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    throw new Error(`${command} ${args.join(' ')} exited with status ${String(result.status)}`);
  }
}

function main(): void {
  const action = process.argv[2];
  if (action === 'build') {
    if (process.argv.length !== 3) {
      throw new TypeError('usage: browser-runtime-build.ts build');
    }
    runBuild();
    return;
  }
  if (action === 'verify') {
    // An expected commit additionally requires a clean build of exactly that commit.
    const [directory, expectedCommit] = process.argv.slice(3);
    if (!directory || process.argv.length > 5) {
      throw new TypeError('usage: browser-runtime-build.ts verify <directory> [expected-commit]');
    }
    verifyBuildOutput(directory, expectedCommit);
    return;
  }
  if (action === 'build-candidate' && process.argv.length === 4) {
    runCandidateBuild(process.argv[3]);
    return;
  }
  throw new TypeError(
    'usage: browser-runtime-build.ts <build|build-candidate|verify> [directory] [expected-commit]',
  );
}

if (process.argv[1] && fileURLToPath(import.meta.url) === resolve(process.argv[1])) {
  try {
    main();
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
