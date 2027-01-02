// Scans a browser package's dependency graph and its built WASM for denied dependencies and
// secret-like markers. Run it from the repository root through
// verify_browser_dependency_guardrails.sh:
//
//   [artifact.wasm]
//       Scan one WASM file. Defaults to the legacy browser-engine-worker; set
//       AXON_BROWSER_DEPENDENCY_PACKAGE for another package.
//   --shipped <static-dir | package.tgz>...
//       Scan axon-web-wasm as shipped. Each target must hold exactly one engine WASM file, and
//       every copy must be byte-identical, so the bytes are scanned once.
//
// Any error throws, which fails the check. Empty AXON_BROWSER_* overrides mean the defaults.

import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { gunzipSync } from 'node:zlib';

const DENIED_CRATES =
  'aws-config|aws-credential-types|aws-sdk-[\\w-]*|aws-smithy-[\\w-]*|azure_core|azure_identity|azure_storage|gcp_auth|google-cloud-[\\w-]*|jsonwebtoken|opendal|yup-oauth2';
// Packages that need a native C compiler or library. Any -sys package counts unless it is listed here
// as pure Rust: js-sys and web-sys bind browser APIs, and linux-raw-sys holds kernel constants for a
// build tool on Linux hosts. `cc` is allowed: psm and stacker depend on it but compile nothing for wasm32.
const NATIVE_CRATES =
  '(?!(?:js|web|linux-raw)-sys$)[\\w-]+-sys|bindgen|cmake|native-tls|pkg-config|ring|vcpkg';
const DENIED_BROWSER_PACKAGES =
  /@aws-sdk\/|aws-sdk|google-auth-library|@google-cloud\/storage|azure-identity|@azure\/storage-blob|opendal/;
const SECRET_MARKERS =
  /GOOGLE_APPLICATION_CREDENTIALS|AWS_ACCESS_KEY_ID|AWS_SECRET_ACCESS_KEY|AZURE_STORAGE_KEY|AZURE_CLIENT_SECRET|client_secret|refresh_token|service_account|private_key|client_email/g;
// Rust panic locations and module paths name the crate that was compiled in:
// `/opendal-0.50.0/src/lib.rs`, `/checkouts/opendal-<16 hex digits>/`, `opendal::`.
const DENIED_CRATE_TRACES = new RegExp(
  `/(?:${DENIED_CRATES})-(?:\\d+\\.|[0-9a-f]{16}/)|(?<!\\w)(?:${DENIED_CRATES.replace(/(\w)-(?=\w|\[)/g, '$1_')})::`,
  'g',
);
const SHIPPED_PACKAGE = 'axon-web-wasm';
// The graph is resolved with default features, so the shipping build must use them too.
const SHIPPING_BUILD = `cargo build -p ${SHIPPED_PACKAGE} --target wasm32-unknown-unknown --release --locked && wasm-bindgen `;
// The engine's location in a Vite build, and in the package that pack.mjs writes.
const BUILT_ENGINE = /(?:^|\/)assets\/axon_web_wasm_bg-[\w-]+\.wasm$/;
const PACKED_ENGINE = /^package\/assets\/axon_web_wasm_bg-[\w-]+\.wasm$/;

function fail(message) {
  throw new Error(message);
}

function rejectMatches(message, matches) {
  if (matches.length > 0) fail([message, ...matches.slice(0, 20)].join('\n'));
}

function scanGraph(packageName, treeFile) {
  const tree = treeFile
    ? readFileSync(treeFile, 'utf8')
    : execFileSync(
        'cargo',
        // The default edges include build dependencies, which cargo resolves for the host.
        ['tree', '-p', packageName, '--target', 'wasm32-unknown-unknown', '--locked', '--prefix', 'none', '--color', 'never'],
        { encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, stdio: ['ignore', 'pipe', 'inherit'] },
      );
  if (!tree.endsWith('\n')) fail('browser dependency guardrails failed: empty or truncated dependency graph');
  const packages = tree
    .slice(0, -1)
    .split('\n')
    .map((line) => {
      const record = /^([\w-]+) (v\d+\.\d+\.\d+(?:-[\dA-Za-z.-]+)?(?:\+[\dA-Za-z.-]+)?)(?: \([^()]+\))*$/.exec(line);
      if (!record) fail(`browser dependency guardrails failed: malformed dependency record ${JSON.stringify(line)}`);
      return { name: record[1], id: `${record[1]} ${record[2]}` };
    });
  if (packages[0].name !== packageName) {
    fail(`browser dependency guardrails failed: dependency graph root is ${packages[0].name}, not ${packageName}`);
  }
  const reject = (message, crates) => {
    const denied = new RegExp(`^(?:${crates})$`);
    rejectMatches(message, packages.filter(({ name }) => denied.test(name)).map(({ id }) => id));
  };
  reject('browser dependency guardrails failed: denylisted dependency detected', DENIED_CRATES);
  if (packageName === SHIPPED_PACKAGE) {
    reject('browser dependency guardrails failed: native dependency detected', NATIVE_CRATES);
  }
  const count = new Set(packages.map(({ id }) => id)).size;
  console.log(`browser dependency guardrails: ${packageName} graph has ${count} packages, none denied`);
}

function scanBrowserPackages(files) {
  rejectMatches(
    'browser dependency guardrails failed: denylisted browser package detected',
    files.flatMap((file) =>
      readFileSync(file, 'utf8')
        .split('\n')
        .flatMap((line, index) => (DENIED_BROWSER_PACKAGES.test(line) ? [`${file}:${index + 1}:${line}`] : [])),
    ),
  );
}

// Lists a directory's files. Links are refused, since they could hide or swap the served bytes.
function listFiles(directory, prefix = '') {
  return readdirSync(join(directory, prefix), { withFileTypes: true }).flatMap((entry) => {
    const path = prefix + entry.name;
    if (entry.isDirectory()) return listFiles(directory, `${path}/`);
    if (!entry.isFile()) fail(`browser bundle guardrails failed: ${path} in ${directory} is not a regular file`);
    return [path];
  });
}

// Reads the plain ustar archives that npm writes. Parsing them here avoids the differences between
// GNU tar and bsdtar; links, extended headers and other formats are refused.
function readTarball(path) {
  const bytes = gunzipSync(readFileSync(path));
  const bad = (reason) => fail(`browser bundle guardrails failed: ${path} ${reason}`);
  const files = [];
  let offset = 0;
  while (offset + 512 <= bytes.length) {
    const header = bytes.subarray(offset, offset + 512);
    if (header.every((byte) => byte === 0)) {
      if (!bytes.subarray(offset).every((byte) => byte === 0)) bad('has data after the end of the archive');
      return files;
    }
    const text = (start, length) => header.toString('latin1', start, start + length).replace(/\0.*$/s, '');
    const octal = (start, length) => {
      const digits = /^ *([0-7]+) *$/.exec(text(start, length));
      return digits ? parseInt(digits[1], 8) : bad('has a malformed header');
    };
    const sum = header.reduce((total, byte, index) => total + (index >= 148 && index < 156 ? 32 : byte), 0);
    if (header.toString('latin1', 257, 263) !== 'ustar\0' || octal(148, 8) !== sum) bad('is not a valid ustar archive');
    const name = (text(345, 155) ? `${text(345, 155)}/` : '') + text(0, 100);
    const type = header[156];
    const size = octal(124, 12);
    const start = offset + 512;
    if (start + size > bytes.length) bad('is truncated');
    if (type === 0 || type === 0x30) files.push({ name, bytes: bytes.subarray(start, start + size) });
    else if (type !== 0x35) bad(`member ${name} is not a regular file or directory`);
    offset = start + Math.ceil(size / 512) * 512;
  }
  return bad('is truncated');
}

function readShippedWasm(target) {
  const packed = !statSync(target).isDirectory();
  const files = packed
    ? readTarball(target).filter(({ name }) => /\.wasm/i.test(name))
    : listFiles(target)
        .filter((name) => /\.wasm$/i.test(name))
        .map((name) => ({ name }));
  if (files.length !== 1) {
    fail(`browser bundle guardrails failed: expected exactly one WASM file in ${target}, found ${files.length}`);
  }
  const [{ name, bytes }] = files;
  if (!(packed ? PACKED_ENGINE : BUILT_ENGINE).test(name)) {
    fail(`browser bundle guardrails failed: unexpected WASM location ${name} in ${target}`);
  }
  return packed
    ? { label: `${target}:${name}`, bytes }
    : { label: join(target, name), bytes: readFileSync(join(target, name)) };
}

// Checks the whole module, not only its header, and prints the identity of the scanned bytes.
function identifyWasm({ label, bytes }) {
  if (!WebAssembly.validate(bytes)) fail(`browser bundle guardrails failed: ${label} is not a valid WebAssembly module`);
  const digest = createHash('sha256').update(bytes).digest('hex');
  console.log(`browser bundle guardrails: ${label} bytes=${bytes.length} sha256=${digest}`);
}

function scanWasm(bytes) {
  const text = bytes.toString('latin1');
  const find = (pattern) => Array.from(text.matchAll(pattern), (match) => `${match.index}:${match[0]}`);
  rejectMatches('browser bundle guardrails failed: denylisted crate detected in artifact', find(DENIED_CRATE_TRACES));
  rejectMatches('browser bundle guardrails failed: secret-like marker detected in artifact', find(SECRET_MARKERS));
}

function main(args) {
  const { AXON_BROWSER_DEPENDENCY_PACKAGE, AXON_BROWSER_WORKER_TREE_FILE, AXON_BROWSER_PACKAGE_FILES } = process.env;
  const packageFiles = ['apps/axon-web/package.json', 'apps/axon-web/package-lock.json'];
  let wasm;
  if (args[0] === '--shipped') {
    const targets = args.slice(1);
    if (targets.length === 0) fail('usage: --shipped <static-dir | package.tgz>...');
    if (AXON_BROWSER_DEPENDENCY_PACKAGE || AXON_BROWSER_WORKER_TREE_FILE || AXON_BROWSER_PACKAGE_FILES) {
      fail('browser guardrails failed: --shipped does not accept AXON_BROWSER_* overrides');
    }
    if (!JSON.parse(readFileSync(packageFiles[0], 'utf8')).scripts['build:wasm'].startsWith(SHIPPING_BUILD)) {
      fail('browser dependency guardrails failed: build:wasm no longer matches the dependency graph this check resolves');
    }
    scanGraph(SHIPPED_PACKAGE);
    scanBrowserPackages(packageFiles);
    for (const target of targets) {
      const copy = readShippedWasm(target);
      identifyWasm(copy);
      wasm ??= copy;
      if (!wasm.bytes.equals(copy.bytes)) fail(`browser bundle guardrails failed: ${copy.label} differs from ${wasm.label}`);
    }
    console.log(`browser bundle guardrails: ${targets.length} shipped target(s) hold identical WASM bytes`);
  } else {
    if (args.length > 1) fail('usage: [artifact.wasm]');
    scanGraph(AXON_BROWSER_DEPENDENCY_PACKAGE || 'browser-engine-worker', AXON_BROWSER_WORKER_TREE_FILE);
    scanBrowserPackages(AXON_BROWSER_PACKAGE_FILES?.trim() ? AXON_BROWSER_PACKAGE_FILES.trim().split(/\s+/) : packageFiles);
    const label = args[0] || 'target/wasm32-unknown-unknown/release/browser_engine_worker.wasm';
    wasm = { label, bytes: readFileSync(label) };
    identifyWasm(wasm);
  }
  scanWasm(wasm.bytes);
  console.log('browser dependency and bundle guardrails passed');
}

try {
  main(process.argv.slice(2));
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
}
