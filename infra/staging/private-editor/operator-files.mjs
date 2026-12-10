// Owner-only secret files outside the repository. Nothing here prints a secret value.
import { createHash } from 'node:crypto';
import {
  closeSync,
  constants,
  fstatSync,
  openSync,
  readFileSync,
  renameSync,
  writeFileSync,
} from 'node:fs';
import { homedir } from 'node:os';
import { join, resolve } from 'node:path';
import assert from 'node:assert/strict';

export const DEFAULT_OPERATOR_DIR = join(homedir(), '.config/axon/private-editor-staging');

export function readPrivate(path, maxBytes = 32768) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = fstatSync(fd);
    assert(
      stat.isFile() &&
        stat.uid === process.getuid() &&
        (stat.mode & 0o077) === 0 &&
        stat.size <= maxBytes,
      'expected a private owner-only regular file: ' + path,
    );
    return JSON.parse(readFileSync(fd, 'utf8'));
  } finally {
    closeSync(fd);
  }
}

// Atomic replace with a 0600 file created exclusively beside the target.
export function writePrivate(path, value) {
  const temp = path + '.' + process.pid + '.tmp';
  writeFileSync(temp, JSON.stringify(value, null, 2) + '\n', { mode: 0o600, flag: 'wx' });
  renameSync(temp, path);
}

export function readOperator(dir = DEFAULT_OPERATOR_DIR) {
  const operator = readPrivate(join(resolve(dir), 'operator.json'));
  assert(operator.schema === 'axon.private-editor-staging-operator.v1');
  assert(
    /^[\w-]{43}$/.test(operator.operatorKey) && /^[A-Za-z0-9]{32}$/.test(operator.bypassSecret),
  );
  // The origin is never taken from this file; credential-bearing commands use binding.mjs.
  const { origin: _ignored, ...rest } = operator;
  return {
    ...rest,
    dir: resolve(dir),
    operatorKeySha256: createHash('sha256').update(operator.operatorKey).digest('hex'),
  };
}

// Same shape the #178 runner reads: {"origin", "deploymentId", "cookies": [{"name", "value"}]}.
// Both the origin and the deployment must match the verified binding.
export function readCookieFile(path, binding) {
  const file = readPrivate(path);
  assert(file.origin === binding.origin, 'cookie file belongs to another origin');
  assert(file.deploymentId === binding.deployment.id, 'cookie file belongs to another deployment');
  assert(Array.isArray(file.cookies) && file.cookies.length > 0);
  return file.cookies.map(({ name, value }) => name + '=' + value).join('; ');
}
