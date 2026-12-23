import { spawnSync } from 'node:child_process';

/** Runs a command that must exit with one status. A report it left behind does not excuse another end. */
export function runForced(command, args, options, expectedStatus) {
  const result = spawnSync(command, args, { encoding: 'utf8', ...options });
  const { error, signal, status, stdout, stderr } = result;
  const problem = error
    ? `could not run to its end: ${error.code}`
    : signal
      ? `was ended by ${signal}`
      : status !== expectedStatus && `exited with ${status}, not ${expectedStatus}`;
  if (problem) throw new Error(`The forced run ${problem}\n${stdout ?? ''}\n${stderr ?? ''}`);
  return result;
}
