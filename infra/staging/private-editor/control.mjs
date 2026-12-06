#!/usr/bin/env node
// AXON_PRIVATE_CONTROL adapter for the #178 hosted runner (capabilities, arm, collect).
//
// Reads one JSON command on stdin. Before sending any secret it re-verifies the binding
// (binding.json under AXON_STAGING_OPERATOR_DIR) against the Vercel API, and requires the command
// origin and the session file (AXON_PRIVATE_SESSION_FILE) to belong to that same deployment.
// Controls act only on that session. Evidence comes from the broker's own per-session records.
import { readFileSync } from 'node:fs';
import assert from 'node:assert/strict';
import { DEFAULT_OPERATOR_DIR, readCookieFile, readOperator } from './operator-files.mjs';
import { readBinding } from './binding.mjs';

export const FULL_NAME = 'axon_staging.analytics.orders';

// Renewal phases are judged on their operations, so evidence with an operation of unknown outcome
// cannot be used for them. Other phases still report operations; their layers are already omitted
// by the broker whenever anything is unaccounted for.
export function evidencePolicy(command, evidence) {
  const c = evidence.completeness;
  assert(c && Number.isSafeInteger(c.unknownOutcome) && Number.isSafeInteger(c.storageUnknown));
  if (['approved', 'denied'].includes(command.phase) && c.unknownOutcome > 0)
    throw new Error('incomplete broker evidence for a renewal phase');
  return evidence;
}

async function main() {
  const command = JSON.parse(readFileSync(0, 'utf8'));
  assert(command.fullName === FULL_NAME, 'unknown staging table');
  if (command.action === 'capabilities') {
    console.log(JSON.stringify({ renewal: true }));
    return;
  }
  const dir = process.env.AXON_STAGING_OPERATOR_DIR ?? DEFAULT_OPERATOR_DIR;
  const binding = readBinding(dir);
  assert(command.origin === binding.origin, 'command origin is not the bound deployment');
  const operator = readOperator(dir);
  const session = readCookieFile(process.env.AXON_PRIVATE_SESSION_FILE, binding);
  const control = async (body) => {
    const res = await fetch(binding.origin + '/v1/staging-test/control', {
      method: 'POST',
      redirect: 'manual',
      headers: {
        'content-type': 'application/json',
        'x-vercel-protection-bypass': operator.bypassSecret,
        'x-axon-staging-operator': operator.operatorKey,
        cookie: session,
      },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(25_000),
    });
    if (res.status !== 200) throw new Error('staging control returned ' + res.status);
    return res.json();
  };
  if (command.action === 'arm') {
    assert(['approved', 'denied'].includes(command.phase) && command.snapshotVersion === 7);
    await control({ action: 'arm', phase: command.phase });
  } else if (command.action === 'collect') {
    const evidence = evidencePolicy(
      command,
      await control({ action: 'collect', requestIds: command.requestIds }),
    );
    // Operations carry no grant IDs, cookies or row data; paths are synthetic fixture keys.
    console.log(JSON.stringify(evidence));
  } else {
    throw new Error('unknown action');
  }
}

if (import.meta.url === `file://${process.argv[1]}`)
  main().catch((error) => {
    // Messages here are fixed strings or status codes; never request or response content.
    console.error(String(error?.message ?? 'control failed').slice(0, 200));
    process.exitCode = 1;
  });
