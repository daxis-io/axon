#!/usr/bin/env node
// AXON_PRIVATE_CONTROL adapter for the #178 hosted runner (capabilities, arm, collect).
//
// Reads one JSON command on stdin. Staging authority comes from owner-only files, never argv or
// stdout: AXON_STAGING_OPERATOR_DIR (default ~/.config/axon/private-editor-staging) for the
// operator key and deployment bypass, and AXON_PRIVATE_SESSION_FILE for the runner's session.
// Controls act only on that session. Evidence comes from the broker's own per-session records.
import { readFileSync } from 'node:fs';
import assert from 'node:assert/strict';
import { DEFAULT_OPERATOR_DIR, readCookieFile, readOperator } from './operator-files.mjs';

const command = JSON.parse(readFileSync(0, 'utf8'));
const operator = readOperator(process.env.AXON_STAGING_OPERATOR_DIR ?? DEFAULT_OPERATOR_DIR);
assert(command.origin === operator.origin, 'command origin is not the staging origin');
assert(command.fullName === 'axon_staging.analytics.orders', 'unknown staging table');

async function control(body) {
  const res = await fetch(operator.origin + '/v1/staging-test/control', {
    method: 'POST',
    redirect: 'manual',
    headers: {
      'content-type': 'application/json',
      'x-vercel-protection-bypass': operator.bypassSecret,
      'x-axon-staging-operator': operator.operatorKey,
      cookie: readCookieFile(process.env.AXON_PRIVATE_SESSION_FILE, operator.origin),
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(25_000),
  });
  if (res.status !== 200) throw new Error('staging control returned ' + res.status);
  return res.json();
}

if (command.action === 'capabilities') {
  console.log(JSON.stringify({ renewal: true }));
} else if (command.action === 'arm') {
  assert(['approved', 'denied'].includes(command.phase) && command.snapshotVersion === 7);
  await control({ action: 'arm', phase: command.phase });
} else if (command.action === 'collect') {
  const evidence = await control({ action: 'collect', requestIds: command.requestIds });
  // Broker operations carry no grant IDs, cookies or row data; paths are synthetic fixture keys.
  console.log(JSON.stringify(evidence));
} else {
  throw new Error('unknown action');
}
