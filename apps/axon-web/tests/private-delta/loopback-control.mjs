#!/usr/bin/env node
// Adapter for hosted-validation.mjs only. Reads the existing MinIO fixture's observations.
import { readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const command = JSON.parse(readFileSync(0, 'utf8'));
const path = (file) => join(process.env.AXON_LOOPBACK_CONTROL_DIR, file);
if (command.action === 'capabilities') {
  console.log(JSON.stringify({ renewal: true }));
} else if (command.action === 'arm') {
  writeFileSync(path('phase'), command.phase);
} else {
  const ops = JSON.parse(readFileSync(path('operations.json'), 'utf8')).filter((r) =>
    command.requestIds.includes(r.requestId),
  );
  writeFileSync(path('phase'), 'ordinary');
  const upstream = ops.flatMap((r) => r.storageRequests ?? []);
  console.log(
    JSON.stringify({
      requestIds: [...new Set(ops.map((r) => r.requestId))],
      operations: ops,
      layers: {
        broker: {
          requests: ops.length,
          requestBodyBytes: ops.reduce((a, r) => a + r.requestBytes, 0),
          responseBodyBytes: ops.reduce((a, r) => a + r.bodyBytes, 0),
        },
        storage: {
          requests: upstream.length,
          requestBodyBytes: 0,
          responseBodyBytes: upstream.reduce((a, r) => a + r.bodyBytes, 0),
        },
      },
    }),
  );
}
