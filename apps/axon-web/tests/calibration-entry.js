import { createAxonBrowserClient } from '../src/axon-browser-sdk';
import init, { resolve_delta_snapshot_from_manifest } from '../src/wasm/axon_web_wasm.js';
import { calibrationOpenProof } from './calibration-open-proof';

let client;
let openProof;

window.__axonCalibration = {
  async run(role, tableUri, sql) {
    if (client || !['product-baseline', 'product-candidate'].includes(role))
      throw new Error('invalid or repeated calibration run');
    const worker = new Worker(new URL('../src/sandbox-query-worker.ts', import.meta.url), {
      type: 'module',
    });
    client = createAxonBrowserClient({
      worker: {
        addEventListener: worker.addEventListener.bind(worker),
        removeEventListener: worker.removeEventListener.bind(worker),
        terminate: worker.terminate.bind(worker),
        postMessage(message, transfer) {
          const proof = calibrationOpenProof(message);
          if (proof) openProof = proof;
          worker.postMessage(message, transfer ?? []);
        },
      },
    });
    let snapshot;
    if (role === 'product-baseline') {
      // Preserve the historical product's resolver; only the candidate uses Kernel selection.
      const response = await fetch(new URL('fixture-manifest.json', tableUri));
      if (!response.ok) throw new Error('fixture manifest unavailable');
      const manifest = await response.json();
      await init();
      const resolved = JSON.parse(
        await resolve_delta_snapshot_from_manifest(
          JSON.stringify({
            objects: manifest.objects.map((object) => ({
              relative_path: object.relative_path,
              url: new URL(object.relative_path, tableUri).href,
              size_bytes: object.size_bytes,
            })),
          }),
          tableUri,
          undefined,
        ),
      );
      snapshot = {
        ...resolved,
        active_files: resolved.active_files.map((file) => ({
          ...file,
          url: new URL(file.path.split('/').map(encodeURIComponent).join('/'), tableUri).href,
        })),
      };
    } else {
      snapshot = { table_uri: tableUri, snapshot_selection: 'latest' };
    }
    await client.openDeltaTable('orders', snapshot, { requestId: 'calibration-open' });
    const query = await client.query('orders', sql, { requestId: 'calibration-query' });
    const result = {
      preview: query.preview,
      response: {
        executed_on: query.response.executed_on,
        fallback_reason: query.response.fallback_reason,
      },
      open_proof: openProof,
    };
    openProof = undefined;
    return result;
  },
  close() {
    client?.terminate();
    client = undefined;
  },
};
