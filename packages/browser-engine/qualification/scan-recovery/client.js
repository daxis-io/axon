import { createAxonBrowserClient } from '/sdk/index.js';

const manifest = await (await fetch('/sdk/asset-manifest.json')).json();
const workerUrl = new URL('/sdk/' + manifest.assets.coordinator.path, location.href);
const events = [];
const coordinators = [];
const client = createAxonBrowserClient({
  worker: () => {
    const worker = new Worker(workerUrl, { type: 'module' });
    coordinators.push(worker);
    return worker;
  },
  onEvent(event) {
    if ('arrow_ipc_chunk' in event) {
      const { bytes, ...metadata } = event.arrow_ipc_chunk;
      events.push({ arrow_ipc_chunk: { ...metadata, bytes: bytes.byteLength } });
    } else events.push(event);
  },
});

window.proof = {
  open: (descriptor) => client.openDeltaTable('fixture', descriptor, { requestId: 'open' }),
  async query({ request, id }) {
    try {
      const { request_id, result, response, rowLimit, fallbackReason } = await client.query(
        'fixture',
        request,
        { requestId: id },
      );
      return {
        request_id,
        response,
        rowLimit,
        fallbackReason: fallbackReason ?? null,
        ipc: {
          format: result.format,
          byteLength: result.byte_length,
          bytes: Array.from(result.bytes),
        },
      };
    } catch (error) {
      return {
        error: {
          name: error.name,
          message: error.message,
          requestId: error.requestId,
          queryError: error.queryError,
        },
      };
    }
  },
  cancel: () => client.cancelQuery('scan', { requestId: 'cancel-scan' }),
  observe: () => ({ events, coordinators: coordinators.length }),
};
