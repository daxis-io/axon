import assert from 'node:assert/strict';
import test from 'node:test';
import { phaseCosts, processTreeRss } from './scale-costs.mjs';

test('phase costs bind the broker and MinIO range, and reject missing or drifted measurements', () => {
  const list = {
    action: 'list',
    status: 200,
    requestBytes: 10,
    bodyBytes: 25,
    storageRequests: [{ method: 'GET', status: 200, bodyBytes: 39 }],
  };
  const range = {
    action: 'range',
    status: 206,
    path: 'scale%part-00.parquet',
    start: 10,
    end: 62,
    requestBytes: 0,
    bodyBytes: 52,
    storageRequests: [
      {
        method: 'GET',
        status: 206,
        encodedPath: '/bucket/orders/scale%25part-00.parquet',
        bodyBytes: 52,
      },
    ],
  };
  const app = [{ method: 'GET', bytes: 100 }];
  const files = [{ path: range.path, bytes: 62, footerStart: 50 }];
  const costs = phaseCosts([list, range], app, { ipc: { bytes: 15 } }, files);
  assert.deepEqual(costs, {
    staticOrigin: { requests: 1, requestBodyBytes: 0, responseBodyBytes: 100 },
    broker: { requests: 2, requestBodyBytes: 10, responseBodyBytes: 77 },
    minio: { requests: 2, requestBodyBytes: 0, responseBodyBytes: 91 },
    dataRangeResponseBytes: 52,
    dataPaths: ['scale%part-00.parquet'],
    preFooterResponseBytes: 40,
    preFooterPaths: ['scale%part-00.parquet'],
    workerToPage: { resultMessages: 1, arrowBytes: 15 },
  });
  assert.throws(() => phaseCosts([list, { ...range, storageRequests: [] }], app), /MinIO range/);
  assert.throws(() => phaseCosts([list, { ...range, bodyBytes: 51 }], app));
  assert.throws(() => phaseCosts([list, range], [{ method: 'GET' }]));
});

test('RSS includes browser descendants and excludes unrelated processes', () => {
  const sample = ' 30 20 100\n 12 1 1000\n 20 10 200\n 10 1 800\n';
  assert.deepEqual(processTreeRss(sample, 10), { processes: 3, rssKiB: 1100 });
  assert.throws(() => processTreeRss(sample, 999), /Chromium root missing/);
});
