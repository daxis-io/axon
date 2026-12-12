import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

export function phaseCosts(ops, app, observation, dataFiles) {
  assert(ops.length > 0, 'missing broker measurements');
  assert(ops.some(({ action, status }) => action === 'list' && status === 200));
  const integer = (value) => Number.isSafeInteger(value) && value >= 0;
  const storage = [];
  for (const op of ops) {
    assert(integer(op.requestBytes) && integer(op.bodyBytes), 'missing broker body measurements');
    const reads = op.storageRequests ?? [];
    if (op.status === 206) {
      assert.equal(op.action, 'range');
      assert.equal(op.bodyBytes, op.end - op.start);
      assert.equal(reads.length, 1, 'missing or duplicated MinIO range');
      const [read] = reads;
      assert.equal(read.method, 'GET');
      assert.equal(read.status, 206);
      assert.equal(read.bodyBytes, op.bodyBytes, 'MinIO and broker range body lengths differ');
      assert(
        decodeURIComponent(read.encodedPath).endsWith('/orders/' + op.path),
        'MinIO and broker range keys differ',
      );
    } else if (op.status === 200 && op.action === 'list') {
      assert(
        reads.length > 0 &&
          reads.every((r) => r.method === 'GET' && r.status === 200 && r.bodyBytes > 0),
      );
    } else if (op.status === 200 && op.action === 'head') {
      assert.equal(reads.length, 1);
      assert(reads[0].method === 'HEAD' && reads[0].status === 200 && reads[0].bodyBytes === 0);
    } else {
      assert.equal(reads.length, 0, 'unexpected MinIO access');
    }
    storage.push(...reads);
  }
  assert(app.every((r) => integer(r.bytes) && ['GET', 'HEAD'].includes(r.method)));
  const sum = (items, key) => items.reduce((total, record) => total + record[key], 0);
  const data = ops.filter((r) => r.status === 206 && !r.path.startsWith('_delta_log/'));
  const columns = data.flatMap((r) => {
    const file = dataFiles.find((f) => f.path === r.path);
    assert(file && r.end <= file.bytes, 'range outside the generated data object');
    const bytes = Math.min(r.end, file.footerStart) - r.start;
    return bytes > 0 ? [{ path: r.path, bytes }] : [];
  });
  return {
    staticOrigin: {
      requests: app.length,
      requestBodyBytes: 0,
      responseBodyBytes: sum(app, 'bytes'),
    },
    broker: {
      requests: ops.length,
      requestBodyBytes: sum(ops, 'requestBytes'),
      responseBodyBytes: sum(ops, 'bodyBytes'),
    },
    minio: {
      requests: storage.length,
      requestBodyBytes: 0,
      responseBodyBytes: sum(storage, 'bodyBytes'),
    },
    dataRangeResponseBytes: sum(data, 'bodyBytes'),
    dataPaths: [...new Set(data.map((r) => r.path))].sort(),
    preFooterResponseBytes: sum(columns, 'bytes'),
    preFooterPaths: [...new Set(columns.map((r) => r.path))].sort(),
    workerToPage: observation?.ipc
      ? { resultMessages: 1, arrowBytes: observation.ipc.bytes }
      : observation?.ipcMessages === 0
        ? { resultMessages: 0, arrowBytes: 0 }
        : null,
  };
}

export function verifyFullScanCoverage(ops, fixture, observedBytes) {
  // The generated file starts with the four-byte PAR1 magic. Scan reads every byte
  // between it and the footer. Check each interval so a duplicate cannot hide a gap.
  const dataStart = 4;
  let expectedBytes = 0;
  for (const path of fixture.activeData['7']) {
    const file = fixture.data.find((f) => f.path === path);
    assert(file && file.footerStart > dataStart, 'missing generated Parquet layout for ' + path);
    expectedBytes += file.footerStart - dataStart;
    const ranges = ops
      .filter(
        (op) =>
          op.action === 'range' &&
          op.status === 206 &&
          op.path === path &&
          op.start < file.footerStart,
      )
      .sort((a, b) => a.start - b.start);
    let coveredTo = dataStart;
    for (const { start, end } of ranges) {
      assert.equal(start, coveredTo, 'gap or overlap in scan coverage for ' + path);
      coveredTo = Math.min(end, file.footerStart);
    }
    assert.equal(coveredTo, file.footerStart, 'incomplete scan coverage for ' + path);
  }
  assert.equal(
    observedBytes,
    expectedBytes,
    'full scan pre-footer bytes differ from fixture layout',
  );
}

export function processTreeRss(output, root) {
  const rows = output
    .trim()
    .split('\n')
    .map((line) => line.trim().split(/\s+/).map(Number));
  assert(
    rows.some(([pid]) => pid === root),
    'Chromium root missing from ps',
  );
  const descendants = new Set([root]);
  for (let size = 0; size < descendants.size; ) {
    size = descendants.size;
    for (const [pid, parent] of rows) {
      if (descendants.has(parent)) descendants.add(pid);
    }
  }
  let rssKiB = 0;
  for (const [pid, , rss] of rows) {
    if (descendants.has(pid)) {
      assert(Number.isSafeInteger(rss) && rss >= 0, 'invalid Chromium RSS');
      rssKiB += rss;
    }
  }
  assert(rssKiB > 0);
  return { processes: descendants.size, rssKiB };
}

export function sampleChromiumRss(pid, phase) {
  const intervalMs = 50;
  const clock = performance.now();
  const phases = {};
  const failures = [];
  let pending;
  async function sample() {
    const name = phase();
    const { stdout } = await promisify(execFile)('ps', ['-ax', '-o', 'pid=,ppid=,rss=']);
    if (phase() !== name) return;
    const at = Math.round(performance.now() - clock);
    const { processes, rssKiB } = processTreeRss(stdout, pid);
    const result = (phases[name] ??= { samples: 0, firstSampleMs: at, peakRssKiB: 0 });
    result.samples += 1;
    result.lastSampleMs = at;
    if (rssKiB > result.peakRssKiB) {
      result.peakRssKiB = rssKiB;
      result.processesAtPeak = processes;
    }
  }
  const tick = () => {
    pending ??= sample()
      .catch((e) => failures.push(e.message))
      .finally(() => {
        pending = undefined;
      });
  };
  tick();
  const timer = setInterval(tick, intervalMs);
  return async () => {
    clearInterval(timer);
    await pending;
    assert.deepEqual(failures, [], 'Chromium RSS sampling failed');
    return { metric: 'sum_ps_rss_KiB_Chromium_root_and_descendants', intervalMs, phases };
  };
}
