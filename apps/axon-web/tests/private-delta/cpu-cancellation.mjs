import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { expect } from '@playwright/test';
import { exerciseEditor } from './editor-flow.mjs';

const scan = 'deltalake_core::delta_datafusion::table_provider::next::DeltaScan';
const sessionProxy = 4; // BrowserAccessClass.SESSION_PROXY in the execution contract.
const workRows = 1_200_000;
const cancelAt = 24;
const terminalBoundMs = 1000;
const shutdownBoundMs = 2000;
const queryBoundMs = 30_000;
const reseeds = Math.ceil((workRows * 16) / (64 * 1024));
export const LATE_IPC = 'CPU_LATE_IPC: cancelled worker must not deliver IPC';

// DataFusion's volatile uuid() fills its input batch from rand::ThreadRng, which
// synchronously reseeds from Web Crypto every 64 KiB. Observe reseeds after actual
// Parquet bytes have reached the worker. Neither the RNG nor query is replaced.
export function cpuProbeModule(workerPath) {
  return `
import ${JSON.stringify(workerPath)};
const params = new URL(location.href).searchParams;
const phase = params.get('phase');
const channel = new BroadcastChannel(params.get('channel'));
const send = (kind, detail = {}) => channel.postMessage({phase, kind, workerAt: performance.now(), ...detail});
const read = Response.prototype.arrayBuffer;
let ranges = 0;
Response.prototype.arrayBuffer = async function (...args) {
  const bytes = await read.apply(this, args);
  const url = new URL(this.url || location.href);
  if (url.pathname.startsWith('/object-grants/') && url.pathname.endsWith('/range') &&
      this.status === 206 && !url.searchParams.get('path').startsWith('_delta_log/')) {
    ranges++;
    send('data-body', {
      path: url.searchParams.get('path'),
      start: Number(url.searchParams.get('start')),
      end: Number(url.searchParams.get('end')),
      bodyBytes: bytes.byteLength,
    });
  }
  return bytes;
};
const rng = Crypto.prototype.getRandomValues;
let count = 0;
Crypto.prototype.getRandomValues = function (...args) {
  const result = rng.apply(this, args);
  if (ranges && ++count % 8 === 0) {
    const frames = count === ${cancelAt} ? new Error().stack?.match(/wasm-function\\[\\d+\\]/g)?.slice(0, 6) : undefined;
    send('cpu', {count, ranges, frames});
    if (count === ${cancelAt}) {
      // Never delay the query. The microtask can run only after the synchronous
      // Wasm activation unwinds. A timer separately detects a new worker task.
      queueMicrotask(() => send('return', {count}));
      setTimeout(() => send('next-task'), 0);
    }
  }
  return result;
};
const post = self.postMessage;
self.postMessage = function (data, ...rest) {
  if (data?.bytes instanceof Uint8Array) send('worker-result', {bytes: data.bytes.byteLength});
  return post.call(this, data, ...rest);
};
`;
}

export async function exerciseCpuCancellation({
  page,
  base,
  fullName,
  storage,
  workerPath,
  control,
  assets,
  receipt,
  withoutTermination,
}) {
  const lifecycleAssets = assets.filter((a) => /^execution-ownership-.*\.js$/.test(a));
  assert.equal(lifecycleAssets.length, 1);
  const [lifecyclePath] = lifecycleAssets;
  const [, , table] = fullName.split('.');
  const oracle = storage.oracle.cases.find(
    (entry) => entry.selection === 'Version' && entry.version === 7,
  );
  const [fixtureId, value] = oracle.expected_rows.find(([id]) => id === '5');
  const sql = `SELECT count(*) AS row_total, sum(i + id * length(uuid())) AS checksum
FROM ${table} CROSS JOIN UNNEST(range(0, ${workRows})) AS numbers(i) WHERE id = 5`;
  const expected = [
    [String(workRows), String((workRows * (workRows - 1)) / 2 + Number(fixtureId) * 36 * workRows)],
  ];
  const attempts = {};
  receipt.attempts = attempts;
  receipt.workload = { workRows, cancelAt, reseeds, terminalBoundMs, shutdownBoundMs, expected };
  const run = page.locator('.run-group .btn.primary');
  const rows = page.locator('table.grid tbody tr');
  const meta = page.locator('.res-meta');
  const channel = 'private-cpu-' + randomUUID();
  const closed = {};
  let clickCommandAt, cancelOperationsBeforeClick;
  page.on('worker', (worker) => {
    const url = new URL(worker.url(), base);
    if (url.pathname !== '/__private_cpu_probe.mjs') return;
    const phase = url.searchParams.get('phase');
    closed[phase] ??= [];
    worker.on('close', () => closed[phase].push(performance.now()));
  });
  await exerciseEditor({
    page,
    base,
    fullName,
    fixtureOracle: storage.oracle,
    workerPath,
    phases: [],
    async afterConnect() {
      await page.evaluate(
        async ({ workerPath, lifecyclePath, channel, withoutTermination }) => {
          const hooks = Object.values(await import('/assets/' + lifecyclePath)).find(
            (x) => x?.lifecycle && typeof x.subscribe === 'function',
          );
          if (!hooks) throw new Error('Production editor execution controller not found');
          const clock = () => performance.now();
          const observer = { phase: '', attempts: {} };
          window.cpuObserver = observer;
          const broadcast = new BroadcastChannel(channel);
          broadcast.onmessage = ({ data: { phase, ...data } }) =>
            observer.attempts[phase].probe.push({ ...data, receivedAt: clock() });
          const status = new MutationObserver(() => {
            const attempt = observer.attempts[observer.phase];
            if (attempt?.cancelAt !== undefined)
              attempt.rowsAfterClick = Math.max(
                attempt.rowsAfterClick,
                document.querySelectorAll('table.grid tbody tr').length,
              );
          });
          status.observe(document.body, { subtree: true, childList: true });
          document.addEventListener(
            'click',
            (e) => {
              const button = e.target.closest('.run-group .btn.primary');
              const attempt = observer.attempts[observer.phase];
              if (button && /Cancel/.test(button.textContent) && attempt) {
                attempt.cancelAt = clock();
                attempt.probesAtClick = attempt.probe.length;
                attempt.trustedClick = e.isTrusted;
              }
            },
            true,
          );
          const NativeWorker = window.Worker;
          window.Worker = class extends NativeWorker {
            constructor(url, options) {
              const match = new URL(url, location.href).pathname === workerPath;
              const phase = observer.phase;
              super(
                match ? '/__private_cpu_probe.mjs?' + new URLSearchParams({ channel, phase }) : url,
                options,
              );
              if (!match) return;
              const attempt = observer.attempts[observer.phase];
              attempt.workers++;
              this.addEventListener('message', ({ data }) => {
                if (data.bytes instanceof Uint8Array) {
                  if (data.bytes.length > 64 * 1024)
                    throw new Error('Unexpected oversized fixture IPC');
                  attempt.ipc.push({ at: clock(), bytes: Array.from(data.bytes) });
                  attempt.provider = data.provider;
                  attempt.snapshot = data.version;
                } else if (data.error) attempt.workerErrors.push('worker-response-error');
              });
              this.addEventListener('error', () => attempt.workerErrors.push('worker-error-event'));
              const send = this.postMessage.bind(this);
              this.postMessage = (command) => {
                if (command.requestId) {
                  attempt.requestId = command.requestId;
                  hooks.subscribe(command.requestId, (delivery) => {
                    if (delivery.kind === 'terminal')
                      attempt.terminal.push({
                        state: delivery.state,
                        sequence: delivery.sequence,
                        at: clock(),
                      });
                    else
                      attempt.frames.push({
                        kind: delivery.payload.kind,
                        sequence: delivery.sequence,
                        at: clock(),
                      });
                  });
                  attempt.snapshotExecution = () => hooks.lifecycle.getSnapshot(command.requestId);
                } else {
                  attempt.queryAt = clock();
                  attempt.payloadSql = command.sql;
                }
                return send(command);
              };
              const terminate = this.terminate.bind(this);
              this.terminate = () => {
                attempt.terminations.push(clock());
                if (!withoutTermination || phase !== 'cancel') terminate();
              };
            }
          };
        },
        { workerPath, lifecyclePath, channel, withoutTermination },
      );

      async function execute(phase, statement, resultRows) {
        control.phase = phase;
        await page.locator('.code-input').fill(statement);
        await page.evaluate((phase) => {
          window.cpuObserver.phase = phase;
          window.cpuObserver.attempts[phase] = {
            probe: [],
            terminal: [],
            frames: [],
            ipc: [],
            terminations: [],
            workerErrors: [],
            workers: 0,
            rowsAfterClick: 0,
          };
        }, phase);
        await run.filter({ hasText: 'Run' }).click();
        if (phase === 'cancel') {
          await page.waitForFunction(
            (count) =>
              window.cpuObserver.attempts.cancel.probe.some(
                (p) => p.kind === 'cpu' && p.count === count,
              ),
            cancelAt,
            { timeout: queryBoundMs, polling: 5 },
          );
          cancelOperationsBeforeClick = control.records.filter((op) => op.phase === phase).length;
          clickCommandAt = performance.now();
          await run.filter({ hasText: 'Cancel' }).click({ timeout: terminalBoundMs });
          await expect(meta).toContainText('cancelled', { timeout: terminalBoundMs });
          await expect(rows).toHaveCount(0);
        } else {
          await expect(meta).toContainText(/browser · wasm|failed|rejected/i, {
            timeout: queryBoundMs,
          });
          await expect(meta).toContainText(/browser · wasm/i);
          const actualRows = await rows.evaluateAll((tr) =>
            tr.map((r) => [...r.querySelectorAll('td')].slice(1).map((cell) => cell.textContent)),
          );
          assert.deepEqual(
            phase === 'control'
              ? actualRows.map((row) => row.map((v) => v.replaceAll(',', '')))
              : actualRows,
            resultRows,
          );
          await page.locator('.res-tab', { hasText: 'Plan' }).click();
          await expect(page.locator('.plan-tree')).toHaveText(scan + ' · snapshot v7');
          await page.locator('.res-tab', { hasText: 'Results' }).click();
        }
      }
      await execute('control', sql, expected);
      await execute('cancel', sql);
      await execute('recovery', `SELECT value FROM ${table} WHERE id = 5`, [[value]]);
      // Keep old-worker observers through the recovery and full quiet window.
      await page.evaluate(
        (ms) =>
          new Promise((resolve) => {
            const elapsed = performance.now() - window.cpuObserver.attempts.cancel.cancelAt;
            setTimeout(resolve, Math.max(0, ms - elapsed));
          }),
        shutdownBoundMs,
      );
      await expect(rows).toHaveCount(1);
      await expect(rows.first()).toContainText(value);
      const recorded = await page.evaluate(() =>
        Object.fromEntries(
          Object.entries(window.cpuObserver.attempts).map(([phase, attempt]) => {
            const { snapshotExecution, ...current } = attempt;
            const snapshot = snapshotExecution?.();
            return [
              phase,
              {
                ...current,
                observedAt: performance.now(),
                admitted: snapshot?.admitted,
                accessClass: snapshot?.request?.binding.value?.accessClass,
                invariantViolations: snapshot?.invariantViolations,
              },
            ];
          }),
        ),
      );
      for (const [phase, current] of Object.entries(recorded)) {
        attempts[phase] = {
          ...current,
          ipc: current.ipc.map(({ at, bytes }) => ({
            at,
            length: bytes.length,
            sha256: createHash('sha256').update(Buffer.from(bytes)).digest('hex'),
          })),
          workerClosed: closed[phase] ?? [],
        };
        if (phase !== 'cancel' && current.ipc.length === 1) {
          attempts[phase].arrowOracle = JSON.parse(
            execFileSync('uv', ['run', '--python', '3.11', 'tests/private-delta/check_ipc.py'], {
              input: JSON.stringify({
                version: 7,
                phase,
                workRows,
                ipc: Buffer.from(current.ipc[0].bytes).toString('base64'),
              }),
              encoding: 'utf8',
            }),
          );
        }
      }
    },
  });
  receipt.clickCommandAt = clickCommandAt;
  receipt.cancelOperationsBeforeClick = cancelOperationsBeforeClick;
  receipt.operations = control.records.filter(({ phase }) => Object.hasOwn(attempts, phase));
  verifyCpuEvidence(receipt);
}

export function verifyCpuEvidence(receipt) {
  const { attempts } = receipt;
  assert.equal(receipt.schema, 1);
  assert.equal(receipt.workload.workRows, workRows);
  assert.equal(receipt.workload.reseeds, reseeds);
  assert.equal(receipt.workload.cancelAt, cancelAt);
  const withoutTermination = receipt.mode === 'without-worker-termination';
  assert.deepEqual(Object.keys(attempts), ['control', 'cancel', 'recovery']);
  if (withoutTermination) assert.equal(receipt.browser, 'chromium');
  else assert.equal(receipt.mode, 'normal');
  for (const [phase, attempt] of Object.entries(attempts)) {
    const operations = receipt.operations.filter((r) => r.phase === phase);
    assert.equal(operations.filter((r) => r.action === 'plan' && r.status === 200).length, 1);
    assert(operations.every((r) => r.requestId === attempt.requestId && r.snapshotVersion === 7));
    const dataRanges = operations.filter(
      (r) => r.action === 'range' && !r.path?.startsWith('_delta_log/'),
    );
    assert(
      dataRanges.length > 0 &&
        dataRanges.every(
          (r) =>
            r.status === 206 &&
            r.storageRequests?.some(
              (s) => s.method === 'GET' && s.status === 206 && s.bodyBytes === r.bodyBytes,
            ),
        ),
    );
    const rangeKey = ({ path, start, end, bodyBytes }) =>
      JSON.stringify([path, start, end, bodyBytes]);
    assert.deepEqual(
      attempt.probe
        .filter((p) => p.kind === 'data-body')
        .map(rangeKey)
        .sort(),
      dataRanges.map(rangeKey).sort(),
      'All brokered data ranges must have a matching worker body read',
    );
    if (phase === 'cancel')
      assert.equal(
        operations.length,
        receipt.cancelOperationsBeforeClick,
        'Broker activity continued after the witness',
      );
    assert.equal(attempt.workers, 1);
    assert.equal(attempt.terminations.length, 1);
    assert.deepEqual(attempt.workerErrors, []);
    assert.equal(attempt.admitted, true);
    assert.equal(attempt.accessClass, sessionProxy);
    assert.deepEqual(attempt.invariantViolations, []);
    assert.deepEqual(
      attempt.terminal.map((t) => t.state),
      [phase === 'cancel' ? 'cancelled' : 'completed'],
    );
    assert.equal(attempt.workerClosed.length, phase === 'cancel' && withoutTermination ? 0 : 1);
    if (phase !== 'cancel') {
      assert.equal(attempt.ipc.length, 1);
      assert.equal(attempt.provider, scan);
      assert.equal(attempt.snapshot, 7);
      assert.equal(attempt.arrowOracle?.rows, 1);
      assert.equal(attempt.arrowOracle.sha256, attempt.ipc[0].sha256);
    }
  }
  const { control: matched, cancel } = attempts;
  assert(matched.payloadSql?.includes('length(uuid())'));
  assert.equal(matched.payloadSql, cancel.payloadSql);
  const witness = (attempt) => attempt.probe.find((p) => p.kind === 'cpu' && p.count === cancelAt);
  const matchedCpu = witness(matched),
    cancelledCpu = witness(cancel);
  assert(matchedCpu && cancelledCpu);
  assert(matchedCpu.frames?.length > 2);
  assert.deepEqual(matchedCpu.frames, cancelledCpu.frames);
  for (const [phase, cpu] of [
    ['control', matchedCpu],
    ['cancel', cancelledCpu],
  ]) {
    const attempt = attempts[phase];
    const data = attempt.probe.filter((p) => p.kind === 'data-body');
    assert(data.every((p) => attempt.probe.indexOf(p) < attempt.probe.indexOf(cpu)));
    assert.equal(data.length, cpu.ranges);
  }
  const matchedReturn = matched.probe.find((p) => p.kind === 'return');
  assert.equal(matchedReturn?.count, reseeds);
  assert(matchedReturn.workerAt > matchedCpu.workerAt);
  const matchedPost = matched.probe.find((p) => p.kind === 'worker-result');
  assert(matched.probe.indexOf(matchedPost) > matched.probe.indexOf(matchedReturn));
  assert.equal(matchedPost.bytes, matched.ipc[0].length);
  assert(cancel.trustedClick);
  assert(cancel.probe.indexOf(cancelledCpu) < cancel.probesAtClick);
  assert(
    !cancel.probe
      .slice(0, cancel.probesAtClick)
      .some((p) => p.kind === 'return' || p.kind === 'worker-result'),
  );
  assert(cancel.cancelAt >= cancelledCpu.receivedAt);
  assert(cancel.cancelAt - cancelledCpu.receivedAt < matchedReturn.workerAt - matchedCpu.workerAt);
  assert(cancel.terminations[0] >= cancel.cancelAt);
  assert(cancel.terminal[0].at >= cancel.terminations[0]);
  assert(cancel.terminal[0].at - cancel.cancelAt < terminalBoundMs);
  assert(!cancel.frames.some((f) => f.at >= cancel.cancelAt));
  assert(cancel.observedAt - cancel.cancelAt >= shutdownBoundMs - 1);
  assert.equal(cancel.rowsAfterClick, 0);
  assert.equal(new Set(Object.values(attempts).map((a) => a.requestId)).size, 3);
  if (withoutTermination) {
    assert.equal(cancel.ipc.length, 1, 'Negative control must produce exactly one late IPC');
    assert(cancel.ipc[0].at > cancel.terminal[0].at);
    assert.equal(cancel.ipc[0].sha256, matched.ipc[0].sha256);
  } else {
    assert.equal(cancel.ipc.length, 0, LATE_IPC);
    const closeMs = cancel.workerClosed[0] - receipt.clickCommandAt;
    assert(closeMs >= 0 && closeMs < shutdownBoundMs);
  }
}
