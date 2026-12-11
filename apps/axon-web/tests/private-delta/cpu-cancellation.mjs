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

// DataFusion's volatile uuid() fills its input batch from rand::ThreadRng, which
// synchronously reseeds from Web Crypto every 64 KiB. Observe reseeds after actual
// Parquet bytes have reached the worker. Neither the RNG nor query is replaced.
export function cpuProbeModule(workerPath) {
  return `
import ${JSON.stringify(workerPath)};
const params = new URL(location.href).searchParams;
const phase = params.get('phase');
const channel = new BroadcastChannel(params.get('channel'));
const send = (kind, detail = {}) => channel.postMessage({phase, kind, at: performance.timeOrigin + performance.now(), ...detail});
const read = Response.prototype.arrayBuffer;
let ranges = 0;
Response.prototype.arrayBuffer = async function (...args) {
  const bytes = await read.apply(this, args);
  const url = new URL(this.url || location.href);
  if (url.pathname.startsWith('/object-grants/') && url.pathname.endsWith('/range') &&
      this.status === 206 && !url.searchParams.get('path').startsWith('_delta_log/')) {
    ranges++;
    send('data-body', {ranges});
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
  if (data.bytes instanceof Uint8Array) send('worker-result', {bytes: data.bytes.byteLength});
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
}) {
  const lifecyclePath = assets.find((a) => /^execution-ownership-.*\.js$/.test(a));
  assert(lifecyclePath);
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
  receipt.workload = { workRows, cancelAt, terminalBoundMs, shutdownBoundMs, expected };
  const run = page.locator('.run-group .btn.primary');
  const rows = page.locator('table.grid tbody tr');
  const meta = page.locator('.res-meta');
  const channel = 'private-cpu-' + randomUUID();
  const closed = {};
  page.on('worker', (worker) => {
    const url = new URL(worker.url(), base);
    if (url.pathname !== '/__private_cpu_probe.mjs') return;
    const phase = url.searchParams.get('phase');
    closed[phase] ??= [];
    worker.on('close', () => closed[phase].push(Date.now()));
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
        async ({ workerPath, lifecyclePath, channel }) => {
          const hooks = Object.values(await import('/assets/' + lifecyclePath)).find(
            (x) => x?.lifecycle && typeof x.subscribe === 'function',
          );
          if (!hooks) throw new Error('Production editor execution controller not found');
          const clock = () => performance.timeOrigin + performance.now();
          const observer = { phase: '', attempts: {} };
          window.cpuObserver = observer;
          const broadcast = new BroadcastChannel(channel);
          broadcast.onmessage = ({ data: { phase, ...data } }) =>
            observer.attempts[phase].probe.push(data);
          const status = new MutationObserver(() => {
            const attempt = observer.attempts[observer.phase];
            if (attempt?.cancelAt)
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
                } else if (data.error)
                  attempt.workerErrors.push({ at: clock(), message: data.error });
              });
              this.addEventListener('error', (event) =>
                attempt.workerErrors.push({ at: clock(), message: event.message }),
              );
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
                terminate();
              };
            }
          };
        },
        { workerPath, lifecyclePath, channel },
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
      try {
        await execute('control', sql, expected);
        await execute('cancel', sql);
        await execute('recovery', `SELECT value FROM ${table} WHERE id = 5`, [[value]]);
        // Keep all three observers, including the cancelled worker, through its
        // shutdown bound and the recovery. Only the absence checks use a timer.
        await page.evaluate(
          (ms) =>
            new Promise((resolve) => {
              const elapsed =
                performance.timeOrigin +
                performance.now() -
                window.cpuObserver.attempts.cancel.cancelAt;
              setTimeout(resolve, Math.max(0, ms - elapsed));
            }),
          shutdownBoundMs,
        );
        await expect(rows).toHaveCount(1);
        await expect(rows.first()).toContainText(value);
      } finally {
        const recorded = await page.evaluate(() =>
          Object.fromEntries(
            Object.entries(window.cpuObserver.attempts).map(([phase, attempt]) => {
              const { snapshotExecution, ...current } = attempt;
              const snapshot = snapshotExecution?.();
              return [
                phase,
                {
                  ...current,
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
            observedAt: Date.now(),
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
      }
    },
  });

  for (const [phase, attempt] of Object.entries(attempts)) {
    const operations = control.records.filter((r) => r.phase === phase);
    assert.equal(operations.filter((r) => r.action === 'plan' && r.status === 200).length, 1);
    assert(
      operations.some(
        (r) => r.action === 'range' && r.status === 206 && !r.path.startsWith('_delta_log/'),
      ),
    );
    assert(operations.every((r) => r.requestId === attempt.requestId && r.snapshotVersion === 7));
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
    assert.equal(attempt.ipc.length, phase === 'cancel' ? 0 : 1);
    assert.equal(attempt.workerClosed.length, 1);
    if (phase !== 'cancel') {
      assert.equal(attempt.provider, scan);
      assert.equal(attempt.snapshot, 7);
      assert.equal(attempt.arrowOracle?.rows, 1);
    }
  }
  const { control: matched, cancel } = attempts;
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
    assert(data.length > 0 && data.every(({ at }) => at < cpu.at));
    assert.equal(data.length, cpu.ranges);
    assert(control.records.filter((r) => r.phase === phase).every(({ at }) => at < cpu.at));
  }
  const matchedReturn = matched.probe.find((p) => p.kind === 'return');
  assert(matchedReturn?.count > cancelAt + 8 && matchedReturn.at > matchedCpu.at);
  const matchedPost = matched.probe.find((p) => p.kind === 'worker-result');
  assert(matchedPost?.at >= matchedReturn.at && matchedPost.bytes === matched.ipc[0].length);
  assert(cancel.trustedClick);
  assert(cancelledCpu.at < cancel.cancelAt);
  assert(cancel.cancelAt - cancelledCpu.at < matchedReturn.at - matchedCpu.at);
  assert(cancel.terminations[0] >= cancel.cancelAt);
  assert(cancel.terminal[0].at >= cancel.terminations[0]);
  assert(cancel.terminal[0].at - cancel.cancelAt < terminalBoundMs);
  assert(cancel.workerClosed[0] >= Math.floor(cancel.cancelAt) - 1);
  assert(cancel.workerClosed[0] - cancel.cancelAt < shutdownBoundMs);
  assert(!cancel.frames.some((f) => f.at >= cancel.cancelAt));
  const returned = cancel.probe.find((p) => p.kind === 'return');
  assert(!returned || returned.at > cancel.cancelAt);
  assert(!cancel.probe.some((p) => p.kind === 'worker-result' && p.at <= cancel.cancelAt));
  // Termination may let the in-flight Wasm activation finish. Retain its
  // return and attempted post but require the worker to close without delivering IPC.
  assert(cancel.probe.every((p) => p.at <= cancel.workerClosed[0] + 2));
  assert(cancel.observedAt >= Math.floor(cancel.cancelAt) + shutdownBoundMs - 1);
  assert.equal(cancel.rowsAfterClick, 0);
  assert.equal(new Set(Object.values(attempts).map((a) => a.requestId)).size, 3);
}
