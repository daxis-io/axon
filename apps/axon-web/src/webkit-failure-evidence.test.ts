import { expect, test } from 'vitest';

import { classifyFailure, parseRunnerMemory } from '../tests/support/webkit-failure-evidence.ts';

test('keeps only the known shape of a WASM null-reference trap', () => {
  const failure = classifyFailure(
    "Error: page.evaluate: AxonWorkerError: child worker crashed (runtime): RuntimeError: access to a null reference (evaluating 'wasm.wasm_bindgen__convert__closures_____invoke__hc44a412ca834233f(arg0, arg1, arg2)') at https://user:hunter2@127.0.0.1:5173/src/wasm/axon_web_wasm.js:824:83?X-Amz-Signature=abc",
  );
  expect(failure).toEqual({
    kind: 'wasm-null-reference',
    worker_crashed: true,
    wasm_export: 'wasm_bindgen__convert__closures_____invoke__hc44a412ca834233f',
    glue_location: '824:83',
  });
});

test.each([
  [
    'page.goto: WebKit encountered an internal error\nnavigating to "https://x/?token=s"',
    'webkit-internal-error',
  ],
  ['page.evaluate: Target page, context or browser has been closed', 'target-closed'],
  ['page.evaluate: Target crashed', 'target-crashed'],
  ['page.goto: Page crashed', 'target-crashed'],
  ['RuntimeError: Out of bounds memory access', 'wasm-out-of-bounds'],
  ['RuntimeError: Unreachable code should not be executed', 'wasm-unreachable'],
  ['RangeError: Out of memory', 'out-of-memory'],
  ['Test timeout of 60000ms exceeded.', 'timeout'],
  ['Authorization: Bearer secret', 'other'],
])('reduces %j to %s', (message, kind) => {
  expect(classifyFailure(message)).toEqual({ kind, worker_crashed: false });
});

test('reads only the runner memory counters that identify pressure or an OOM kill', () => {
  expect(
    parseRunnerMemory(
      'MemTotal:       16373452 kB\nMemAvailable:    812345 kB\nSwapFree:    1024 kB\n',
      'nr_free_pages 12\noom_kill 3\n',
    ),
  ).toEqual({ available_kib: 812345, swap_free_kib: 1024, oom_kills: 3 });
  expect(parseRunnerMemory('', '')).toEqual({});
});
