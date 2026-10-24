import { expect, it } from 'vitest';
import {
  calibrationQueryWorker,
  validateCalibrationLateCapture,
} from './calibration-query-capture';

const frame = (kind: string, worker = 2, request_id = 'calibration-query') => ({
  worker,
  at_ms: 1,
  message: { [kind]: { request_id } },
});
const capture = (...frames: ReturnType<typeof frame>[]) => ({ errors: [], frames });

it('requires one final successful terminal from a single worker', () => {
  expect(calibrationQueryWorker(capture(frame('arrow_ipc_chunk'), frame('success')))).toBe(2);
  for (const value of [
    capture(),
    capture(frame('error')),
    capture(frame('success'), frame('error')),
    capture(frame('success'), frame('success')),
    capture(frame('success'), frame('arrow_ipc_chunk')),
    capture(frame('arrow_ipc_chunk', 3), frame('success')),
    capture(frame('success'), frame('worker_error')),
    { ...capture(frame('success')), errors: ['capture event limit exceeded'] },
  ])
    expect(() => calibrationQueryWorker(value)).toThrow();
});

it('rejects late worker failures and query output while allowing unrelated control frames', () => {
  expect(() => validateCalibrationLateCapture(capture(frame('drain')))).not.toThrow();
  for (const kind of ['worker_error', 'success', 'error', 'arrow_ipc_chunk'])
    expect(() => validateCalibrationLateCapture(capture(frame(kind)))).toThrow();
});
