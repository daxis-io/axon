import { expect, it } from 'vitest';
import {
  calibrationObserverPayload,
  MAX_CALIBRATION_PAYLOAD_BYTES,
} from './calibration-observer-payload';

it('holds exact bounded JSON or touched zero/maximum controls with the same source identity', () => {
  const value = { rows: [[1, null, true]] };
  const actual = calibrationObserverPayload(value, 3, 'actual');
  const zero = calibrationObserverPayload(value, 3, 'zero');
  const maximum = calibrationObserverPayload(value, 3, 'maximum');
  expect(JSON.parse(actual.buffer.toString())).toEqual(value);
  expect(zero.buffer.byteLength).toBe(0);
  expect(maximum.buffer.byteLength).toBe(MAX_CALIBRATION_PAYLOAD_BYTES);
  expect(maximum.buffer.every((byte) => byte === 0x61)).toBe(true);
  expect(zero.receipt.actual_payload_sha256).toBe(actual.receipt.actual_payload_sha256);
  expect(maximum.receipt.actual_payload_sha256).toBe(actual.receipt.actual_payload_sha256);
});

it('refuses oversized output, event overflow and undeclared control modes', () => {
  expect(() =>
    calibrationObserverPayload('x'.repeat(MAX_CALIBRATION_PAYLOAD_BYTES), 1, 'actual'),
  ).toThrow();
  for (const events of [-1, NaN, 10_001, 1.5])
    expect(() => calibrationObserverPayload({}, events, 'actual')).toThrow();
  expect(() => calibrationObserverPayload({}, 0, 'auto')).toThrow();
});
