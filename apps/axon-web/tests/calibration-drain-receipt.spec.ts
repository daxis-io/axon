import { expect, it } from 'vitest';
import { validateCalibrationDrainReceipt } from './calibration-drain-receipt';
import { validateQualificationReceipt } from './qualification-probe-receipt';

function receipt() {
  const drain = (nonce: string) => ({
    nonce,
    drained: true,
    generation: 1,
    activity: 3,
    child: { nonce, drained: true, ready: true, quiescent: true, session_generation: 1 },
  });
  return {
    execution_id: 'query_1',
    status: 'observed_not_methodology_accepted',
    first: drain('retained_start'),
    last: drain('retained_end'),
    post_ack: drain('retained_ack'),
  };
}

it('accepts a stable clock-free session without qualifying full phase-clock evidence', () => {
  expect(() => validateCalibrationDrainReceipt(receipt(), 'query_1')).not.toThrow();
  expect(() => validateQualificationReceipt(receipt(), 'query_1')).toThrow();
});

it('rejects missing, failed, or changed drain identities, including after ACK', () => {
  const mutations: Array<(value: ReturnType<typeof receipt>) => void> = [
    (v) => {
      v.execution_id = 'other';
    },
    (v) => {
      v.status = 'passed';
    },
    (v) => {
      v.first.generation = 0;
    },
    (v) => {
      v.first.activity = Number.NaN;
    },
    (v) => {
      v.first.child.session_generation = 0;
    },
    (v) => {
      v.last.generation++;
    },
    (v) => {
      v.last.activity++;
    },
    (v) => {
      v.last.child.session_generation++;
    },
    (v) => {
      v.last.nonce = 'retained_start';
    },
    (v) => {
      v.last.child.nonce = 'other';
    },
    (v) => {
      v.last.child.ready = false;
    },
    (v) => {
      v.last.child.quiescent = false;
    },
    (v) => {
      v.last.drained = false;
    },
    (v) => {
      v.post_ack.activity++;
    },
    (v) => {
      v.post_ack.child.session_generation++;
    },
    (v) => {
      v.post_ack.child.drained = false;
    },
  ];
  for (const mutate of mutations) {
    const value = receipt();
    mutate(value);
    expect(() => validateCalibrationDrainReceipt(value, 'query_1')).toThrow();
  }
  for (const key of ['first', 'last', 'post_ack']) {
    const { [key]: _missing, ...value } = receipt() as Record<string, unknown>;
    expect(() => validateCalibrationDrainReceipt(value, 'query_1')).toThrow();
  }
  for (const value of [null, [], {}, { ...receipt(), error: 'failed' }]) {
    expect(() => validateCalibrationDrainReceipt(value, 'query_1')).toThrow();
  }
  expect(() => validateCalibrationDrainReceipt(receipt(), '')).toThrow();
});
