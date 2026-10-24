function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value) || 'error' in value)
    throw new Error('invalid calibration drain object');
  return value as Record<string, unknown>;
}

const integer = (value: unknown, minimum: number) =>
  typeof value === 'number' && Number.isSafeInteger(value) && value >= minimum;

// This validates a live-session barrier; it does not qualify phase clocks or memory methodology.
export function validateCalibrationDrainReceipt(value: unknown, executionId: string): void {
  const receipt = object(value);
  if (
    !/^[A-Za-z0-9_:-]{1,256}$/.test(executionId) ||
    receipt.execution_id !== executionId ||
    receipt.status !== 'observed_not_methodology_accepted'
  )
    throw new Error('invalid calibration execution receipt');
  const first = object(receipt.first);
  const session = object(first.child).session_generation;
  for (const [key, nonce] of [
    ['first', 'retained_start'],
    ['last', 'retained_end'],
    ['post_ack', 'retained_ack'],
  ]) {
    const drain = object(receipt[key]);
    const child = object(drain.child);
    if (
      drain.nonce !== nonce ||
      drain.drained !== true ||
      child.nonce !== nonce ||
      child.drained !== true ||
      child.ready !== true ||
      child.quiescent !== true ||
      !integer(drain.generation, 1) ||
      !integer(drain.activity, 0) ||
      !integer(child.session_generation, 1) ||
      drain.generation !== first.generation ||
      drain.activity !== first.activity ||
      child.session_generation !== session
    )
      throw new Error('calibration session changed or was not drained');
  }
}
