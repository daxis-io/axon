import { createHash } from 'node:crypto';

export const MAX_CALIBRATION_PAYLOAD_BYTES = 1024 * 1024;
export const MAX_CALIBRATION_EVENTS = 10_000;

export function calibrationObserverPayload(value: unknown, events: number, mode: string) {
  if (
    !Number.isSafeInteger(events) ||
    events < 0 ||
    events > MAX_CALIBRATION_EVENTS ||
    !['actual', 'zero', 'maximum'].includes(mode)
  )
    throw new Error('invalid calibration observer contract');
  const encoded = Buffer.from(JSON.stringify(value), 'utf8');
  if (encoded.byteLength > MAX_CALIBRATION_PAYLOAD_BYTES)
    throw new Error('calibration observer payload exceeded');
  const buffer =
    mode === 'actual'
      ? encoded
      : mode === 'zero'
        ? Buffer.alloc(0)
        : Buffer.alloc(MAX_CALIBRATION_PAYLOAD_BYTES, 0x61);
  return {
    buffer,
    receipt: {
      mode,
      events,
      actual_payload_bytes: encoded.byteLength,
      retained_payload_bytes: buffer.byteLength,
      actual_payload_sha256: createHash('sha256').update(encoded).digest('hex'),
      representation: mode === 'actual' ? 'Node Buffer: UTF-8 JSON' : 'Node Buffer: filled control',
      scope:
        'whole Playwright command including server receipts, marker/ACK writes and bounded observer payload; no memory-methodology admission',
    },
  };
}
