import type { CapturedFrame } from './browser-query-capture';

type Capture = { errors: string[]; frames: CapturedFrame[] };

function queryFrames(capture: Capture) {
  if (capture.errors.length || capture.frames.some((frame) => 'worker_error' in frame.message))
    throw new Error('incomplete or failed calibration capture');
  return capture.frames.flatMap((frame) =>
    ['success', 'error', 'arrow_ipc_chunk']
      .filter((key) => {
        const value = frame.message[key];
        return (
          value &&
          typeof value === 'object' &&
          'request_id' in value &&
          value.request_id === 'calibration-query'
        );
      })
      .map((kind) => ({ kind, worker: frame.worker })),
  );
}

export function calibrationQueryWorker(capture: Capture) {
  const frames = queryFrames(capture);
  const terminal = frames.at(-1);
  if (
    !terminal ||
    terminal.kind !== 'success' ||
    frames.filter((frame) => frame.kind !== 'arrow_ipc_chunk').length !== 1 ||
    frames.some((frame) => frame.worker !== terminal.worker)
  )
    throw new Error('requires one final calibration success from a single worker');
  return terminal.worker;
}

export function validateCalibrationLateCapture(capture: Capture) {
  if (queryFrames(capture).length) throw new Error('late calibration result');
}
