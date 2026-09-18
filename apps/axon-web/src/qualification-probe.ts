// Private measurement overlay. Call sites are removed when qualification probes are off.
type DrainState = { ready: boolean; quiescent: boolean };
type CoordinatorState = DrainState & { generation: number; activity: number };
type ProbeEvent = { name: string; at_ms: number; request_id?: string };
type ProbeWorker = {
  postMessage(
    message: { __axonQualificationProbe: 'drain'; nonce: string },
    transfer: Transferable[],
  ): void;
};
const validNonce = (nonce: string) => /^[A-Za-z0-9_-]{1,64}$/.test(nonce);
const names = new Set([
  'initialization_started',
  'initialization_finished',
  'logical_planning_started',
  'logical_planning_finished',
  'physical_planning_started',
  'physical_planning_finished',
  'first_root_result_batch',
  'root_stream_exhausted',
  'table_bootstrap_started',
  'table_bootstrap_finished',
  'sdk_result_complete',
  'discovery_started',
  'discovery_finished',
  'snapshot_resolution_started',
  'snapshot_resolution_finished',
]);

export function createQualificationClock(now: () => number, timeOrigin: number) {
  const validOrigin = Number.isFinite(timeOrigin) && timeOrigin >= 0;
  let events: ProbeEvent[] = [];
  const errors = new Set<string>();
  const firstBatches = new Set<string | undefined>();
  let last = -1;
  return {
    record(name: string, requestId?: string) {
      let at: number;
      try {
        at = now();
      } catch {
        errors.add('invalid monotonic clock');
        return;
      }
      if (!Number.isFinite(at) || at < 0) {
        errors.add('invalid monotonic clock');
        return;
      }
      if (at < last) {
        errors.add('non-monotonic clock');
        return;
      }
      last = at;
      if (
        !names.has(name) ||
        (requestId !== undefined && !/^[A-Za-z0-9_:-]{1,256}$/.test(requestId))
      ) {
        errors.add('invalid probe event identity');
        return;
      }
      if (name === 'first_root_result_batch' && firstBatches.has(requestId)) return;
      if (events.length >= 128) {
        errors.add('probe event budget exceeded');
        return;
      }
      if (name === 'first_root_result_batch') firstBatches.add(requestId);
      events.push({
        name,
        at_ms: at,
        ...(requestId === undefined ? {} : { request_id: requestId }),
      });
    },
    take() {
      if (!validOrigin) errors.add('invalid clock origin');
      const capture = { clock_time_origin_ms: timeOrigin, events, errors: [...errors] };
      events = [];
      errors.clear();
      firstBatches.clear();
      return capture;
    },
  };
}

export function queueQualificationDrain(
  queue: Promise<void>,
  port: MessagePort,
  nonce: string,
  inspect: () => DrainState & { probe?: unknown },
): Promise<void> {
  return queue
    .catch(() => undefined)
    .then(() => {
      try {
        if (!validNonce(nonce)) throw new Error('invalid probe nonce');
        const snapshot = inspect();
        port.postMessage({
          ...snapshot,
          nonce,
          drained: validNonce(nonce) && snapshot.ready === true && snapshot.quiescent === true,
        });
      } catch (error) {
        port.postMessage({ nonce, drained: false, error: String(error) });
      } finally {
        port.close();
      }
    });
}

let forwarding = false;
export async function forwardQualificationDrain(
  worker: ProbeWorker,
  port: MessagePort,
  nonce: string,
  inspect: () => CoordinatorState,
): Promise<void> {
  let channel: MessageChannel | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let ownsForwarding = false;
  let childReply: Record<string, unknown> | undefined;
  try {
    if (!validNonce(nonce)) throw new Error('invalid probe nonce');
    if (forwarding) throw new Error('probe already pending');
    forwarding = true;
    ownsForwarding = true;
    const before = { ...inspect() };
    if (
      !before.ready ||
      !Number.isSafeInteger(before.generation) ||
      before.generation < 1 ||
      !Number.isSafeInteger(before.activity) ||
      before.activity < 0
    )
      throw new Error('child unavailable');
    channel = new MessageChannel();
    childReply = await new Promise<Record<string, unknown>>((resolve, reject) => {
      timer = setTimeout(() => reject(new Error('child drain timeout')), 5000);
      channel!.port1.onmessage = (event) => {
        try {
          const value = event.data;
          if (
            !value ||
            typeof value !== 'object' ||
            value.nonce !== nonce ||
            value.drained !== true ||
            JSON.stringify(value).length > 65536
          )
            reject(new Error('invalid child drain reply'));
          else resolve(value);
        } catch {
          reject(new Error('invalid child drain reply'));
        }
      };
      channel!.port1.onmessageerror = () => reject(new Error('child drain message error'));
      worker.postMessage({ __axonQualificationProbe: 'drain', nonce }, [channel!.port2]);
    });
    const after = inspect();
    if (
      !after.ready ||
      !after.quiescent ||
      after.generation !== before.generation ||
      after.activity !== before.activity
    )
      throw new Error('coordinator changed or not drained');
    port.postMessage({
      nonce,
      drained: true,
      generation: after.generation,
      activity: after.activity,
      child: childReply,
    });
  } catch (error) {
    port.postMessage({
      nonce,
      drained: false,
      error: error instanceof Error ? error.message : String(error),
      ...(childReply === undefined ? {} : { child: childReply }),
    });
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    channel?.port1.close();
    channel?.port2.close();
    port.close();
    if (ownsForwarding) forwarding = false;
  }
}

let pageClock: ReturnType<typeof createQualificationClock> | undefined;
export function recordQualificationPageEvent(name: string, requestId?: string): void {
  pageClock ??= createQualificationClock(() => performance.now(), performance.timeOrigin);
  const scope = globalThis as typeof globalThis & {
    __axonQualificationPageProbe?: { take: typeof pageClock.take };
  };
  scope.__axonQualificationPageProbe ??= { take: () => pageClock!.take() };
  pageClock.record(name, requestId);
}
