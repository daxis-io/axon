import { afterEach, describe, expect, it, vi } from 'vitest';
import { validateQualificationReceipt } from './qualification-probe-receipt.ts';
import {
  forwardQualificationDrain,
  queueQualificationDrain,
  createQualificationClock,
  recordQualificationPageEvent,
} from '../src/qualification-probe.ts';

function response(port: MessagePort): Promise<Record<string, unknown>> {
  return new Promise((resolve) => {
    port.onmessage = (event) => resolve(event.data);
  });
}

const state = () => ({ generation: 1, activity: 2, ready: true, quiescent: true });

afterEach(() => vi.useRealTimers());

describe('private qualification observations', () => {
  it('requires complete clocks and real query milestones, even when both drains succeed', () => {
    const request = 'query_a';
    const childNames = [
      'initialization_started',
      'initialization_finished',
      'table_bootstrap_started',
      'table_bootstrap_finished',
      'logical_planning_started',
      'logical_planning_finished',
      'physical_planning_started',
      'physical_planning_finished',
      'first_root_result_batch',
      'root_stream_exhausted',
    ];
    const pageNames = [
      'discovery_started',
      'discovery_finished',
      'snapshot_resolution_started',
      'snapshot_resolution_finished',
      'snapshot_resolution_started',
      'snapshot_resolution_finished',
      'sdk_result_complete',
    ];
    const clock = (names: string[]) => ({
      clock_time_origin_ms: 1000,
      errors: [],
      events: names.map((name, at_ms) => ({ name, at_ms, request_id: request })),
    });
    const receipt = {
      first: {
        nonce: 'retained_start',
        drained: true,
        generation: 1,
        activity: 3,
        child: {
          nonce: 'retained_start',
          drained: true,
          ready: true,
          quiescent: true,
          probe: clock(childNames),
        },
      },
      last: {
        nonce: 'retained_end',
        drained: true,
        generation: 1,
        activity: 3,
        child: {
          nonce: 'retained_end',
          drained: true,
          ready: true,
          quiescent: true,
          probe: clock([]),
        },
      },
      page: {
        ...clock(pageNames),
        events: clock(pageNames).events.map((e) => ({ ...e, at_ms: e.at_ms + 10 })),
      },
    };
    expect(() => validateQualificationReceipt(receipt, request)).not.toThrow();
    for (const mutate of [
      (r: typeof receipt) => {
        r.first.child.probe.events = r.first.child.probe.events.filter(
          (e) => e.name !== 'physical_planning_started',
        );
      },
      (r: typeof receipt) => {
        r.first.child.probe.clock_time_origin_ms = Number.NaN;
      },
      (r: typeof receipt) => {
        (r.first.child.probe.errors as string[]).push('invalid monotonic clock');
      },
      (r: typeof receipt) => {
        r.first.child.probe.events[8].request_id = 'another_query';
      },
      (r: typeof receipt) => {
        r.last.child.probe.events = r.first.child.probe.events;
      },
      (r: typeof receipt) => {
        r.page.events = [];
      },
      (r: typeof receipt) => {
        r.page.events.splice(4, 2);
      },
      (r: typeof receipt) => {
        r.page.events[3].name = 'snapshot_resolution_started';
        r.page.events[4].name = 'snapshot_resolution_finished';
      },
      (r: typeof receipt) => {
        r.page.events.splice(
          6,
          0,
          ...r.page.events.slice(4, 6).map((e) => ({ ...e, at_ms: 15 })),
        );
      },
      (r: typeof receipt) => {
        r.last.activity++;
      },
      (r: typeof receipt) => {
        r.page.events = r.page.events.map((e, at_ms) => ({ ...e, at_ms }));
      },
    ]) {
      const changed = structuredClone(receipt);
      mutate(changed);
      expect(() => validateQualificationReceipt(changed, request)).toThrow();
    }
  });
  it('exports page observations with their clock identity and releases captured events', () => {
    recordQualificationPageEvent('discovery_started');
    recordQualificationPageEvent('snapshot_resolution_finished');
    recordQualificationPageEvent('sdk_result_complete', 'query_a');
    const probe = (
      globalThis as typeof globalThis & {
        __axonQualificationPageProbe: {
          take: () => ReturnType<ReturnType<typeof createQualificationClock>['take']>;
        };
      }
    ).__axonQualificationPageProbe;
    const capture = probe.take();
    expect(capture.clock_time_origin_ms).toBe(performance.timeOrigin);
    expect(capture.errors).toEqual([]);
    expect(capture.events.map((e) => e.name)).toEqual([
      'discovery_started',
      'snapshot_resolution_finished',
      'sdk_result_complete',
    ]);
    expect(capture.events[2].request_id).toBe('query_a');
    expect(probe.take().events).toEqual([]);
  });
  it('retains one root batch, separates setup from planning, and rejects invalid clocks', () => {
    let time = 1;
    const clock = createQualificationClock(() => time, 1000);
    clock.record('initialization_started');
    time = 51;
    clock.record('initialization_finished');
    clock.record('logical_planning_started');
    time = 53;
    clock.record('logical_planning_finished');
    clock.record('first_root_result_batch');
    time = 99;
    clock.record('first_root_result_batch');
    const capture = clock.take();
    expect(capture.errors).toEqual([]);
    expect(capture.events.filter((e) => e.name === 'first_root_result_batch')).toEqual([
      { name: 'first_root_result_batch', at_ms: 53 },
    ]);
    expect(capture.events[3].at_ms - capture.events[2].at_ms).toBe(2);
    expect(clock.take().events).toEqual([]);
    clock.record('first_root_result_batch', 'query_a');
    clock.record('first_root_result_batch', 'query_b');
    clock.record('first_root_result_batch', 'query_a');
    expect(clock.take().events.map((e) => e.request_id)).toEqual(['query_a', 'query_b']);
    const openId = 'c81b0fd1-8c8b-4b29-8155-1dd02c0a117e:open:1';
    clock.record('initialization_started', openId);
    clock.record('initialization_finished', openId);
    const initialization = clock.take();
    expect(initialization.errors).toEqual([]);
    expect(initialization.events.map((e) => e.request_id)).toEqual([openId, openId]);
    time = Number.NaN;
    clock.record('logical_planning_started');
    expect(clock.take().errors).toContain('invalid monotonic clock');
    const invalidOrigin = createQualificationClock(() => 0, Number.NaN);
    invalidOrigin.record('logical_planning_started');
    expect(invalidOrigin.take().errors).toContain('invalid clock origin');
    expect(invalidOrigin.take().errors).toContain('invalid clock origin');
    const unavailable = createQualificationClock(() => {
      throw new Error('unavailable');
    }, 0);
    unavailable.record('logical_planning_started');
    expect(unavailable.take().errors).toContain('invalid monotonic clock');
  });

  it('never invents a batch milestone and bounds retained observations', () => {
    let time = 1;
    const clock = createQualificationClock(() => time, 0);
    clock.record('root_stream_exhausted');
    expect(clock.take().events.some((e) => e.name === 'first_root_result_batch')).toBe(false);
    for (let i = 0; i < 1000; i++) clock.record('logical_planning_started');
    const capture = clock.take();
    expect(capture.events.length).toBeLessThanOrEqual(128);
    expect(capture.errors).toContain('probe event budget exceeded');
    time = 0;
    clock.record('root_stream_exhausted');
    expect(clock.take().errors).toContain('non-monotonic clock');
  });

  it('queues the drain behind cleanup and refuses a queued query or uninitialized session', async () => {
    const channel = new MessageChannel();
    let finish!: () => void;
    let current = { ready: true, quiescent: false };
    const pending = new Promise<void>((resolve) => {
      finish = resolve;
    });
    const received = response(channel.port1);
    const drain = queueQualificationDrain(pending, channel.port2, 'marker', () => current);
    let acknowledged = false;
    void received.then(() => {
      acknowledged = true;
    });
    await Promise.resolve();
    expect(acknowledged).toBe(false);
    current = { ready: true, quiescent: true };
    finish();
    await drain;
    expect(await received).toMatchObject({ nonce: 'marker', drained: true });
    channel.port1.close();
    for (const current of [
      { ready: false, quiescent: true },
      { ready: true, quiescent: false },
    ]) {
      const channel = new MessageChannel();
      const received = response(channel.port1);
      await queueQualificationDrain(Promise.resolve(), channel.port2, 'marker', () => current);
      expect(await received).toMatchObject({ nonce: 'marker', drained: false });
      channel.port1.close();
    }
  });

  it('binds drain to child generation, admission activity, and coordinator quiescence', async () => {
    for (const mutation of [undefined, 'generation', 'activity', 'quiescent'] as const) {
      const channel = new MessageChannel();
      const received = response(channel.port1);
      const current = state();
      const worker = {
        postMessage: (message: { nonce: string }, transfer: Transferable[]) => {
          if (mutation === 'quiescent') current.quiescent = false;
          else if (mutation) current[mutation]++;
          void queueQualificationDrain(
            Promise.resolve(),
            transfer[0] as MessagePort,
            message.nonce,
            () => ({ ready: true, quiescent: true }),
          );
        },
      };
      await forwardQualificationDrain(worker, channel.port2, 'marker', () => current);
      const receipt = await received;
      expect(receipt).toMatchObject({ nonce: 'marker', drained: mutation === undefined });
      expect(receipt.child).toMatchObject({ nonce: 'marker', drained: true });
      channel.port1.close();
    }
  });

  it('rejects malformed markers, stale nonces and missing child replies', async () => {
    const channel = new MessageChannel();
    let called = false;
    const received = response(channel.port1);
    await forwardQualificationDrain(
      {
        postMessage: () => {
          called = true;
        },
      },
      channel.port2,
      'invalid nonce',
      state,
    );
    expect((await received).drained).toBe(false);
    expect(called).toBe(false);
    channel.port1.close();

    const stale = new MessageChannel();
    const staleResult = response(stale.port1);
    await forwardQualificationDrain(
      {
        postMessage: (_message, transfer) => {
          const port = transfer[0] as MessagePort;
          port.postMessage({ nonce: 'old', drained: true });
          port.close();
        },
      },
      stale.port2,
      'marker',
      state,
    );
    expect((await staleResult).drained).toBe(false);
    stale.port1.close();

    vi.useFakeTimers();
    const missing = new MessageChannel();
    const missingResult = response(missing.port1);
    const waiting = forwardQualificationDrain(
      {
        postMessage: (_message, transfer) => {
          (transfer[0] as MessagePort).close();
        },
      },
      missing.port2,
      'marker',
      state,
    );
    await vi.advanceTimersByTimeAsync(5000);
    await waiting;
    vi.useRealTimers();
    expect(await missingResult).toMatchObject({ drained: false, error: 'child drain timeout' });
    missing.port1.close();
  });
});
