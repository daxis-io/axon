import { expect, it } from 'vitest';
import { mkdtemp, readFile, writeFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { retainQualificationSession } from './qualification-retained-interval.ts';

it('holds the same session for five seconds and through the sampler acknowledgement', async () => {
  const root = await mkdtemp(join(tmpdir(), 'axon-retained-test-'));
  const markers = join(root, 'markers.jsonl');
  const acks = join(root, 'acks.jsonl');
  await writeFile(markers, '');
  await writeFile(acks, '');
  const seen: string[] = [];
  let stop = false;
  const sampler = (async () => {
    while (!stop) {
      const lines = (await readFile(markers, 'utf8')).trim().split('\n').filter(Boolean);
      await writeFile(
        acks,
        lines
          .map((line, index) =>
            JSON.stringify({ ...JSON.parse(line), received_ns: (index + 1) * 10_000_000_000 }),
          )
          .join('\n') + (lines.length ? '\n' : ''),
      );
      await new Promise((r) => setTimeout(r, 20));
    }
  })();
  try {
    const result = await retainQualificationSession(
      'query_a',
      async (nonce) => {
        seen.push(nonce);
        if (nonce === 'retained_ack') {
          expect((await readFile(acks, 'utf8')).split('\n').filter(Boolean)).toHaveLength(2);
        }
        return { nonce, drained: true, generation: 1, activity: 4 };
      },
      { markers, acks, receipt: join(root, 'result.json') },
    );
    expect(seen).toEqual(['retained_start', 'retained_end', 'retained_ack']);
    expect(result.post_ack.drained).toBe(true);
    const emitted = (await readFile(markers, 'utf8'))
      .trim()
      .split('\n')
      .map((line) => JSON.parse(line));
    expect(emitted[1].emitted_ns - emitted[0].emitted_ns).toBeGreaterThanOrEqual(5_000_000_000);
    expect(emitted[1].holds_context_until_ack).toBe(true);
  } finally {
    stop = true;
    await sampler;
    await rm(root, { recursive: true });
  }
}, 10000);

it('refuses an unclean drain and retains the failing receipt without emitting a success marker', async () => {
  const root = await mkdtemp(join(tmpdir(), 'axon-retained-negative-'));
  try {
    const markers = join(root, 'markers.jsonl');
    const acks = join(root, 'acks.jsonl');
    const receipt = join(root, 'result.json');
    await writeFile(markers, '');
    await writeFile(acks, '');
    await expect(
      retainQualificationSession('query_a', async (nonce) => ({ nonce, drained: false }), {
        markers,
        acks,
        receipt,
      }),
    ).rejects.toThrow();
    expect(await readFile(markers, 'utf8')).toBe('');
    expect(JSON.parse(await readFile(receipt, 'utf8')).error).toBeTruthy();
  } finally {
    await rm(root, { recursive: true });
  }
});

it('does not accept an echoed marker without the sampler receipt timestamp', async () => {
  const root = await mkdtemp(join(tmpdir(), 'axon-retained-echo-'));
  let stop = false;
  const markers = join(root, 'markers.jsonl');
  const acks = join(root, 'acks.jsonl');
  await writeFile(markers, '');
  await writeFile(acks, '');
  const echo = (async () => {
    while (!stop) {
      await writeFile(acks, await readFile(markers));
      await new Promise((r) => setTimeout(r, 20));
    }
  })();
  try {
    await expect(
      retainQualificationSession(
        'query_a',
        async (nonce) => ({ nonce, drained: true, generation: 1, activity: 1 }),
        { markers, acks, receipt: join(root, 'result.json') },
      ),
    ).rejects.toThrow('sampler receipt timestamp missing');
    expect((await readFile(markers, 'utf8')).trim().split('\n')).toHaveLength(1);
  } finally {
    stop = true;
    await echo;
    await rm(root, { recursive: true });
  }
});

it('rejects a marker file used as its own acknowledgement source', async () => {
  const root = await mkdtemp(join(tmpdir(), 'axon-retained-alias-'));
  try {
    const path = join(root, 'markers.jsonl');
    await writeFile(path, '');
    await expect(
      retainQualificationSession(
        'query_a',
        async (nonce) => ({ nonce, drained: true, generation: 1, activity: 1 }),
        { markers: path, acks: path, receipt: join(root, 'result.json') },
      ),
    ).rejects.toThrow('distinct sampler files');
    expect(await readFile(path, 'utf8')).toBe('');
  } finally {
    await rm(root, { recursive: true });
  }
}, 10000);
