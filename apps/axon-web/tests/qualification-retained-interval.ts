import { appendFile, lstat, readFile, writeFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';

type Drain = Record<string, unknown>;

// The caller keeps its page/session alive until this returns. This is the existing
// process_memory_sampler.py marker protocol, not a second memory measurement path.
export async function retainQualificationSession(
  executionId: string,
  drain: (nonce: string) => Promise<Drain>,
  paths: { markers: string; acks: string; receipt: string },
) {
  const receipt: Record<string, unknown> = { execution_id: executionId };
  const origin = process.hrtime.bigint();
  const writerId = `${process.pid}:${randomUUID()}`;
  const elapsed = () => Number(process.hrtime.bigint() - origin);
  async function marker(event: string) {
    const value = {
      event,
      execution_id: executionId,
      writer_id: writerId,
      emitted_ns: elapsed(),
      ...(event === 'retained_interval_complete' ? { holds_context_until_ack: true } : {}),
    };
    await appendFile(paths.markers, `${JSON.stringify(value)}\n`);
    const deadline = process.hrtime.bigint() + 5_000_000_000n;
    while (process.hrtime.bigint() < deadline) {
      if ((await lstat(paths.acks)).size > 65536) throw new Error('sampler ACK budget exceeded');
      const lines = (await readFile(paths.acks, 'utf8')).split('\n');
      // Ignore an incomplete final write until the next poll.
      lines.pop();
      const matches = lines
        .filter(Boolean)
        .map((line) => JSON.parse(line))
        .filter(
          (ack) =>
            ack.event === value.event &&
            ack.execution_id === executionId &&
            ack.writer_id === writerId &&
            ack.emitted_ns === value.emitted_ns,
        );
      if (matches.length > 1) throw new Error('duplicate sampler acknowledgement');
      if (matches.length === 1) {
        if (!Number.isSafeInteger(matches[0].received_ns) || matches[0].received_ns < 0)
          throw new Error('sampler receipt timestamp missing');
        return;
      }
      await delay(25);
    }
    throw new Error('sampler acknowledgement timeout');
  }
  function checked(value: Drain, nonce: string, first?: Drain) {
    if (
      value.nonce !== nonce ||
      value.drained !== true ||
      !Number.isSafeInteger(value.generation) ||
      (value.generation as number) < 1 ||
      !Number.isSafeInteger(value.activity) ||
      (value.activity as number) < 0 ||
      (first && (value.generation !== first.generation || value.activity !== first.activity))
    )
      throw new Error('session unavailable or changed during retained sampling');
    return value;
  }
  try {
    if (!/^[A-Za-z0-9_:-]{1,256}$/.test(executionId)) throw new Error('invalid retained execution');
    const identities = await Promise.all([paths.markers, paths.acks].map((path) => lstat(path)));
    if (identities[0].dev === identities[1].dev && identities[0].ino === identities[1].ino)
      throw new Error('distinct sampler files required');
    for (const info of identities) {
      if (!info.isFile()) throw new Error('sampler requires existing regular marker and ACK files');
    }
    const first = await drain('retained_start');
    receipt.first = first;
    checked(first, 'retained_start');
    await marker('terminal_cleanup_complete');
    const start = process.hrtime.bigint();
    while (process.hrtime.bigint() - start < 5_000_000_000n) await delay(50);
    const last = await drain('retained_end');
    receipt.last = last;
    checked(last, 'retained_end', first);
    await marker('retained_interval_complete');
    const post_ack = await drain('retained_ack');
    receipt.post_ack = post_ack;
    checked(post_ack, 'retained_ack', first);
    receipt.status = 'observed_not_methodology_accepted';
    return { first, last, post_ack };
  } catch (error) {
    receipt.error = String(error);
    throw error;
  } finally {
    await writeFile(paths.receipt, `${JSON.stringify(receipt, null, 2)}\n`, { flag: 'wx' });
  }
}
