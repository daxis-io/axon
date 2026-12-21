// workers-rs identifies a bucket binding by its constructor name.
class R2Bucket {
  #bucket;
  #trace;
  #reads;
  #remaining;
  #guard;

  constructor(bucket, fixture, allowance, trace, guard = null) {
    this.#bucket = bucket;
    this.#trace = trace;
    this.#guard = guard;
    this.#reads = new Map(fixture.map(({ key, requested, bytes }) => [key, { requested, bytes }]));
    if (!Number.isSafeInteger(allowance) || allowance < fixture.reduce((sum, read) => sum + read.requested, 0)) {
      throw new Error("count_table_allowance");
    }
    this.#remaining = allowance;
  }

  async get(key, options) {
    const read = this.#reads.get(key);
    const range = options?.range;
    if (!read || range?.offset !== 0 || range?.length !== read.requested ||
        Object.entries(range).some(([name, value]) => !["length", "offset"].includes(name) && value !== undefined) ||
        Object.entries(options).some(([name, value]) => name !== "range" && value !== undefined)) {
      throw new Error("count_table_read_scope");
    }
    if (this.#remaining < read.requested) throw new Error("count_table_allowance");

    this.#remaining -= read.requested;
    this.#reads.delete(key);
    let returned = 0;
    const checked = this.#guard;
    const collected = checked && new Uint8Array(read.bytes);
    const inTime = () => !checked || Date.now() < checked.deadline;
    const event = (status, sha256) => ({ key, requested: read.requested, returned, status, sha256 });
    if (checked && (!inTime() || !await checked.verify(event("issued")) || !inTime())) {
      throw new Error("table_issue_refused");
    }
    const record = status => this.#trace({ key, range: { offset: 0, length: read.requested },
      requested: read.requested, returned, status });
    let reader;
    try {
      const object = await this.#bucket.get(key, { range: { offset: 0, length: read.requested } });
      reader = object?.body?.getReader();
      if (!reader || object.size !== read.bytes || read.bytes > read.requested) throw new Error("count_table_object_size");
    } catch (error) {
      await reader?.cancel().catch(() => {});
      if (checked) await checked.verify(event("failed"));
      await record("failed");
      throw error;
    }

    let started = false;
    const body = new ReadableStream({
      async pull(controller) {
        started = true;
        try {
          if (!inTime()) throw new Error("table_deadline");
          const { value, done } = await reader.read();
          if (!inTime()) throw new Error("table_deadline");
          if (done) {
            if (returned !== read.bytes) throw new Error("count_table_body_size");
            if (checked) {
              const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", collected));
              const sha256 = Array.from(digest, b => b.toString(16).padStart(2, "0")).join("");
              if (!await checked.verify(event("complete", sha256))) throw new Error("table_completion_refused");
            }
            await record("complete");
            controller.close();
            return;
          }
          returned += value.byteLength;
          if (returned > read.bytes) throw new Error("count_table_body_size");
          if (collected) collected.set(value, returned - value.byteLength);
          controller.enqueue(value);
        } catch (error) {
          await reader.cancel().catch(() => {});
          if (checked) await checked.verify(event("failed"));
          await record("failed");
          controller.error(error);
        }
      },
      async cancel(reason) {
        started = true;
        try { await reader.cancel(reason); } finally {
          if (checked) await checked.verify(event("cancelled"));
          await record("cancelled");
        }
      },
    }, { highWaterMark: 0 });
    // workers-rs distinguishes body objects by the presence of bodyUsed.
    return { size: read.bytes, body, get bodyUsed() { return started || body.locked; } };
  }
}

export { R2Bucket as JoinedTables };
