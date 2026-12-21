// workers-rs identifies a bucket binding by its constructor name.
class R2Bucket {
  #bucket;
  #trace;
  #reads;
  #remaining;

  constructor(bucket, fixture, allowance, trace) {
    this.#bucket = bucket;
    this.#trace = trace;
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
    const record = status => this.#trace({ key, range: { offset: 0, length: read.requested },
      requested: read.requested, returned, status });
    let reader;
    try {
      const object = await this.#bucket.get(key, { range: { offset: 0, length: read.requested } });
      reader = object?.body?.getReader();
      if (!reader || object.size !== read.bytes || read.bytes > read.requested) throw new Error("count_table_object_size");
    } catch (error) {
      await reader?.cancel().catch(() => {});
      await record("failed");
      throw error;
    }

    let started = false;
    const body = new ReadableStream({
      async pull(controller) {
        started = true;
        try {
          const { value, done } = await reader.read();
          if (done) {
            if (returned !== read.bytes) throw new Error("count_table_body_size");
            await record("complete");
            controller.close();
            return;
          }
          returned += value.byteLength;
          if (returned > read.bytes) throw new Error("count_table_body_size");
          controller.enqueue(value);
        } catch (error) {
          await reader.cancel().catch(() => {});
          await record("failed");
          controller.error(error);
        }
      },
      async cancel(reason) {
        started = true;
        try { await reader.cancel(reason); } finally { await record("cancelled"); }
      },
    }, { highWaterMark: 0 });
    // workers-rs distinguishes body objects by the presence of bodyUsed.
    return { size: read.bytes, body, get bodyUsed() { return started || body.locked; } };
  }
}

export { R2Bucket as JoinedTables };
