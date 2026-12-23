import { WorkerEntrypoint } from "cloudflare:workers";

export const MAX_PARTS = 128;
export const MAX_PART_BYTES = 8 * 1024 * 1024;

export const refuse = (error) => ({ ok: false, error });
export const string = (max) => (value) => typeof value === "string" && value.length > 0
  && value.length <= max && value.isWellFormed() && !value.includes("\0")
  && new TextEncoder().encode(value).length <= max;
const id = string(256);
const between = (value, min, max) => Number.isSafeInteger(value) && value >= min && value <= max;
export const partNumber = (value) => between(value, 0, MAX_PARTS - 1);
export const partSize = (value) => between(value, 1, MAX_PART_BYTES);
export const partCount = (value) => between(value, 1, MAX_PARTS);
export const totalSize = (value) => between(value, 1, MAX_PARTS * MAX_PART_BYTES);
export const checksum = (value) => typeof value === "string" && value.length === 64 && /^[0-9a-f]{64}$/.test(value);

const partKey = (job, number) => `results/${job}/${String(number).padStart(6, "0")}`;
const sha256Of = async (bytes) => new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)).toHex();
const ask = (env, op, args) => env.AUTHORITY.getByName("authority").request({ ...args, protocol: 1, op });

async function create(bucket, key, bytes, sha256, lease) {
  let timeout;
  try {
    const pending = bucket.put(key, bytes, { onlyIf: new Headers({ "If-None-Match": "*" }), sha256 });
    return await Promise.race([
      pending,
      new Promise((resolve) => { timeout = setTimeout(() => { lease.abandoned = true; resolve(null); }, 30_000); }),
    ]);
  } catch {
    return null;
  } finally {
    clearTimeout(timeout);
  }
}

async function verifiedBytes(object, size, sha256, lease) {
  if (!object || object.size !== size) return null;
  const reader = object.body.getReader();
  const bytes = new Uint8Array(size);
  const cancel = () => { void reader.cancel().catch(() => {}); };
  lease.signal.addEventListener("abort", cancel, { once: true });
  let used = 0;
  try {
    for (;;) {
      lease.check();
      const { done, value } = await reader.read();
      if (done) break;
      if (value.byteLength > size - used) {
        cancel();
        return null;
      }
      bytes.set(value, used);
      used += value.byteLength;
    }
    lease.check();
    return used === size && await sha256Of(bytes) === sha256 ? bytes : null;
  } finally {
    lease.signal.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
}

const uploads = new Set();
const reads = new Set();
const SLOT_MS = 60_000;

async function withSlot(slots, run, unavailable) {
  const now = Date.now();
  for (const lease of slots) {
    if (lease.expires <= now) {
      lease.abort();
      slots.delete(lease);
    }
  }
  if (slots.size >= 2) return refuse("busy");
  const controller = new AbortController();
  const lease = {
    expires: now + SLOT_MS,
    signal: controller.signal,
    abort: () => controller.abort(),
    check() {
      if (Date.now() >= this.expires) this.abort();
      this.signal.throwIfAborted();
    },
  };
  slots.add(lease);
  let timeout;
  try {
    return await Promise.race([
      run(lease),
      new Promise((resolve) => {
        timeout = setTimeout(() => {
          lease.abort();
          resolve(refuse(unavailable));
        }, SLOT_MS);
      }),
    ]);
  } finally {
    clearTimeout(timeout);
    // An ambiguous PUT only leaves a timestamp locally. No request buffers are kept in the pool.
    if (!lease.abandoned) slots.delete(lease);
  }
}

export function withUpload(run) {
  return withSlot(uploads, run, "unknown");
}

export async function storePart(env, attempt, number, sha256, bytes, lease) {
  if (!partNumber(number) || !checksum(sha256)
    || !(bytes instanceof ArrayBuffer || bytes instanceof Uint8Array) || !partSize(bytes.byteLength)) {
    return refuse("invalid_request");
  }
  if (await sha256Of(bytes) !== sha256) return refuse("invalid_request");
  try {
    lease.check();
    const debit = await ask(env, "debit", { ...attempt, kind: "upload", units: 1 });
    if (!debit.ok) return debit;
    lease.check();

    // The debit authorizes this send. Recording checks the fence again after R2 I/O.
    const key = partKey(attempt.job, number);
    const bucket = env.RESULTS;
    const written = await create(bucket, key, bytes, sha256, lease);
    lease.check();
    if (!written) {
      const active = await ask(env, "bind", attempt);
      if (!active.ok) return active;
      lease.check();
      const existing = await bucket.get(key);
      if (!existing) return refuse("unknown");
      lease.check();
      if (!await verifiedBytes(existing, bytes.byteLength, sha256, lease)) return refuse("part_conflict");
    }
    lease.check();
    return await ask(env, "recordPart", { ...attempt, number, sha256, size: bytes.byteLength });
  } catch {
    return refuse("unknown");
  }
}

export class ResultReader extends WorkerEntrypoint {
  async describe(tenant, principal, job) {
    if (![tenant, principal, job].every(id)) return refuse("not_found");
    try {
      return await ask(this.env, "manifest", { tenant, principal, job });
    } catch {
      return refuse("unavailable");
    }
  }

  read(tenant, principal, job, number) {
    return withSlot(reads, async (lease) => {
      try {
        const manifest = await this.describe(tenant, principal, job);
        if (!manifest.ok) return manifest;
        if (!partNumber(number) || number >= manifest.parts.length) return refuse("no_such_part");
        lease.check();
        const part = manifest.parts[number];
        const object = await this.env.RESULTS.get(partKey(job, part.number));
        if (!object) return refuse("part_missing");
        lease.check();
        const bytes = await verifiedBytes(object, part.size, part.sha256, lease);
        lease.check();
        return bytes ? { ok: true, bytes: bytes.buffer } : refuse("part_corrupt");
      } catch {
        return refuse("unavailable");
      }
    }, "unavailable");
  }
}
