import { WorkerEntrypoint } from "cloudflare:workers";

const MAX_PARTS = 1000;
const MAX_PART_BYTES = 8 * 1024 * 1024;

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
const ask = (env, op, args) => env.AUTHORITY.getByName("authority").request({ protocol: 1, op, ...args });

async function create(bucket, key, bytes, sha256) {
  let timeout;
  try {
    return await Promise.race([
      bucket.put(key, bytes, { onlyIf: new Headers({ "If-None-Match": "*" }), sha256 }),
      new Promise((resolve) => { timeout = setTimeout(() => resolve(null), 30_000); }),
    ]);
  } catch {
    return null;
  } finally {
    clearTimeout(timeout);
  }
}

async function verifiedBytes(object, size, sha256) {
  if (!object || object.size !== size) return null;
  const bytes = await object.arrayBuffer();
  return bytes.byteLength === size && await sha256Of(bytes) === sha256 ? bytes : null;
}

export class ResultStore extends WorkerEntrypoint {
  async put(job, token, boot, number, sha256, input) {
    if (![job, token, boot].every(id) || !partNumber(number) || !checksum(sha256)
      || !(input instanceof ArrayBuffer || input instanceof Uint8Array) || !partSize(input.byteLength)) {
      return refuse("invalid_request");
    }
    const bytes = input.slice(0);
    if (await sha256Of(bytes) !== sha256) return refuse("invalid_request");
    const attempt = { job, token, boot };
    try {
      const debit = await ask(this.env, "debit", { ...attempt, kind: "upload", units: 1 });
      if (!debit.ok) return debit;

      // The debit authorizes this send. Recording checks the fence again after R2 I/O.
      const key = partKey(job, number);
      const bucket = this.env.RESULTS;
      const written = await create(bucket, key, bytes, sha256);
      if (!written) {
        const existing = await bucket.get(key);
        if (!existing) return refuse("unknown");
        if (!await verifiedBytes(existing, bytes.byteLength, sha256)) return refuse("part_conflict");
      }
      return await ask(this.env, "recordPart", { ...attempt, number, sha256, size: bytes.byteLength });
    } catch {
      return refuse("unknown");
    }
  }

  publish(job, token, boot, count, totalBytes) {
    if (![job, token, boot].every(id) || !partCount(count) || !totalSize(totalBytes)) {
      return refuse("invalid_request");
    }
    return ask(this.env, "publish", { job, token, boot, count, totalBytes });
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

  async read(tenant, principal, job, number) {
    const manifest = await this.describe(tenant, principal, job);
    if (!manifest.ok) return manifest;
    if (!partNumber(number) || number >= manifest.parts.length) return refuse("no_such_part");
    const part = manifest.parts[number];
    try {
      const object = await this.env.RESULTS.get(partKey(job, part.number));
      if (!object) return refuse("part_missing");
      const bytes = await verifiedBytes(object, part.size, part.sha256);
      return bytes ? { ok: true, bytes } : refuse("part_corrupt");
    } catch {
      return refuse("unavailable");
    }
  }
}
