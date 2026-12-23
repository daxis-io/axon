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

async function create(bucket, key, bytes, sha256, track) {
  let timeout;
  try {
    const pending = bucket.put(key, bytes, { onlyIf: new Headers({ "If-None-Match": "*" }), sha256 });
    track(pending);
    return await Promise.race([
      pending,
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

let uploads = 0;
let reads = 0;

export async function withUpload(run) {
  if (uploads >= 2) return refuse("busy");
  uploads++;
  let pending;
  const release = () => { uploads--; };
  try {
    return await run((send) => { pending = send; });
  } finally {
    // A timed-out PUT can still retain the uploaded bytes.
    if (pending) void pending.then(release, release);
    else release();
  }
}

export async function storePart(env, attempt, number, sha256, bytes, track) {
  if (!partNumber(number) || !checksum(sha256)
    || !(bytes instanceof ArrayBuffer || bytes instanceof Uint8Array) || !partSize(bytes.byteLength)) {
    return refuse("invalid_request");
  }
  if (await sha256Of(bytes) !== sha256) return refuse("invalid_request");
  try {
    const debit = await ask(env, "debit", { ...attempt, kind: "upload", units: 1 });
    if (!debit.ok) return debit;

    // The debit authorizes this send. Recording checks the fence again after R2 I/O.
    const key = partKey(attempt.job, number);
    const bucket = env.RESULTS;
    const written = await create(bucket, key, bytes, sha256, track);
    if (!written) {
      const active = await ask(env, "bind", attempt);
      if (!active.ok) return active;
      const existing = await bucket.get(key);
      if (!existing) return refuse("unknown");
      if (!await verifiedBytes(existing, bytes.byteLength, sha256)) return refuse("part_conflict");
    }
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

  async read(tenant, principal, job, number) {
    if (reads >= 4) return refuse("busy");
    reads++;
    try {
      const manifest = await this.describe(tenant, principal, job);
      if (!manifest.ok) return manifest;
      if (!partNumber(number) || number >= manifest.parts.length) return refuse("no_such_part");
      const part = manifest.parts[number];
      const object = await this.env.RESULTS.get(partKey(job, part.number));
      if (!object) return refuse("part_missing");
      const bytes = await verifiedBytes(object, part.size, part.sha256);
      return bytes ? { ok: true, bytes } : refuse("part_corrupt");
    } catch {
      return refuse("unavailable");
    } finally {
      reads--;
    }
  }
}
