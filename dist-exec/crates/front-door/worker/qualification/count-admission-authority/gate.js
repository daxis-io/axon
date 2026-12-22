// Qualification-only coordinator admission composition: the pinned scoped COUNT Store's own scope,
// role and body checks, then the merged CountLifecycle authority, then one create-only R2 PUT and an
// exact readback. Nothing imports this module, no production wrangler config binds it, and src/ does
// not change. The pinned Store (fixtures/count-store-239e5833) is never edited: its create() runs every
// check and returns durable_authority_required before any bucket access, and this gate performs the
// write only after that verdict. A verdict of anything else refuses with zero writes.
import { makeCountStore } from "./fixtures/count-store-239e5833/count-store.js";

const encoder = new TextEncoder();
export const WRITE_REFUSED = "durable_authority_required";
// The lifecycle keys executions by a 64-hex digest. The Store id stays "q-1"; this derivation is the
// explicit, stable mapping, persisted in every operation row.
const EXECUTION_DOMAIN = "count-store-execution-v1\n";
const OPERATION_DOMAIN = "count-admission-v1";

const hex = (buffer) => Array.from(new Uint8Array(buffer), (b) => b.toString(16).padStart(2, "0")).join("");
export const sha256Hex = async (bytes) => hex(await crypto.subtle.digest("SHA-256", bytes));

// Counts every R2 mutation attempt that reaches the bucket, including refused conditional PUTs.
export function countingBucket(bucket, counts) {
  return {
    head: (key) => bucket.head(key),
    get: (key, options) => bucket.get(key, options),
    list: (options) => bucket.list(options),
    put: (key, value, options) => { counts.puts++; return bucket.put(key, value, options); },
    delete: (key) => { counts.deletes++; return bucket.delete(key); },
  };
}

export function scopedEnv(env, counts) {
  return { ...env, CONTROL: countingBucket(env.CONTROL, counts) };
}

// The relative key of this deployment's one reservation (object-commit: `_ops/count-admission-v1/<owner>/<execution>`).
export const reservationKey = (env) => `_ops/count-admission-v1/${env.COUNT_STORE_OWNER_SHA256}/${env.COUNT_STORE_EXECUTION_ID}`;

export async function operationOf(env, key, bytes) {
  const objectKey = env.COUNT_STORE_ROOT + key;
  const record = await sha256Hex(bytes);
  const executionId = await sha256Hex(encoder.encode(EXECUTION_DOMAIN + env.COUNT_STORE_EXECUTION_ID));
  const operationId = await sha256Hex(encoder.encode(JSON.stringify([
    OPERATION_DOMAIN, env.COUNT_STORE_OWNER_SHA256, env.COUNT_STORE_EXECUTION_ID, objectKey, record, bytes.byteLength,
  ])));
  return {
    operation_id: operationId, action: "publish", execution_id: executionId,
    key: objectKey, record_sha256: record, bytes: bytes.byteLength,
  };
}

export function lifecycleStub(env, name = env.COUNT_LIFECYCLE_SCOPE) {
  return env.COUNT_LIFECYCLE.getByName(name);
}

// The authority's observation of the persisted receipt key, taken by the Durable Object itself (see
// harness.mjs), never supplied by a caller. `provenance` is the operation id carried in the object's
// custom metadata, written atomically with the object by our own conditional PUT. Absence and a foreign
// object are observations; only the verifier decides what they settle.
export async function observeReceipt(bucket, row) {
  const object = await bucket.get(row.object_key);
  if (object === null) return { operation_id: row.operation_id, observed: "absent" };
  const bytes = new Uint8Array(await object.arrayBuffer());
  return {
    operation_id: row.operation_id, observed: "present", key: row.object_key,
    sha256: await sha256Hex(bytes), bytes: bytes.byteLength, etag: object.etag,
    provenance: object.customMetadata?.operation ?? null,
  };
}

// Verifier for the publish action. It checks the readback against the frozen persisted identity and
// refuses evidence for another operation. Settlement needs the exact bytes AND this operation's
// provenance: an object with the same bytes but no provenance is someone else's receipt (a pre-existing
// identical object, for example) and blocks. Absence blocks too: a late PUT can still land. A collision
// claim (recordCollision, which the Durable Object alone issues) can only block.
export const verifier = {
  async settle(identity, evidence) {
    if (evidence?.operation_id !== identity.operation_id) return null;
    if (evidence.observed === "absent") return { outcome: "absent" };
    if (evidence.observed === "collision") return { outcome: "ambiguous" };
    if (evidence.observed !== "present") return null;
    if (evidence.key !== identity.object_key) return null;
    const ours = evidence.provenance === identity.operation_id;
    if (ours && evidence.sha256 === identity.record_sha256 && evidence.bytes === identity.bytes) {
      return { outcome: "settled", result: { key: identity.object_key, sha256: evidence.sha256, bytes: evidence.bytes, etag: evidence.etag } };
    }
    return { outcome: "ambiguous" };
  },
  async resume(identity, evidence) {
    return { publicationFenced: evidence.fence === true, providerDrained: evidence.drain === true };
  },
};

function statusOf(settled) {
  if (settled.ok !== true) return { status: "refused", stage: "settlement", reason: settled.error };
  if (settled.state === "settled") return { status: "settled", state: "settled", disposition: settled.disposition, receipt: settled.result };
  return { status: "blocked", state: settled.state, reason: settled.reason ?? null };
}

// The caller carries no evidence: the Durable Object observes the receipt itself (harness.mjs).
async function settleWith(stub, { epoch, generation, operation }) {
  return statusOf(await stub.settleOperation({ epoch, generation, operation }));
}

// The durable row, read at the bucket-call boundary. The PUT is permitted only for a row that is
// pending, unfenced and carries exactly this operation's identity in this epoch and generation.
function sameDurable(durable, operation, epoch, generation) {
  return durable?.ok === true && durable.state === "pending" && durable.collision === false &&
    durable.epoch === epoch && durable.generation === generation && durable.action === operation.action &&
    durable.execution_id === operation.execution_id && durable.object_key === operation.key &&
    durable.record_sha256 === operation.record_sha256 && durable.bytes === operation.bytes &&
    durable.operation_id === operation.operation_id;
}

// The coordinator's create-only admission of one reservation receipt.
//   fault (qualification-only injection, each labelled by where it acts):
//     crash-before-put                 pre-bucket: the process is gone after registration; no bucket call
//     pre-bucket-throw                 pre-bucket: a synthetic transport error before any bucket call
//     crash-after-collision-observed   post-bucket: R2 refused the PUT, the process is gone before recording
//     lose-response-after-put          post-bucket: the real PUT landed, its response is lost
export async function admit(env, counts, { key, body, epoch, generation, fault = null, beforePut, writer }) {
  if (!env.COUNT_LIFECYCLE_SCOPE || !env.COUNT_LIFECYCLE) return { status: "refused", stage: "authority", reason: "authority_unwired", writes: counts.puts };
  const store = makeCountStore(scopedEnv(env, counts), "coordinator");
  const verdict = await store.create({ key, body });
  if (verdict.reason !== WRITE_REFUSED) {
    return { status: "refused", stage: "scope", reason: verdict.reason ?? verdict.status, writes: counts.puts };
  }
  // The Store accepts any coordinator-creatable key (owner slot, markers, exchange). This gate writes
  // exactly one shape: the reservation of the pinned owner and execution.
  if (key !== reservationKey(env)) {
    return { status: "refused", stage: "scope", reason: "not_the_reservation", writes: counts.puts };
  }
  const bytes = encoder.encode(body);
  const operation = await operationOf(env, key, bytes);
  const stub = lifecycleStub(env);
  const granted = writer
    ? await stub.registerWriterReservation({ epoch, generation, operation }, writer)
    : await stub.registerOperation({ epoch, generation, operation });
  if (granted.ok !== true) {
    return { status: "refused", stage: "authority", reason: granted.error, writes: counts.puts };
  }
  if (granted.disposition !== "dispatch") {
    return { status: "tracked", state: granted.state, reason: granted.reason ?? null, writes: counts.puts };
  }
  if (beforePut) await beforePut();
  if (fault === "crash-before-put") return { status: "crashed", stage: "before-put", state: "pending", writes: counts.puts };

  // Boundary: the bucket call is permitted only against the exact durable pending identity, read here.
  const requested = { operation_id: operation.operation_id };
  const boundary = writer ? await stub.durableWriterReservation(requested) : await stub.durableIdentity(requested);
  if (!sameDurable(boundary, operation, epoch, generation) ||
      (writer && JSON.stringify(boundary.writer) !== JSON.stringify(writer))) {
    return { status: "refused", stage: "boundary", reason: "identity_not_pending", writes: counts.puts, boundary };
  }

  let landed;
  try {
    if (fault === "pre-bucket-throw") throw new Error("injected transport failure before the bucket call");
    // The single create-only PUT of this operation, with its provenance. countingBucket records the attempt.
    landed = await countingBucket(env.CONTROL, counts).put(operation.key, bytes, {
      onlyIf: { etagDoesNotMatch: "*" },
      customMetadata: { operation: operation.operation_id },
    });
  } catch {
    return { status: "unknown", stage: "put", state: "pending", writes: counts.puts, boundary };
  }

  if (landed === null) {
    // R2 refused the create-only PUT: the key already held an object, identical or not. That is a
    // definitive collision, not our write, and it is recorded as a fail-closed outcome.
    if (fault === "crash-after-collision-observed") {
      return { status: "crashed", stage: "after-collision-observed", state: "pending", writes: counts.puts, boundary };
    }
    const recorded = await stub.recordCollision({ epoch, generation, operation });
    return {
      status: "collision", stage: "bucket", reason: "collision", recorded: recorded.ok === true,
      state: recorded.ok === true ? recorded.state : "pending", writes: counts.puts, boundary,
    };
  }
  if (fault === "lose-response-after-put") return { status: "crashed", stage: "after-put", state: "pending", writes: counts.puts, boundary };
  const settled = await settleWith(stub, { epoch, generation, operation });
  return { ...settled, created: landed !== null, writes: counts.puts, boundary };
}

// Recovery of a registered operation: the same derivation, no PUT. A row that was never granted
// settles only from its own readback; an unknown row is refused by the lifecycle.
export async function reconcile(env, counts, { key, body, epoch, generation }) {
  if (key !== reservationKey(env)) {
    return { status: "refused", stage: "scope", reason: "not_the_reservation", writes: counts.puts };
  }
  const operation = await operationOf(env, key, encoder.encode(body));
  return { ...(await settleWith(lifecycleStub(env), { epoch, generation, operation })), writes: counts.puts };
}
