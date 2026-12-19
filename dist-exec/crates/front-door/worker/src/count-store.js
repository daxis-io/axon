// Worker-side scoped COUNT store adapter (opt-in; entry: count-store-entry.js, config:
// wrangler.count-store.toml). A typed object API for the trusted COUNT control/exchange caller and
// nothing else: NOT an S3 verb surface, NOT a forwarding proxy, no credentials are minted or signed
// here, and TABLES is never bound or read (the fixture is an immutable pre-staged owner object).
//
// What the deployment pins (never the request): the authorized root, the one execution id, the
// CONTROL and OUTPUT bindings, the enforcement owner and the role (coordinator or executor are
// separate entrypoints). A request names only a relative key, which this module classifies into
// exactly one physical area, so no request can pick a bucket, a root, an execution or a role.
//
// The root is the authorized root. Physical keys are `<root><relative key>`. Every execution has a
// commit root `<root>x/<execution>/` (front door `execution_root`), and its coordinator records and
// exchange data sit one level below it, exactly as the object-commit protocol writes them:
//
//   CONTROL  _ops/stop.json                               STOP. Read by both roles, written by none here.
//   CONTROL  _ops/ledger.json                             admission/spend ledger         (coordinator)
//   CONTROL  _ops/count-admission-v1/<owner>/<execution>  the COUNT admission reservation (coordinator
//                                                         create-only/get/head; the owner is the deploy
//                                                         pin, sha256 hex of the enforcement owner)
//   CONTROL  _ops/owners/<execution>                      the owner slot, the execution's generation
//                                                         (coordinator get/head/create/cas)
//   CONTROL  _ops/running/<execution>~<token>             running marker of one generation (coordinator
//                                                         get/head/create/remove). Current only while
//                                                         the slot holds exactly <token>; every other
//                                                         token, an absent or unreadable slot, refuses.
//   CONTROL  _ops/running/<execution>                     pre-upgrade marker (coordinator get/head only;
//                                                         never created or removed here)
//   CONTROL  x/<execution>/_control/<execution>/<rel>     coordinator records   (coordinator rw; executor
//                                                         read and list)
//   OUTPUT   x/<execution>/<execution>/<rel>              exchange data: result, part, receipt, seal
//                                                         (both create and read; bounded list)
//   OUTPUT   _ops/count-read-v1/<execution>               the leaf's one-shot claim (coordinator get/head
//                                                         only; no role may create, CAS or delete it)
//
// Bucket routing matches the inherited SplitStore rule (`is_control_key`: any key with a `_control`
// or `_ops` segment is CONTROL, all others are OUTPUT), with one exception: the leaf writes its claim
// through its own raw OUTPUT binding, not through SplitStore, so the claim stays in OUTPUT.
//
// Keys are plain segments only (`[A-Za-z0-9._=-]`, no escaping, no decoding), with one exception: the
// owner-specific marker's `<execution>~<token>` segment, matched whole. Any key that is not one of the
// shapes above, names another execution or owner, or puts a reserved segment in a free-form tail, is
// out of scope and reaches no bucket. The whole key stays within MAX_KEY_BYTES_V3 (1024).
//
// Operations: get, head, list (bounded, one page, no cursor), create (create-only), cas (strong-ETag
// compare-and-swap), remove (only an owner-specific running marker, bound to its current generation).
// There is no range read, multipart, copy, delete-prefix or overwrite-put: such options are refused as
// unknown fields before any R2 call. `binding()` is the one read-only proof: it answers `bound` with this
// entrypoint's role, root and execution from the pinned configuration (never the request), touches no
// bucket, takes no arguments, and answers `unbound` when the adapter is off.
//
// STOP: every create/cas first HEADs STOP in CONTROL and fails closed (`stopped`, or `stop_unknown` if
// STOP cannot be read). Reads and the running-marker remove are not gated, so status and drain stay
// possible. STOP-then-write is not atomic; STOP is also enforced by the Worker front door and the
// coordinator at their own boundaries (see lib.js `stopRefusal`).
//
// Generation: a marker `<execution>~<token>` is current only while `_ops/owners/<execution>` holds
// exactly `<token>` (the slot is the generation; the token comes from the key, never from the caller's
// identity). Create and remove check the slot first, so a stale or released generation can neither
// start nor delete a marker. The check is a read followed by the write, not one atomic R2 operation;
// the coordinator's own ordering (acquire the slot, then create the marker; delete the marker, then
// release the slot) keeps the slot stable across the window.
//
// Writes use R2 `onlyIf` (create: etagDoesNotMatch "*"; cas: etagMatches <strong etag>), which R2
// evaluates atomically. An R2 exception during a write is returned as `unknown` and is never
// retried here: the caller must observe with head/get. Every result is a plain object with a
// `status`; rejections carry `reason` and make zero R2 writes.
import { validExecutionId } from "./lib.js";

export const MAX_BODY_BYTES = 256 * 1024;
export const MAX_LIST = 100;
const MAX_LIST_PAGES = 4;
const MAX_KEY_BYTES = 512;
const MAX_FULL_KEY_BYTES = 1024;
const HEX_ETAG = /^[0-9a-f]{32}$/;
const ROOT = /^(?:[A-Za-z0-9._=-]+\/)+$/;
const SEGMENT = /^[A-Za-z0-9._=-]+$/;
// An owner token is an alphanumeric, `-` or `_` string (the Rust client's checked_marker_key rule).
const MARKER = /^([A-Za-z0-9_-]+)~([A-Za-z0-9_-]{1,128})$/;
const OWNER_SLOT_MAX_BYTES = 256;
const STOP_KEY = "_ops/stop.json";
const LEDGER_KEY = "_ops/ledger.json";
const ownerSlotKey = (execution) => `_ops/owners/${execution}`;

// role -> area -> allowed operations. Anything absent is refused.
const POLICY = {
  coordinator: {
    stop: ["get", "head"],
    admission: ["get", "head", "create", "cas"],
    reservation: ["get", "head", "create"],
    owner: ["get", "head", "create", "cas"],
    marker: ["get", "head", "create", "remove"],
    legacy: ["get", "head"],
    control: ["get", "head", "list", "create", "cas"],
    exchange: ["get", "head", "list", "create"],
    claim: ["get", "head"],
  },
  executor: {
    stop: ["get", "head"],
    control: ["get", "head", "list"],
    exchange: ["get", "head", "list", "create"],
  },
};
const BUCKET = {
  stop: "CONTROL", admission: "CONTROL", reservation: "CONTROL", owner: "CONTROL", marker: "CONTROL",
  legacy: "CONTROL", control: "CONTROL", exchange: "OUTPUT", claim: "OUTPUT",
};
const WRITES = ["create", "cas"];
const FIELDS = {
  get: ["key"], head: ["key"], remove: ["key"], list: ["prefix", "limit"],
  create: ["key", "body"], cas: ["key", "body", "etag"],
};

const reject = (reason) => ({ status: "rejected", reason });
const hex = (buffer) => [...new Uint8Array(buffer)].map((b) => b.toString(16).padStart(2, "0")).join("");

// Deploy-time configuration, or the reason this adapter is off. Off is the default.
function configure(env, role) {
  if (!POLICY[role]) return { off: "role" };
  if (env?.COUNT_STORE_ENABLED !== "1") return { off: "count_store_disabled" };
  const root = env.COUNT_STORE_ROOT;
  const execution = env.COUNT_STORE_EXECUTION_ID;
  if (typeof root !== "string" || !ROOT.test(root) || root.split("/").some((s) => s === "." || s === ".." || reserved(s))) return { off: "count_store_root_invalid" };
  if (!validExecutionId(execution)) return { off: "count_store_execution_invalid" };
  for (const name of ["CONTROL", "OUTPUT"]) if (typeof env[name]?.head !== "function") return { off: "count_store_binding_missing" };
  if (!/^[0-9a-f]{64}$/.test(env.COUNT_STORE_OWNER_SHA256 ?? "")) return { off: "count_store_owner_invalid" };
  return { root, execution, owner: env.COUNT_STORE_OWNER_SHA256 };
}

const reserved = (segment) => segment === "_ops" || segment === "_control";

// A relative key -> { area, rel }, or null. Only unescaped plain segments: no empty, "." or ".."
// segment, no "%", backslash, NUL/control, leading slash or scheme, so there is nothing to decode.
// The one exception is the owner-specific marker's `<execution>~<token>` segment, matched whole.
function classify(key, execution, owner) {
  if (typeof key !== "string" || new TextEncoder().encode(key).length > MAX_KEY_BYTES) return null;
  const s = key.split("/");
  const runningDir = s.length === 3 && s[0] === "_ops" && s[1] === "running";
  const plain = runningDir && s[2].includes("~") ? s.slice(0, 2) : s;
  if (plain.some((x) => !SEGMENT.test(x) || x === "." || x === "..")) return null;
  if (key === STOP_KEY) return { area: "stop" };
  if (key === LEDGER_KEY) return { area: "admission" };
  if (runningDir) {
    if (s[2] === execution) return { area: "legacy" };
    const m = MARKER.exec(s[2]);
    return m && m[1] === execution ? { area: "marker", token: m[2] } : null;
  }
  if (s[0] === "_ops" && s[1] === "owners" && s.length === 3) return s[2] === execution ? { area: "owner" } : null;
  if (s[0] === "_ops" && s[1] === "count-admission-v1" && s.length === 4) return s[2] === owner && s[3] === execution ? { area: "reservation" } : null;
  if (s[0] === "_ops" && s[1] === "count-read-v1" && s.length === 3) return s[2] === execution ? { area: "claim" } : null;
  // Under this execution's commit root x/<execution>/ only (never another execution's). A free-form
  // tail may never hold a reserved segment: SplitStore would route such a physical key to CONTROL
  // (or it would alias another root's claim or STOP below a nested root).
  if (s[0] === "x" && s[1] === execution && s[2] === "_control" && s[3] === execution && s.length >= 5) {
    return s.slice(4).some(reserved) ? null : { area: "control" };
  }
  if (s[0] === "x" && s[1] === execution && s[2] === execution && s.length >= 4) {
    return s.slice(3).some(reserved) ? null : { area: "exchange" };
  }
  return null;
}

function etagOf(value) {
  return typeof value?.etag === "string" ? value.etag : null;
}

export function makeCountStore(env, role) {
  const cfg = configure(env, role);

  // Validate everything; return a rejection or the resolved target. No R2 access here.
  function plan(op, args) {
    if (cfg.off) return reject(cfg.off);
    if (args === null || typeof args !== "object" || Array.isArray(args)) return reject("bad_request");
    if (Object.keys(args).some((k) => !FIELDS[op].includes(k))) return reject("unsupported_option");
    const isList = op === "list";
    let key = isList ? args.prefix : args.key;
    if (isList) {
      if (typeof key !== "string" || !key.endsWith("/")) return reject("bad_prefix");
      key += "x"; // classify the directory as if it held one object
      const limit = args.limit ?? MAX_LIST;
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIST) return reject("bad_limit");
    }
    const target = classify(key, cfg.execution, cfg.owner);
    if (!target || new TextEncoder().encode(cfg.root + key).length > MAX_FULL_KEY_BYTES) return reject("out_of_scope");
    if (isList && target.area !== "control" && target.area !== "exchange") return reject("out_of_scope");
    if (!POLICY[role][target.area]?.includes(op)) return reject("role_denied");
    if (op === "cas" && (typeof args.etag !== "string" || !HEX_ETAG.test(args.etag))) return reject("bad_etag");
    let bytes;
    if (WRITES.includes(op)) {
      bytes = typeof args.body === "string" ? new TextEncoder().encode(args.body)
        : args.body instanceof Uint8Array ? args.body : null;
      if (!bytes) return reject("bad_body");
      if (bytes.byteLength > MAX_BODY_BYTES) return reject("body_too_large");
    }
    return { target, bytes, bucket: env[BUCKET[target.area]], full: cfg.root + (isList ? args.prefix : args.key) };
  }

  async function stopGate() {
    try {
      return (await env.CONTROL.head(cfg.root + STOP_KEY)) === null ? null : { status: "stopped" };
    } catch {
      return { status: "stop_unknown" };
    }
  }

  // A running marker is current only while the owner slot holds exactly its token. Absent, other
  // (including `released:<token>`), oversized or unreadable slots refuse before any write.
  async function generationGate(token) {
    try {
      const slot = await env.CONTROL.get(cfg.root + ownerSlotKey(cfg.execution));
      if (slot === null || slot.size > OWNER_SLOT_MAX_BYTES) return reject("generation_mismatch");
      const held = new TextDecoder().decode(await slot.arrayBuffer());
      return held === token ? null : reject("generation_mismatch");
    } catch {
      return reject("generation_unknown");
    }
  }

  async function run(op, args) {
    const p = plan(op, args);
    if (p.status) return p;
    const { bucket, full, bytes, target } = p;
    if (WRITES.includes(op)) {
      const blocked = await stopGate();
      if (blocked) return blocked;
    }
    if (target.area === "marker") {
      const stale = await generationGate(target.token);
      if (stale) return stale;
    }
    try {
      if (op === "head" || op === "get") {
        const object = await (op === "head" ? bucket.head(full) : bucket.get(full));
        if (object === null) return { status: "absent" };
        if (object.size > MAX_BODY_BYTES) return { status: "rejected", reason: "object_too_large", size: object.size };
        const out = { status: "ok", etag: etagOf(object), size: object.size };
        if (op === "get") out.body = new Uint8Array(await object.arrayBuffer());
        return out;
      }
      if (op === "list") {
        // Every listed key is re-classified like a point operation: only keys this role may list
        // in the same area as the prefix are exposed (a reserved or aliased key never is). Hidden
        // keys can fill a page, so follow the cursor internally, at most MAX_LIST_PAGES pages.
        const want = args.limit ?? MAX_LIST;
        const cut = cfg.root.length;
        const objects = [];
        let cursor;
        let truncated = false;
        for (let pages = 0; pages < MAX_LIST_PAGES && !truncated; pages++) {
          const page = await bucket.list({ prefix: full, limit: MAX_LIST, cursor });
          for (const o of page.objects) {
            const rel = o.key.slice(cut);
            const t = o.key.startsWith(cfg.root) ? classify(rel, cfg.execution, cfg.owner) : null;
            if (t?.area !== target.area || o.key.length > MAX_FULL_KEY_BYTES) continue;
            if (objects.length === want) { truncated = true; break; }
            objects.push({ key: rel, etag: etagOf(o), size: o.size });
          }
          if (page.truncated !== true) break;
          if (pages === MAX_LIST_PAGES - 1) truncated = true;
          cursor = page.cursor;
        }
        return { status: "ok", truncated, objects };
      }
      if (op === "remove") {
        if (target.area !== "marker") return reject("role_denied");
        await bucket.delete(full);
        return { status: "removed" };
      }
    } catch {
      return { status: "unknown", attempted: true }; // observable, never retried here
    }
    // create / cas: one atomic conditional put.
    const sha256 = hex(await crypto.subtle.digest("SHA-256", bytes));
    const onlyIf = op === "create" ? { etagDoesNotMatch: "*" } : { etagMatches: args.etag };
    let put;
    try {
      put = await bucket.put(full, bytes, { onlyIf, customMetadata: { sha256 } });
    } catch {
      return { status: "unknown", attempted: true };
    }
    if (put !== null) return { status: op === "create" ? "created" : "swapped", etag: etagOf(put), size: bytes.byteLength };
    if (op === "cas") return { status: "stale" };
    // Create lost: a byte-identical earlier create is a duplicate, anything else a conflict.
    try {
      const existing = await bucket.head(full);
      if (existing === null) return { status: "unknown", attempted: true };
      return { status: existing.customMetadata?.sha256 === sha256 ? "duplicate" : "conflict", etag: etagOf(existing) };
    } catch {
      return { status: "unknown", attempted: true };
    }
  }

  // Read-only binding proof for the trusted caller: this entrypoint's role, root and execution come
  // only from the pinned configuration that authorizes every operation above, never from the request.
  // It touches no bucket and takes no arguments; an unbound or disabled adapter answers `unbound`.
  function binding(args) {
    if (args !== undefined && args !== null) return reject("unsupported_option");
    if (cfg.off) return { status: "unbound", reason: cfg.off };
    return { status: "bound", role, root: cfg.root, execution_id: cfg.execution };
  }

  return {
    get: (args) => run("get", args), head: (args) => run("head", args), list: (args) => run("list", args),
    create: (args) => run("create", args), cas: (args) => run("cas", args), remove: (args) => run("remove", args),
    binding,
  };
}
