// Worker-side scoped COUNT store adapter (opt-in; entry: count-store-entry.js, config:
// wrangler.count-store.toml). A typed object API for the trusted COUNT control/exchange caller and
// nothing else: NOT an S3 verb surface, NOT a forwarding proxy, no credentials are minted or signed
// here, and TABLES is never bound or read (the fixture is an immutable pre-staged owner object).
//
// PREPARATORY SLICE. Every mutation (create, cas, remove) is refused with `durable_authority_required`
// before any bucket access, for every role, whatever the STOP state. The reads that the caller needs
// (get, head, bounded list, STOP status, the generation-bound marker read) and the read-only binding
// proof stay live. The refusal is not a flag: the write path is removed, and it returns only when a
// durable authority orders (a) the STOP record against each writer and (b) the owner-slot and
// running-marker transitions, including unresolved writes. An in-memory lock or a HEAD before a PUT is
// not that authority: STOP-then-PUT lets a commit land after STOP is set, and a slot read followed by a
// marker mutation lets a release, reacquire or delayed same-token mutation slip between them.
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
//   CONTROL  _ops/count-admission-v1/<owner>/<execution>  the COUNT admission reservation (coordinator)
//   CONTROL  _ops/owners/<execution>                      the owner slot, the execution's generation
//   CONTROL  _ops/running/<execution>~<token>             running marker of one generation. Readable only
//                                                         while the owner slot holds exactly <token>
//                                                         (byte for byte).
//   CONTROL  _ops/running/<execution>                     pre-upgrade marker (coordinator get/head only)
//   CONTROL  x/<execution>/_control/<execution>/<rel>     coordinator records   (coordinator; executor read)
//   OUTPUT   x/<execution>/<execution>/<rel>              exchange data: result, part, receipt, seal
//                                                         (executor and coordinator read and list)
//   OUTPUT   _ops/count-read-v1/<execution>               the leaf's one-shot claim (coordinator get/head
//                                                         only; no role may create, CAS or delete it)
//
// Bucket routing matches the inherited SplitStore rule (`is_control_key`: any key with a `_control`
// or `_ops` segment is CONTROL, all others are OUTPUT), with one exception: the leaf writes its claim
// through its own raw OUTPUT binding, not through SplitStore, so the claim stays in OUTPUT.
//
// Overlap between pins. Every producer key under a root begins with one of the first segments in
// PRODUCER_FIRST_SEGMENTS (`x` or `_ops`). So if no root contains such a segment, two pins with
// different roots can never share a physical key: a root R2 that extends R1 would have to begin with
// the first segment of the producer key that follows R1, which is excluded. Two pins with the same
// root and the same execution are the same execution, and only the deployment's pin allocation can
// tell them apart; that check is required before any write is re-enabled.
//
// Keys are plain segments only (`[A-Za-z0-9._=-]`, no escaping, no decoding), with one exception: the
// owner-specific marker's `<execution>~<token>` segment, matched whole. Any key that is not one of the
// shapes above, names another execution or owner, or puts a reserved segment in a free-form tail, is
// out of scope and reaches no bucket. The whole key stays within MAX_KEY_BYTES_V3 (1024).
//
// Operations served: get, head, list (bounded, one page, no cursor), and binding. There is no range
// read, multipart, copy, delete-prefix or overwrite-put: such options are refused as unknown fields
// before any R2 call. `binding()` takes no arguments, touches no bucket, and answers `bound` with this
// entrypoint's role, root and execution from the pinned configuration (never the request), or
// `unbound` when the adapter is off.
//
// Marker reads are generation-bound: a marker `<execution>~<token>` is served only while
// `_ops/owners/<execution>` holds exactly the bytes of `<token>`. Absent, other, released, oversized or
// unreadable slots refuse; the comparison is on raw bytes (no decoding, no BOM stripping).
import { validExecutionId } from "./lib.js";

export const MAX_BODY_BYTES = 256 * 1024;
export const MAX_LIST = 100;
const MAX_LIST_PAGES = 4;
const MAX_KEY_BYTES = 512;
const MAX_FULL_KEY_BYTES = 1024;
const ROOT = /^(?:[A-Za-z0-9._=-]+\/)+$/;
const SEGMENT = /^[A-Za-z0-9._=-]+$/;
// An owner token is an alphanumeric, `-` or `_` string (the Rust client's checked_marker_key rule).
const MARKER = /^([A-Za-z0-9_-]+)~([A-Za-z0-9_-]{1,128})$/;
const OWNER_SLOT_MAX_BYTES = 256;
const STOP_KEY = "_ops/stop.json";
const LEDGER_KEY = "_ops/ledger.json";
const WRITE_REFUSED = "durable_authority_required";
// The first segment of every producer key below a root (the execution commit root, or the operational
// records). No root may contain one, which is what keeps pins with different roots disjoint.
const PRODUCER_FIRST_SEGMENTS = ["x", "_ops"];
const ownerSlotKey = (execution) => `_ops/owners/${execution}`;

// role -> area -> operations the role would need once writes are re-enabled. Reads are live now;
// every mutation is refused by plan() before any bucket access, whatever this table says.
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
const MUTATIONS = ["create", "cas", "remove"];
const FIELDS = {
  get: ["key"], head: ["key"], remove: ["key"], list: ["prefix", "limit"],
  create: ["key", "body"], cas: ["key", "body", "etag"],
};

const reject = (reason) => ({ status: "rejected", reason });
const encoder = new TextEncoder();
const HEX_ETAG = /^[0-9a-f]{32}$/;

// Deploy-time configuration, or the reason this adapter is off. Off is the default.
function configure(env, role) {
  if (!POLICY[role]) return { off: "role" };
  if (env?.COUNT_STORE_ENABLED !== "1") return { off: "count_store_disabled" };
  const root = env.COUNT_STORE_ROOT;
  const execution = env.COUNT_STORE_EXECUTION_ID;
  if (typeof root !== "string" || !ROOT.test(root) || root.split("/").some((s) => s === "." || s === ".." || reserved(s) || PRODUCER_FIRST_SEGMENTS.includes(s))) {
    return { off: "count_store_root_invalid" };
  }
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
  if (typeof key !== "string" || encoder.encode(key).length > MAX_KEY_BYTES) return null;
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

// Raw byte equality: no text decoding, so a BOM or any other byte is significant.
function sameBytes(a, b) {
  if (a.byteLength !== b.byteLength) return false;
  for (let i = 0; i < a.byteLength; i++) if (a[i] !== b[i]) return false;
  return true;
}

function etagOf(value) {
  return typeof value?.etag === "string" ? value.etag : null;
}

export function makeCountStore(env, role) {
  const cfg = configure(env, role);

  // Validate everything; return a rejection or the resolved read target. No R2 access here. A
  // mutation is refused here, after its validation, so a malformed request keeps its own reason.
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
    if (!target || encoder.encode(cfg.root + key).length > MAX_FULL_KEY_BYTES) return reject("out_of_scope");
    if (isList && target.area !== "control" && target.area !== "exchange") return reject("out_of_scope");
    if (!POLICY[role][target.area]?.includes(op)) return reject("role_denied");
    if (op === "cas" && (typeof args.etag !== "string" || !HEX_ETAG.test(args.etag))) return reject("bad_etag");
    if (op === "create" || op === "cas") {
      const bytes = typeof args.body === "string" ? encoder.encode(args.body)
        : args.body instanceof Uint8Array ? args.body : null;
      if (!bytes) return reject("bad_body");
      if (bytes.byteLength > MAX_BODY_BYTES) return reject("body_too_large");
    }
    if (MUTATIONS.includes(op)) return reject(WRITE_REFUSED);
    return { target, bucket: env[BUCKET[target.area]], full: cfg.root + (isList ? args.prefix : args.key) };
  }

  // A marker is served only while the owner slot holds exactly its token's bytes. Absent, other
  // (including `released:<token>`), oversized or unreadable slots refuse.
  async function generationGate(token) {
    try {
      const slot = await env.CONTROL.get(cfg.root + ownerSlotKey(cfg.execution));
      if (slot === null || slot.size > OWNER_SLOT_MAX_BYTES) return reject("generation_mismatch");
      const held = new Uint8Array(await slot.arrayBuffer());
      return sameBytes(held, encoder.encode(token)) ? null : reject("generation_mismatch");
    } catch {
      return reject("generation_unknown");
    }
  }

  async function run(op, args) {
    const p = plan(op, args);
    if (p.status) return p;
    const { bucket, full, target } = p;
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
    } catch {
      return { status: "unknown", attempted: true };
    }
  }

  // Read-only binding proof for the trusted caller: role, root and execution come only from the
  // pinned configuration, never from the request. No bucket access; any argument is refused.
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
