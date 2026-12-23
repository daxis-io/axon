// Offline only. The execution journal lives in the same DO as admission, STOP and the spent grant.
import { WorkerEntrypoint } from "cloudflare:workers";
import { CountControlAuthority as Harness } from "../count-control-authority/harness.mjs";
import { controlConfig } from "../../src/count-control-authority.js";
import { makeCountStore } from "../count-admission-authority/fixtures/count-store-239e5833/count-store.js";
import { sha256Hex } from "../count-admission-authority/gate.js";
import { executionJournal } from "../count-admission-authority/execution-probe.mjs";
import { joinedEffect, leafPut, submit } from "../count-admission-authority/joined-dispatch.mjs";
import { authorizeNative, bytes, exactSnapshot, exchangeComplete, exchangeGet, exchangeJournal,
  exchangePut, fields, initializeExchange, parse, reject, same, tableRead } from "../count-admission-authority/joined-exchange.mjs";
export { default, CountControlCoordinator, CountControlDispatch, CountControlOperator, CountControlStop }
  from "../count-control-authority/harness.mjs";

const encode = value => new TextEncoder().encode(value);
const refused = () => reject("publication_scope");
const stub = env => env.COUNT_CONTROL_AUTHORITY.getByName(env.COUNT_CONTROL_SCOPE);

export class PublicationLeaf extends WorkerEntrypoint {
  authorize(body, allocation) { return stub(this.env).authorizeAttempt(body, allocation); }
  table(allocation, event) { return stub(this.env).table(allocation, event); }
  put(key, body, options, allocation) { return stub(this.env).putPart(key, body, options, allocation); }
}

// Exercise refusals with the real part bytes while its grant is live, before the valid create.
export class ProbedPublicationLeaf extends PublicationLeaf {
  async put(key, body, options, allocation) {
    if (key.endsWith(".aggstate")) {
      const denials = {
        attempt: await super.put(key.replace("/f1-i1/", "/f1-i2/"), body, options, allocation),
        allocation: await super.put(key, body, options, allocation + "0"),
        overwrite: await super.put(key, body, { onlyIf: { etagMatches: "*" } }, allocation),
        size: await super.put(key, new Uint8Array(65537), options, allocation),
      };
      await this.env.PROBES.fetch("http://trace/refusals", { method: "POST", body: JSON.stringify(denials) });
    }
    return super.put(key, body, options, allocation);
  }
}

function scoped(env, headers) {
  return headers.get("x-axon-count-root") === env.COUNT_STORE_ROOT &&
    headers.get("x-axon-count-execution") === env.COUNT_CONTROL_EXECUTION_ID;
}

export class PublicationCoordinator extends WorkerEntrypoint {
  async fetch(request) {
    const { headers } = request;
    if (!scoped(this.env, headers) || headers.get("x-axon-count-owner") !== this.env.COUNT_STORE_OWNER_SHA256 ||
        headers.get("x-axon-count-capture") !== "1" ||
        headers.get("x-axon-count-capture-manifest") !== this.env.MANIFEST) return Response.json(refused());
    const wire = await request.json();
    const nonce = headers.get("x-axon-count-execution-nonce");
    if (nonce === null) return Response.json(await stub(this.env).phase(wire));
    if (headers.get("x-leaf-shared-secret") !== this.env.LEAF_SHARED_SECRET) return Response.json(refused());
    return Response.json(await stub(this.env).coordinator(nonce, wire));
  }
}

export class PublicationReducer extends WorkerEntrypoint {
  authorize(body) { return stub(this.env).native(body); }
  async fetch(request) {
    const { headers } = request;
    if (!scoped(this.env, headers) || headers.get("x-axon-count-reducer-caller") !== this.env.REDUCER_CALLER) {
      return Response.json(refused());
    }
    return Response.json(await stub(this.env).native(await request.json(), headers.get("x-axon-count-reducer-task")));
  }
}

export class CountControlAuthority extends Harness {
  #scope;
  #store;
  constructor(ctx, env) {
    super(ctx, env);
    this.#scope = { root: env.COUNT_CONTROL_SCOPE, prefix: env.COUNT_STORE_ROOT, execution: env.COUNT_CONTROL_EXECUTION_ID };
    this.#store = makeCountStore(this.env, "coordinator");
    ctx.blockConcurrencyWhile(async () => {
      const sql = ctx.storage.sql;
      initializeExchange(sql);
      sql.exec(`CREATE TABLE IF NOT EXISTS joined_dispatch (
        id INTEGER PRIMARY KEY CHECK (id = 1), identity TEXT NOT NULL, nonce TEXT NOT NULL,
        task_sha256 TEXT, allocation TEXT, attempt_operation TEXT)`);
      sql.exec(`CREATE TABLE IF NOT EXISTS execution_effects (
        seq INTEGER PRIMARY KEY, identity TEXT NOT NULL, key TEXT NOT NULL, op TEXT NOT NULL,
        condition TEXT NOT NULL, operation_id TEXT NOT NULL UNIQUE, body_hex TEXT NOT NULL,
        state TEXT NOT NULL, etag TEXT, bucket_attempted INTEGER NOT NULL DEFAULT 0)`);
    });
  }

  #budget() {
    const config = controlConfig(this.env);
    const { root, prefix, execution } = this.#scope;
    if (!config?.admission || this.ctx.id.name !== root || root !== "r2://exchange/" + prefix ||
        this.env.COUNT_CONTROL_BUDGET_DISPATCH !== "1" || this.env.COUNT_STORE_EXECUTION_ID !== execution) return null;
    const row = this.ctx.storage.sql.exec(`SELECT d.* FROM control_dispatch d
      JOIN control_admission a ON a.id = d.id JOIN lifecycle l ON l.id = a.id
      WHERE a.granted = 1 AND a.identity = ? AND l.scope = ? AND l.stopped = 0
        AND a.epoch = l.epoch AND a.generation = l.active_generation AND a.epoch = 1 AND a.generation = 1`,
      JSON.stringify({ scope: root, execution_id: execution, owner: config.owner }), root).toArray()[0];
    if (!row) return null;
    const r = JSON.parse(row.receipt);
    if (r.scope !== root || r.execution_id !== execution || r.owner !== config.owner ||
        r.owner_sha256 !== this.env.COUNT_STORE_OWNER_SHA256 || r.profile_sha256 !== this.env.PROFILE ||
        r.epoch !== 1 || r.generation !== 1 || Date.now() >= r.deadline_at_ms ||
        r.reserved_table_read_bytes !== 33316 || r.planning_read_bytes !== 16384 || r.leaf_read_bytes !== 16932 ||
        this.env.COUNT_CONTROL_BUDGET_MAX_BYTES !== "33316") return null;
    return row;
  }

  #grant() {
    return this.ctx.storage.sql.exec("SELECT * FROM joined_dispatch WHERE id = 1").toArray()[0];
  }

  #gate(grant) {
    const current = () => this.#budget()?.receipt === grant.identity && this.#grant()?.nonce === grant.nonce;
    const check = async () => {
      if (!current()) return false;
      const pair = this.ctx.storage.sql.exec("SELECT * FROM control_effects WHERE kind IN ('marker','slot')").toArray();
      if (pair.length !== 2) return false;
      for (const row of pair) {
        if (row.state !== "settled" || row.resolution !== "acknowledged") return false;
        const object = await this.env.CONTROL.get(row.object_key);
        if (!object || object.version !== row.version || object.etag !== row.etag ||
            object.customMetadata?.attempt !== row.attempt_id || object.size !== encode(row.body).length ||
            !same(new Uint8Array(await object.arrayBuffer()), encode(row.body))) return false;
      }
      return await this.readStop() === "running" && current();
    };
    return { current, check, readStop: async () => await check() ? { status: "absent" } : refused() };
  }

  async phase(wire) {
    const row = this.#budget();
    if (!row || !fields(wire, "args,op")) return refused();
    const { op, args } = wire;
    const { deadline_at_ms, leaf_read_bytes, planning_read_bytes, profile_sha256, reserved_table_read_bytes } = JSON.parse(row.receipt);
    const receipt = JSON.stringify({ deadline_at_ms, leaf_read_bytes, planning_read_bytes, profile_sha256, reserved_table_read_bytes });
    const verified = op === "publication_verified";
    if (verified && (!Number.isSafeInteger(args?.planning_read_bytes) ||
        args.planning_read_bytes <= 0 || args.planning_read_bytes > planning_read_bytes)) return refused();
    if (!/^[0-9a-f]{32}$/.test(args?.nonce) || !same(args, {
      ...(verified && { planning_read_bytes: args.planning_read_bytes }),
      nonce: args.nonce, deadline_at_ms, manifest_sha256: this.env.MANIFEST, receipt_sha256: await sha256Hex(encode(receipt)),
    })) return refused();
    if (op === "capture_begin") {
      if (this.#grant() || this.#budget()?.receipt !== row.receipt || row.task || row.spent) return refused();
      this.ctx.storage.transactionSync(() => {
        this.ctx.storage.sql.exec("INSERT INTO joined_dispatch (id, identity, nonce) VALUES (1, ?, ?)", row.receipt, args.nonce);
        this.ctx.storage.sql.exec("INSERT INTO joined_exchange (id) VALUES (1)");
      });
    }
    const grant = this.#grant();
    if (!grant || grant.nonce !== args.nonce || !await this.#gate(grant).check()) return refused();
    if (verified) {
      if (!row.spent || !await exchangeComplete(this.ctx, this.env, this.#scope, grant, this.#gate(grant))) return refused();
    } else if (!["capture_begin", "capture_check"].includes(op) || row.spent) return refused();
    return { status: "ok", phase: op, identity: args };
  }

  async coordinator(nonce, wire) {
    const grant = this.#grant();
    if (!grant || nonce !== grant.nonce || !fields(wire, "args,op")) return refused();
    const allowed = this.#gate(grant);
    if (wire.op === "get" && fields(wire.args, "key") && wire.args.key === "_ops/stop.json") return allowed.readStop();
    return joinedEffect(this.ctx, { ...this.env, STORE_COORDINATOR: this.#store }, this.#scope, grant, allowed, wire);
  }

  async authorizeAttempt(body, allocation) {
    const sql = this.ctx.storage.sql;
    const grant = this.#grant();
    const row = this.#budget();
    const rows = executionJournal(sql);
    if (!grant || grant.task_sha256 || !row?.spent || rows.length !== 8 ||
        rows.some(r => r.state !== "settled" || r.identity !== grant.identity) ||
        !(body instanceof Uint8Array) || body.byteLength > 1024 * 1024) return false;
    const digest = await sha256Hex(body);
    const task = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
    const stage = parse(rows[1].body_hex);
    const fence = parse(rows[7].body_hex);
    const scan = task.task?.ScanToObjects;
    const allowed = this.#gate(grant);
    if (!same(JSON.parse(row.task), { identity: task.identity, sha256: digest, bytes: body.length }) ||
        allocation !== digest + ":16932" || task.contract_version !== 3 ||
        task.deadline_at_ms !== JSON.parse(grant.identity).deadline_at_ms ||
        !same(task.identity, { execution_id: this.#scope.execution, plan_digest: stage.plan_digest,
          stage_id: "partial", task_id: fence.task_id, fence: 1, invocation_id: "f1-i1" }) ||
        scan?.scan?.table?.root_uri !== this.env.TABLE_URI || scan.scan.table.snapshot_version !== 0 ||
        !["output", "output_root", "partitioning", "schema_fingerprint", "limits"].every(k => same(scan.sink[k], stage[k])) ||
        !await exactSnapshot(this.env, this.#scope, rows) || !await allowed.check() ||
        Date.now() >= fence.lease_expires_at_ms || !allowed.current()) return false;
    return sql.exec(`UPDATE joined_dispatch SET task_sha256 = ?, allocation = ?, attempt_operation = ?
      WHERE id = 1 AND task_sha256 IS NULL RETURNING id`, digest, allocation, rows[7].operation_id).toArray().length === 1;
  }

  async table(allocation, event) {
    const grant = this.#grant();
    return !!grant && tableRead(this.ctx, this.env, allocation, event, this.#gate(grant));
  }

  async putPart(key, body, options, allocation) {
    const grant = this.#grant();
    if (!grant || !fields(options, "onlyIf") || !grant.task_sha256 ||
        !this.#budget()?.spent || grant.attempt_operation !== executionJournal(this.ctx.storage.sql)[7]?.operation_id) return refused();
    return leafPut(this.ctx, this.env, this.#scope, grant, this.#gate(grant), key, body, options, allocation);
  }

  async native(payload, task) {
    const grant = this.#grant();
    if (!grant?.task_sha256 || !this.#budget()?.spent) return task === undefined ? false : refused();
    const allowed = this.#gate(grant);
    if (task === undefined) return authorizeNative(this.ctx, this.env, this.#scope, grant, allowed, payload);
    if (!task || exchangeJournal(this.ctx.storage.sql).native_task !== task || !fields(payload, "args,op")) return refused();
    if (payload.op === "get") return exchangeGet(this.ctx, this.env, this.#scope, grant, allowed, payload, "native");
    const { args } = payload;
    if (payload.op !== "create" || !fields(args, "body_hex,key") || typeof args.key !== "string" ||
        typeof args.body_hex !== "string" || args.body_hex.length > 8192 || !/^(?:[0-9a-f]{2})+$/.test(args.body_hex)) return refused();
    return exchangePut(this.ctx, this.env, this.#scope, grant, allowed, "final", this.#scope.prefix + args.key, bytes(args.body_hex), submit);
  }
}
