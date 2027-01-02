// Synthetic trusted host for the local query Worker test. Not deployed.
// The x-company header stands in for identity an authenticated host already holds.
import { DurableObject } from "cloudflare:workers";
import { dispatchPinnedRead } from "../../src/pinned-dispatch.js";
import { sha256 } from "../../src/query-common.js";
import { authorizedReader, canonicalJson, queryExecutor, verifyQueryReply } from "../../src/query-contract.js";

const digest = descriptor => sha256(new TextEncoder().encode(canonicalJson(descriptor)));

// Stored, not held in memory: workerd evicts idle objects.
export class Catalog extends DurableObject {
  kv = this.ctx.storage.kv;
  get epoch() { return this.kv.get("epoch") ?? 0; }
  async publish(company, descriptor) {
    this.kv.put("current", { company, descriptor, descriptor_sha256: await digest(descriptor) });
  }
  revoke() { this.kv.put("epoch", this.epoch + 1); }
  begin() { return { ok: true, epoch: this.epoch, ...this.kv.get("current") }; }
  mayRead(epoch) { return epoch === this.epoch; }
  mayRelease(grant) {
    return grant.epoch === this.epoch && grant.descriptor_sha256 === this.kv.get("current").descriptor_sha256;
  }
}

export default { async fetch(request, env) {
  const company = request.headers.get("x-company");
  const { publish, fault, query = { name: "count-sum-v1", params: {} } } = await request.json();
  if (publish) {
    await env.CATALOG.getByName(company).publish(company, publish);
    return Response.json({});
  }
  const controller = new AbortController();
  const seen = { reads: [], finished: false };
  let grant, stub, authorized;
  async function read(path, signal) {
    seen.reads.push(path);
    if (path.endsWith(".parquet")) {
      if (fault === "deny") return null;
      if (fault === "cancel") controller.abort();
      if (fault === "block") {
        setTimeout(() => controller.abort(), 50);
        return new Promise(() => {});
      }
      if (fault === "replace") await stub.publish(company, { ...grant.descriptor, replaced: true });
    }
    const bytes = await authorized(path, signal);
    return fault === "truncate" && path === "part-1.parquet" ? bytes.slice(0, -1) : bytes;
  }
  try {
    const value = await dispatchPinnedRead({
      catalog: env.CATALOG, catalogName: company, signal: controller.signal,
      executor: queryExecutor(env.QUERY, read),
      async begin(opened) {
        stub = opened;
        grant = await stub.begin();
        authorized = authorizedReader({ objects: grant.descriptor.objects, bucket: env.DATA,
          prefix: grant.company + "/", authorize: () => stub.mayRead(grant.epoch) });
        return grant;
      },
      async prepare() {
        const envelope = { descriptor: structuredClone(grant.descriptor), descriptor_sha256: grant.descriptor_sha256, query };
        if (fault?.startsWith("pin")) envelope.descriptor.changed = true;
        // A self-consistent request for another snapshot must fail at the host instead.
        if (fault === "pin-consistent") envelope.descriptor_sha256 = await digest(envelope.descriptor);
        if (fault === "identity") envelope.company = "b";
        return envelope;
      },
      async verify(reply) {
        if (!reply.ok && Object.keys(reply).sort().join() !== "error,ok") throw new Error("unexpected error detail");
        const checked = verifyQueryReply(reply, { descriptor_sha256: grant.descriptor_sha256, query });
        seen.wasmBytesAtEnd = reply.wasm_memory_bytes_at_end;
        if (fault === "revoke") await stub.revoke();
        return checked;
      },
      finish(opened) { seen.finished = true; return opened.mayRelease(grant); },
    });
    return Response.json({ value, ...seen });
  } catch (error) {
    if (fault === "cancel") await scheduler.wait(200);
    return Response.json({ error: error.code ?? error.message, name: error.name, ...seen });
  }
} };
