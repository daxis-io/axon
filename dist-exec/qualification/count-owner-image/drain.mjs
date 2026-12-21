// Qualification-only records in the same SQLite owner as the real activation and STOP.
import { CountLifecycle } from "./count-lifecycle.js";

export const CLAIM_KEY = "count-receiver-supervised-activation";
const HELD = "qualification-held";
const READY = "qualification-ready";
const ATTEMPT = "qualification-attempt";
const DRAIN = "qualification-process-drain";
const encoder = new TextEncoder();
const equal = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const refused = error => ({ ok: false, error });
const uuid = value => typeof value === "string" && /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(value);
const digest = value => typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
const positive = value => Number.isSafeInteger(value) && value > 0;

export class LaunchDrainLifecycle extends CountLifecycle {
  static markerStorage = env => ({
    binding: { ...env.MARKER, role: "coordinator", scope: env.COUNT_LIFECYCLE_SCOPE },
    readSnapshot: env.readMarker,
  });

  constructor(ctx, env) {
    super(ctx, { ...env, readMarker: () => {
      const held = ctx.storage.kv.get(HELD);
      return held && { ownerSlot: encoder.encode(held.slot), marker: encoder.encode(held.marker) };
    } });
  }

  // The held fixture supplies coherent marker bytes to the normal lifecycle verifier.
  async prepare() {
    const { root, execution_id, owner } = this.env.MARKER;
    const { epoch } = this.status();
    const acquired = this.acquireGeneration({ epoch });
    if (!acquired.ok) return acquired;
    const { generation } = acquired;
    const marker = JSON.stringify({
      version: 1, execution_id, execution_root: root + "x/" + execution_id + "/", owner, at_ms: Date.now(),
    });
    const bytes = encoder.encode(marker);
    const record = await crypto.subtle.digest("SHA-256", bytes);
    const sha = Array.from(new Uint8Array(record), byte => byte.toString(16).padStart(2, "0")).join("");
    const operation = { operation_id: sha, action: "marker_create", execution_id,
      key: root + "_ops/running/" + execution_id + "~" + owner, record_sha256: sha, bytes: bytes.length };
    const args = { epoch, generation, operation };
    const grant = this.registerOperation(args);
    if (grant.disposition !== "dispatch") return grant;
    this.ctx.storage.kv.put(HELD, { slot: owner, marker, operation });
    return this.settleOperation(args);
  }

  snapshot() {
    const kv = this.ctx.storage.kv;
    return { lifecycle: this.status(), heldMarker: kv.get(HELD) ?? null,
      readyLaunch: kv.get(READY) ?? null, processDrain: kv.get(DRAIN) ?? null };
  }

  async pinReady(launch, bootId, started, marker) {
    const pin = await this.observe("pin-ready", { launchId: launch.launchId, profileSha256: launch.profileSha256, bootId });
    const { containerId, imageId, startLabel, startedAt, processes } = pin ?? {};
    const scope = this.ctx.id.name;
    const ownerId = this.ctx.id.toString();
    if (!digest(containerId) || "axon-count.invalid/receiver@" + imageId !== this.env.IMAGE ||
        !uuid(startLabel) || !uuid(bootId) || !startedAt || !Array.isArray(processes) ||
        !equal(processes.map(p => p.role), ["supervisor", "forwarder", "receiver"]) ||
        new Set(processes.map(p => p.pid)).size !== 3 ||
        !processes.every(p => positive(p.pid) && positive(p.startTicks)) ||
        !equal(pin.ready, { launchId: launch.launchId, profileSha256: launch.profileSha256, bootId })) {
      return refused("unverified_boot");
    }
    const result = this.ctx.storage.transactionSync(() => {
      const kv = this.ctx.storage.kv;
      const { lifecycle, heldMarker } = this.snapshot();
      const claim = kv.get(CLAIM_KEY);
      if (kv.get(READY) || lifecycle.stop.installed || !lifecycle.scope_bound || !lifecycle.generation.active ||
          !lifecycle.operations.settled || !heldMarker || !equal(lifecycle, started) || !equal(heldMarker, marker) ||
          claim?.ownerId !== ownerId || claim.ownerName !== scope || claim.role !== "coordinator" || claim.image !== this.env.IMAGE ||
          claim.launchId !== launch.launchId || claim.profileSha256 !== launch.profileSha256) {
        return refused("launch_context_changed");
      }
      const ready = { scope, ownerId, epoch: lifecycle.epoch, generation: lifecycle.generation.active,
        heldMarker, launchId: claim.launchId,
        profileSha256: claim.profileSha256, bootId, containerId, imageId, startLabel, startedAt, processes };
      kv.put(READY, ready);
      return { ok: true, ready };
    });
    await this.ctx.storage.sync();
    return result;
  }

  #identity() {
    const { lifecycle, heldMarker, readyLaunch } = this.snapshot();
    const { scope_bound, stop, epoch, generation } = lifecycle;
    const claim = this.ctx.storage.kv.get(CLAIM_KEY);
    if (!scope_bound || !stop.installed || stop.epoch !== epoch || !readyLaunch ||
        readyLaunch.epoch !== epoch || readyLaunch.generation !== generation.active ||
        !equal(readyLaunch.heldMarker, heldMarker) ||
        claim?.ownerId !== readyLaunch.ownerId || claim.ownerName !== readyLaunch.scope || claim.role !== "coordinator" ||
        claim.image !== this.env.IMAGE || claim.launchId !== readyLaunch.launchId ||
        claim.profileSha256 !== readyLaunch.profileSha256) return null;
    return { launch: readyLaunch, stop };
  }

  async drain(expected) {
    const start = this.ctx.storage.transactionSync(() => {
      const identity = this.#identity();
      const kv = this.ctx.storage.kv;
      if (!identity || !equal(identity, expected)) return null;
      if (kv.get(DRAIN)) return null;
      const key = JSON.stringify({ identity, attempt: crypto.randomUUID() });
      kv.put(ATTEMPT, key);
      return key;
    });
    if (start === null) return refused("drain_identity");
    // Only the local observer sees this token. RPC callers cannot submit shutdown evidence.
    const frozen = JSON.parse(start);
    let observed;
    try {
      observed = await this.observe("shutdown", frozen);
    } catch {
      return refused("shutdown_unverified");
    }
    if (!equal(observed?.identity, frozen.identity) || observed.attempt !== frozen.attempt ||
        observed.exitCode !== 0 || observed.running !== false || observed.oomKilled !== false ||
        observed.waitReport !== "children stopped: forwarder signal: 15 (SIGTERM); receiver signal: 15 (SIGTERM)" ||
        !equal(observed.absent, frozen.identity.launch.processes) ||
        !equal(observed.listenersAfter, { tcp: [], tcp6: [] })) return refused("shutdown_unverified");

    const result = this.ctx.storage.transactionSync(() => {
      const kv = this.ctx.storage.kv;
      if (kv.get(DRAIN) || kv.get(ATTEMPT) !== start || !equal(this.#identity(), frozen.identity)) {
        return refused("drain_context_changed");
      }
      kv.put(DRAIN, observed);
      return { ok: true, processDrain: observed };
    });
    await this.ctx.storage.sync();
    return result;
  }
}
