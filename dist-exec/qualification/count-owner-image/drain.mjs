// Qualification-only records in the same SQLite owner as the real activation and STOP.
import { CountLifecycle } from "./count-lifecycle.js";

export const CLAIM_KEY = "count-receiver-supervised-activation";
const HELD = "qualification-held";
const STARTED = "qualification-started";
const CONTAINMENT = "qualification-start-containment";
const READY = "qualification-ready";
const ATTEMPT = "qualification-attempt";
const DRAIN = "qualification-process-drain";
const encoder = new TextEncoder();
const equal = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const refused = error => ({ ok: false, error });
const uuid = value => typeof value === "string" && /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/.test(value);
const digest = value => typeof value === "string" && /^[a-f0-9]{64}$/.test(value);
const positive = value => Number.isSafeInteger(value) && value > 0;

const term = "signal: 15 (SIGTERM)";
function verifiedExit(observed, processes) {
  if (observed?.exitCode !== 0 || observed.running !== false || observed.oomKilled !== false ||
      observed.supervisorExited !== true || !equal(observed.listenersAfter, { tcp: [], tcp6: [] }) ||
      !Array.isArray(observed.processObservations) || observed.processObservations.length !== processes.length) return false;
  const byPid = new Map(observed.processObservations.map(row => [row?.pid, row]));
  if (byPid.size !== processes.length || new Set(processes.map(p => p.pid)).size !== processes.length ||
      !processes.every(({ pid, startTicks }) => {
    const row = byPid.get(pid);
    return row?.startTicks === startTicks && row.absent === true && row.afterStartTicks === null;
  })) return false;
  const wait = role => processes.some(process => process.role === role) ? term : "was not started";
  return observed.waitReport === `children stopped: forwarder ${wait("forwarder")}; receiver ${wait("receiver")}`;
}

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
      startedLaunch: kv.get(STARTED) ?? null, containment: kv.get(CONTAINMENT) ?? null,
      readyLaunch: kv.get(READY) ?? null, processDrain: kv.get(DRAIN) ?? null };
  }

  async recordStarted(pin) {
    const kv = this.ctx.storage.kv;
    const stored = this.ctx.storage.transactionSync(() => {
      const { lifecycle, heldMarker } = this.snapshot();
      const claim = kv.get(CLAIM_KEY);
      if (kv.get(STARTED) || !lifecycle.scope_bound || !lifecycle.generation.active || !heldMarker ||
          !claim || claim.ownerId !== this.ctx.id.toString() || claim.ownerName !== this.ctx.id.name ||
          claim.role !== "coordinator" || claim.image !== this.env.IMAGE ||
          claim.launchId !== pin?.launchId || claim.profileSha256 !== pin.profileSha256 ||
          !digest(pin.containerId) || this.env.IMAGE !== "axon-count.invalid/receiver@" + pin.imageId ||
          !uuid(pin.startLabel) || !pin.startedAt || pin.supervisor?.role !== "supervisor" ||
          !positive(pin.supervisor.pid) || !positive(pin.supervisor.startTicks) || !/^net:\[\d+\]$/.test(pin.netns)) return false;
      kv.put(STARTED, { pin, claim, heldMarker, epoch: lifecycle.epoch, generation: lifecycle.generation.active });
      return true;
    });
    if (!stored) throw new Error("unverified owned start");
    await this.ctx.storage.sync();
    await this.containStarted();
  }

  #containmentIdentity() {
    const { lifecycle, heldMarker, startedLaunch, readyLaunch } = this.snapshot();
    const { stop, scope_bound, epoch, generation } = lifecycle;
    if (readyLaunch || !scope_bound || !stop.installed || stop.epoch !== epoch ||
        startedLaunch?.epoch !== epoch || startedLaunch.generation !== generation.active ||
        !equal(startedLaunch.heldMarker, heldMarker) ||
        !equal(startedLaunch.claim, this.ctx.storage.kv.get(CLAIM_KEY))) return null;
    return { started: startedLaunch, stop };
  }

  async containStarted() {
    const kv = this.ctx.storage.kv;
    const grant = this.ctx.storage.transactionSync(() => {
      const identity = this.#containmentIdentity();
      if (!identity || kv.get(CONTAINMENT)) return null;
      const grant = { identity, attempt: crypto.randomUUID() };
      kv.put(CONTAINMENT, { state: "held", grant });
      return grant;
    });
    if (!grant) return;
    await this.ctx.storage.sync();
    if (!equal(this.#containmentIdentity(), grant.identity)) return;
    let observed;
    try {
      observed = await this.observe("contain-start", grant);
    } catch {
      return;
    }
    const processes = observed?.observedProcesses;
    if (!equal(observed?.identity, grant.identity) || observed.attempt !== grant.attempt ||
        !Array.isArray(processes) || !equal(processes[0], grant.identity.started.pin.supervisor) ||
        new Set(processes.map(p => p?.role)).size !== processes.length ||
        !processes.every((p, i) => positive(p?.pid) && positive(p.startTicks) &&
          (i === 0 || p.role === "forwarder" || p.role === "receiver")) ||
        !verifiedExit(observed, processes)) return;
    this.ctx.storage.transactionSync(() => {
      if (!equal(kv.get(CONTAINMENT), { state: "held", grant }) ||
          !equal(this.#containmentIdentity(), grant.identity)) return;
      kv.put(CONTAINMENT, { state: "contained", grant, observed });
    });
    await this.ctx.storage.sync();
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
      const { lifecycle, heldMarker, startedLaunch } = this.snapshot();
      const claim = kv.get(CLAIM_KEY);
      const start = startedLaunch?.pin;
      if (!start || start.containerId !== containerId || start.imageId !== imageId ||
          start.startLabel !== startLabel || start.startedAt !== startedAt || !equal(start.supervisor, processes[0]) ||
          kv.get(READY) || lifecycle.stop.installed || !lifecycle.scope_bound || !lifecycle.generation.active ||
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
        !verifiedExit(observed, frozen.identity.launch.processes)) return refused("shutdown_unverified");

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
