import { BallistaJobRunner, RunnerReconciler } from "../src/runner.js";

class FakeContainer {
  images = { guest: "fake-guest-image" };
  #storage;
  #pause;
  #listeners = new Set();
  #disconnected = false;

  constructor(storage, pause) {
    this.#storage = storage;
    this.#pause = pause;
    storage.sql.exec(`
      CREATE TABLE IF NOT EXISTS fake_container (
        id INTEGER PRIMARY KEY, mode TEXT, state TEXT NOT NULL, starts INTEGER NOT NULL,
        destroys INTEGER NOT NULL, monitors INTEGER NOT NULL, inactivity INTEGER,
        intercept TEXT, internet INTEGER, valid_env INTEGER,
        fail_intercept INTEGER NOT NULL, fail_inactivity INTEGER NOT NULL,
        intercept_calls INTEGER NOT NULL, inactivity_calls INTEGER NOT NULL
      );
      INSERT OR IGNORE INTO fake_container VALUES (1, NULL, 'absent', 0, 0, 0, NULL, NULL, NULL, NULL, 0, 0, 0, 0);
    `);
  }

  snapshot() {
    return this.#storage.sql.exec("SELECT * FROM fake_container").one();
  }

  get running() {
    return !this.#disconnected && this.snapshot().state !== "absent";
  }

  mode(value) {
    this.#storage.sql.exec("UPDATE fake_container SET mode = ?", value);
  }

  resetSetup() {
    this.#storage.sql.exec("UPDATE fake_container SET intercept = NULL, inactivity = NULL, fail_intercept = 1, fail_inactivity = 1");
  }

  async interceptOutboundHttp(hostname) {
    this.#storage.sql.exec("UPDATE fake_container SET intercept_calls = intercept_calls + 1");
    await this.#pause("outbound");
    if (this.snapshot().fail_intercept) {
      this.#storage.sql.exec("UPDATE fake_container SET fail_intercept = 0");
      throw new Error("fake interception failure");
    }
    this.#storage.sql.exec("UPDATE fake_container SET intercept = ?", hostname);
  }

  start({ enableInternet, env, image, instance }) {
    const valid = image === this.images.guest && instance === "standard-1"
      && Object.keys(env).sort().join(",") ===
        "BALLISTA_ATTEMPT,BALLISTA_GATE,BALLISTA_JOB,BALLISTA_REMAINING_MS,BALLISTA_SQL,BALLISTA_TABLES"
      && env.BALLISTA_GATE === "http://gate.internal" && Number(env.BALLISTA_REMAINING_MS) > 0;
    const state = this.snapshot().mode === "late" ? "pending" : "running";
    this.#storage.sql.exec(
      "UPDATE fake_container SET starts = starts + 1, state = ?, internet = ?, valid_env = ?",
      state, Number(enableInternet), Number(valid),
    );
  }

  async setInactivityTimeout(ms) {
    this.#storage.sql.exec("UPDATE fake_container SET inactivity_calls = inactivity_calls + 1");
    await this.#pause("inactivity");
    if (this.snapshot().fail_inactivity) {
      this.#storage.sql.exec("UPDATE fake_container SET fail_inactivity = 0");
      throw new Error("fake inactivity failure");
    }
    this.#storage.sql.exec("UPDATE fake_container SET inactivity = ?", ms);
  }

  monitor() {
    this.#storage.sql.exec("UPDATE fake_container SET monitors = monitors + 1");
    return new Promise((resolve, reject) => this.#listeners.add({ resolve, reject }));
  }

  exit(failure = false) {
    this.#storage.sql.exec("UPDATE fake_container SET state = 'absent'");
    for (const listener of this.#listeners) {
      if (failure) listener.reject(Object.assign(new Error("fake process exit"), { exitCode: 1 }));
      else listener.resolve();
    }
    this.#listeners.clear();
  }

  disconnect() {
    // Workerd clears local running on a monitor rejection without stopping the container.
    this.#disconnected = true;
    for (const listener of this.#listeners) listener.reject(new Error("fake container connection lost"));
    this.#listeners.clear();
  }

  completeStart() {
    this.#storage.sql.exec("UPDATE fake_container SET state = 'running' WHERE state = 'pending'");
  }

  async destroy() {
    if (!this.running) return;
    this.#storage.sql.exec("UPDATE fake_container SET destroys = destroys + 1");
    await this.#pause("destroy");
    const { mode } = this.snapshot();
    if (mode === "fail") throw new Error("fake destroy failed");
    if (mode === "hang") await scheduler.wait(60_000);
    if (mode !== "lie") this.exit();
  }
}

export class TestJobRunner extends BallistaJobRunner {
  #time;
  #fake;
  #held;
  #phase;

  constructor(ctx, env) {
    const box = new FakeContainer(ctx.storage, (phase) => Promise.resolve().then(() => this.#pause(phase)));
    super(ctx, env, () => this.#time, box);
    this.#fake = box;
    this.#time = Number(env.CLOCK);
    const sync = ctx.storage.sync.bind(ctx.storage);
    Object.defineProperty(ctx.storage, "sync", { value: async () => {
      await sync();
      const row = ctx.storage.sql.exec("SELECT phase FROM launch").toArray()[0];
      if (row) await this.#pause("saved-" + row.phase);
    } });
  }

  async #pause(phase) {
    if (this.#held !== phase) return;
    this.#phase = phase;
    while (this.#held === phase) await scheduler.wait(5);
  }

  async launch(...args) {
    const result = await super.launch(...args);
    await this.#pause("launchReply");
    return result;
  }

  hold(phase) { this.#held = phase; this.#phase = null; }
  phase() { return this.#phase ?? null; }
  release() { this.#held = undefined; }
  clock(value) { this.#time = value; }
  ring() { return this.alarm(); }
  mode(value) { this.#fake.mode(value); }
  exit(failure) { this.#fake.exit(failure); }
  disconnect() { this.#fake.disconnect(); }
  completeStart() { this.#fake.completeStart(); }
  resetSetup() { this.#fake.resetSetup(); }
  async snapshot() {
    return {
      launch: this.ctx.storage.sql.exec("SELECT * FROM launch").toArray(),
      box: this.#fake.snapshot(),
      alarm: await this.ctx.storage.getAlarm(),
    };
  }
}

export class TestReconciler extends RunnerReconciler {
  ring() { return this.alarm(); }
  deadline() { return this.ctx.storage.getAlarm(); }
  scheduleForTest(at) { return this.ctx.storage.setAlarm(at); }
}
