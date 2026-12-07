// The AWS baseline runbook against a stub `aws` CLI that records every call (no AWS account,
// no network): the hosted guard's refusals, the order of the safeties, and the stop-on-exit
// path on success, on a failed safety, on a failed benchmark and on Ctrl-C. `node --test`.
import { after, test } from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const script = join(here, "baseline-runbook.sh");
const INSTANCE = "i-0123456789abcdef0";
const ACCOUNT = "123456789012";

// The stub: logs each call's arguments, answers by subcommand; behaviour via STUB_* variables.
const STUB = `#!/usr/bin/env bash
echo "$*" >> "$STUB_LOG"
args="$*"
case "$args" in
  *describe-instance-attribute*) echo "\${STUB_BEHAVIOR:-stop}" ;;
  *"ec2 describe-instances"*)
    if grep -q "ec2 stop-instances" "$STUB_LOG"; then echo "\${STUB_FINAL:-stopped}";
    else printf '%s\\t%s\\t%s\\n' "\${STUB_STATE:-stopped}" m7i.2xlarge "\${STUB_PROFILE:-arn:aws:iam::123456789012:instance-profile/baseline}"; fi ;;
  *start-instances*|*stop-instances*|*"wait instance-"*) ;;
  *describe-instance-information*) echo Online ;;
  *send-command*)
    if [[ "$args" == *shutdown* ]]; then echo cmd-timer; else echo cmd-bench; fi ;;
  *get-command-invocation*)
    if [[ "$args" == *"--query Status" ]]; then
      if [[ "$args" == *cmd-timer* ]]; then poll=timer; else poll=bench; fi
      touch "$STUB_LOG.$poll"
      if [[ "$poll" == "$STUB_HOLD_POLL" ]]; then echo InProgress; exit 0; fi
    fi
    if [[ "$args" == *cmd-timer* ]]; then
      if [[ "$args" == *StandardOutputContent* ]]; then
        [[ "\${STUB_TIMER:-ok}" == ok ]] && printf 'USEC=1796590000000000\\nWARN_WALL=1\\nMODE=poweroff\\n'
      else echo Success; fi
    else
      if [[ "$args" == *StandardOutputContent* ]]; then echo "bench output"; else echo "\${STUB_BENCH:-Success}"; fi
    fi ;;
  *put-metric-alarm*|*delete-alarms*|*create-schedule*|*delete-schedule*) ;;
  *describe-alarms*) printf 'True\\tarn:aws:automate:us-east-2:ec2:stop\\n' ;;
  *) echo "stub: unexpected call: $args" >&2; exit 1 ;;
esac
`;

const sandboxes = [];
after(() => {
  for (const dir of sandboxes) rmSync(dir, { recursive: true, force: true });
});

function sandbox(config = {}) {
  const dir = mkdtempSync(join(tmpdir(), "axon-runbook-"));
  sandboxes.push(dir);
  const bin = join(dir, "bin");
  spawnSync("mkdir", ["-p", bin]);
  writeFileSync(join(bin, "aws"), STUB);
  chmodSync(join(bin, "aws"), 0o755);
  const cfg = {
    region: "us-east-2", instance_type: "m7i.2xlarge", hourly_usd: 0.4032, timer_minutes: 90,
    alarm_period_seconds: 600, alarm_evaluation_periods: 3, alarm_cpu_threshold: 5,
    scheduler_role_arn: "<OPTIONAL_SCHEDULER_EXECUTION_ROLE_ARN>",
    r2_env_file: "/etc/axon/r2-fixtures-readonly.env", benchmark_command: "/opt/axon/run-baseline.sh",
    ...config,
  };
  writeFileSync(join(dir, "aws-vm.json"), JSON.stringify(cfg));
  return { dir, bin, log: join(dir, "aws.log"), config: join(dir, "aws-vm.json"), receipt: join(dir, "receipt.json") };
}

const GUARDED = (box) => [
  "--config", box.config, "--instance-id", INSTANCE, "--allow-hosted",
  "--stop-owner", "ops on-call", "--receipt", box.receipt,
];

function env(box, extra = {}) {
  return {
    PATH: `${box.bin}:/usr/bin:/bin`, STUB_LOG: box.log, AWS_ACCOUNT_ID: ACCOUNT,
    AXON_BASELINE_INSTANCE_IDS: `i-0aaaaaaaaaaaaaaaa, ${INSTANCE}`, ...extra,
  };
}

function run(box, args, extra) {
  const r = spawnSync("bash", [script, ...args], { env: env(box, extra), encoding: "utf8" });
  return { code: r.status, text: r.stdout + r.stderr, calls: existsSync(box.log) ? readFileSync(box.log, "utf8").trim().split("\n") : [] };
}

const index = (calls, needle) => calls.findIndex((c) => c.includes(needle));

test("the hosted guard refuses without each piece, before any AWS call", () => {
  const box = sandbox();
  const full = GUARDED(box);
  const without = (flag, width = 2) => {
    const i = full.indexOf(flag);
    return [...full.slice(0, i), ...full.slice(i + width)];
  };
  const cases = [
    [without("--allow-hosted", 1), {}, "--allow-hosted"],
    [without("--stop-owner"), {}, "stop owner"],
    [without("--instance-id"), {}, "instance id"],
    [without("--config"), {}, "--config"],
    [full, { AWS_ACCOUNT_ID: "" }, "AWS_ACCOUNT_ID"],
    [full, { AXON_BASELINE_INSTANCE_IDS: "" }, "allowlist"],
    [full, { AXON_BASELINE_INSTANCE_IDS: "i-0aaaaaaaaaaaaaaaa" }, "on the allowlist"],
    [[...full, "--spend-cap-usd", "0"], {}, "spend cap"],
    [[...full, "--timer-minutes", "181"], {}, "--timer-minutes"],
    [[...full, "--timer-minutes", "180", "--spend-cap-usd", "1"], {}, "covers the timer"],
  ];
  for (const [args, extra, needle] of cases) {
    const r = run(box, args, extra);
    assert.equal(r.code, 2, `${needle}: ${r.text}`);
    assert.ok(r.text.includes("refusing") && r.text.includes(needle), `${needle}: ${r.text}`);
    assert.deepEqual(r.calls, [], `${needle}: no AWS call`);
  }
  const placeholder = sandbox({ benchmark_command: "<BENCHMARK_COMMAND>" });
  assert.equal(run(placeholder, GUARDED(placeholder)).code, 2);
  const region = sandbox({ region: "us-west-2" });
  assert.ok(run(region, GUARDED(region)).text.includes("us-east-2"));
});

test("a terminate shutdown behaviour, a running or unprofiled instance is never started", () => {
  for (const [extra, needle] of [
    [{ STUB_BEHAVIOR: "terminate" }, "not 'stop'"],
    [{ STUB_STATE: "running" }, "not 'stopped'"],
    [{ STUB_PROFILE: "None" }, "instance profile"],
  ]) {
    const box = sandbox();
    const r = run(box, GUARDED(box), extra);
    assert.equal(r.code, 4, r.text);
    assert.ok(r.text.includes(needle), r.text);
    assert.equal(index(r.calls, "start-instances"), -1, "never started");
    assert.ok(!existsSync(box.receipt));
  }
});

test("the safeties run in order and the instance is stopped, the alarm deleted, a receipt written", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box));
  assert.equal(r.code, 0, r.text);
  const order = [
    "describe-instance-attribute",
    "ec2 describe-instances",
    "start-instances",
    "shutdown -h +90",
    "cmd-timer",
    "put-metric-alarm",
    "describe-alarms",
    "/opt/axon/run-baseline.sh",
    "stop-instances",
    "wait instance-stopped",
    "delete-alarms",
  ];
  const positions = order.map((step) => index(r.calls, step));
  for (const [i, p] of positions.entries()) assert.ok(p >= 0, `${order[i]} missing: ${r.calls.join("\n")}`);
  for (let i = 1; i < positions.length; i++) assert.ok(positions[i - 1] < positions[i], `${order[i - 1]} before ${order[i]}`);
  const alarm = r.calls[index(r.calls, "put-metric-alarm")];
  for (const part of ["arn:aws:automate:us-east-2:ec2:stop", "--period 600", "--evaluation-periods 3", "LessThanThreshold"]) {
    assert.ok(alarm.includes(part), part);
  }
  // The benchmark sources the read-only fixtures credentials on the VM; no secret is passed.
  assert.ok(r.calls[index(r.calls, "/opt/axon/run-baseline.sh")].includes(". /etc/axon/r2-fixtures-readonly.env"));
  assert.equal(index(r.calls, "create-schedule"), -1, "no scheduler without an execution role");
  assert.equal(index(r.calls, "terminate"), -1);
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.final_state, "stopped");
  assert.equal(receipt.off_instance_switch.cloudwatch_alarm, "deleted");
  assert.equal(receipt.hourly_usd, 0.4032);
  assert.ok(receipt.billed_hours_estimate > 0 && receipt.cost_estimate_usd > 0);
  assert.match(r.text, /instance state: stopped/);
  // Ids are masked everywhere it prints and in the receipt.
  assert.ok(!r.text.includes(INSTANCE) && !r.text.includes(ACCOUNT), r.text);
  assert.ok(!JSON.stringify(receipt).includes(INSTANCE));
});

test("with an execution role the one-time scheduler stop is added and removed", () => {
  const box = sandbox({ scheduler_role_arn: "arn:aws:iam::123456789012:role/scheduler-stop" });
  const r = run(box, GUARDED(box));
  assert.equal(r.code, 0, r.text);
  assert.ok(index(r.calls, "put-metric-alarm") < index(r.calls, "create-schedule"));
  assert.ok(index(r.calls, "create-schedule") < index(r.calls, "/opt/axon/run-baseline.sh"));
  assert.ok(index(r.calls, "wait instance-stopped") < index(r.calls, "delete-schedule"));
  assert.ok(r.calls[index(r.calls, "create-schedule")].includes("ec2:stopInstances"));
});

test("an unconfirmed timer stops the instance before any benchmark work", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box), { STUB_TIMER: "missing" });
  assert.equal(r.code, 5, r.text);
  assert.equal(index(r.calls, "/opt/axon/run-baseline.sh"), -1, "no benchmark");
  assert.equal(index(r.calls, "put-metric-alarm"), -1);
  assert.ok(index(r.calls, "start-instances") < index(r.calls, "stop-instances"));
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.final_state, "stopped");
  assert.equal(receipt.benchmark, "not-run");
});

test("a failed benchmark still stops the instance and deletes the alarm", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box), { STUB_BENCH: "Failed" });
  assert.equal(r.code, 7, r.text);
  assert.ok(index(r.calls, "stop-instances") > index(r.calls, "/opt/axon/run-baseline.sh"));
  assert.ok(index(r.calls, "delete-alarms") > index(r.calls, "wait instance-stopped"));
  assert.equal(JSON.parse(readFileSync(box.receipt, "utf8")).benchmark, "Failed");
});

test("an instance that is not confirmed stopped keeps the alarm as the backstop", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box), { STUB_FINAL: "stopping" });
  assert.equal(r.code, 6, r.text);
  assert.equal(index(r.calls, "delete-alarms"), -1);
  assert.match(r.text, /leaving the alarm/);
});

async function interruptDuringPoll(t, poll, expected) {
  const box = sandbox();
  const child = spawn("bash", [script, ...GUARDED(box)], { env: env(box, { STUB_HOLD_POLL: poll }) });
  let text = "";
  child.stdout.on("data", (d) => (text += d));
  child.stderr.on("data", (d) => (text += d));
  const exited = new Promise((resolve) => child.once("exit", resolve));
  try {
    await t.waitFor(() => assert.ok(existsSync(`${box.log}.${poll}`), text), { timeout: 10_000 });
  } finally {
    child.kill("SIGINT");
    assert.equal(await exited, 130, text);
  }
  const calls = readFileSync(box.log, "utf8").trim().split("\n");
  const bench = index(calls, "/opt/axon/run-baseline.sh");
  const stop = index(calls, "stop-instances");
  const stopped = index(calls, "wait instance-stopped");
  const polled = index(calls, `--command-id cmd-${poll}`);
  assert.ok(polled >= 0 && stop > polled && stopped > stop, text);
  if (poll === "timer") {
    assert.equal(bench, -1);
    assert.equal(index(calls, "put-metric-alarm"), -1);
  } else {
    assert.ok(bench >= 0 && bench < stop, text);
    assert.ok(index(calls, "delete-alarms") > stopped, text);
  }
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.final_state, "stopped");
  assert.equal(receipt.benchmark, expected);
}

test("SIGINT while arming the timer leaves the benchmark not-run", (t) => interruptDuringPoll(t, "timer", "not-run"));
test("SIGINT during the running benchmark records interrupted", async (t) => {
  await interruptDuringPoll(t, "bench", "interrupted");
});
