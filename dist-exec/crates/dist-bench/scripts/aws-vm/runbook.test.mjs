// The AWS baseline runbook against a stub `aws` CLI that records every call (no AWS account,
// no network): the hosted guard's refusals, the order of the safeties, and the stop-on-exit
// path on success, on a failed safety, on a failed benchmark and on Ctrl-C. `node --test`.
import { after, test } from "node:test";
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const script = join(here, "baseline-runbook.sh");
const INSTANCE = "i-0123456789abcdef0";
const ACCOUNT = "123456789012";
const FIXTURE_SHA = "a".repeat(64);
const REVISION = "b".repeat(40);
const BINARY_SHA = "e".repeat(64);
const BOOT_ID = "00000000-0000-0000-0000-000000000001";
const ATTEMPTS_HASH = "c".repeat(64);
const ATTEMPTS_PATH = "/var/tmp/axon-native-baseline.A1b2C3d4/attempts.json";
const RETAIN_BUCKET = "axon-private-staging";
const RETAIN_CMD = "00000000-0000-0000-0000-000000000002";
const BUCKET = "axon-dist-bench-fixtures";
const PINS = { fact: 1, dim: 0 };
// A fixed, valid test nonce (32 lowercase hex) that carries the test account id as a 12-digit run.
// Production draws it from secrets.token_hex; the sandbox shim below pins only that one call.
const FIXED_NONCE = `ab${ACCOUNT}cdef0123456789abcd`;
const REAL_PYTHON = spawnSync("/bin/sh", ["-c", "command -v python3"], { encoding: "utf8" }).stdout.trim();
// Runs the real guest loader (r2-bootstrap.py) on the argv captured from the SSM handoff. Only the
// filesystem roots are redirected (RUN, BOOT_ID, MOUNTS); the polled path is mapped back to /run.
const HANDOFF_HARNESS = `import importlib.util, json, os, sys
from pathlib import Path
from unittest.mock import patch

loader, root, boot_file, mounts, instance, boot, nonce, until = sys.argv[1:9]
spec = importlib.util.spec_from_file_location("guest_loader", loader)
guest = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guest)
if guest.RUN != Path("/run"):
    sys.exit("the real loader's RUN is not /run")
polled = []
real_open = os.open

def recording_open(path, *args, **kwargs):
    polled.append(str(path).replace(root, "/run", 1))
    return real_open(path, *args, **kwargs)

def stop_after_first_poll(_seconds):
    raise TimeoutError("harness stops the loader after its first poll")

with patch.object(guest, "RUN", Path(root)), patch.object(guest, "BOOT_ID", Path(boot_file)), \\
        patch.object(guest, "MOUNTS", Path(mounts)), patch.object(os, "geteuid", return_value=0), \\
        patch.object(os, "open", side_effect=recording_open), \\
        patch.object(guest.time, "sleep", side_effect=stop_after_first_poll):
    try:
        guest.wait_for_credentials(instance, boot, nonce, int(until))
    except TimeoutError:
        pass
print(json.dumps({"polled": polled}))
`;

function summary(status, levels = [1, 8], tier = "tiny/") {
  const widths = { W1: 3, W2: 10, W3: 3, W4: 4, J: 6, B: 4, S: 4, O: 3, K: 3, R: 4 };
  const workloads = Object.entries(widths).map(([workload, width]) => ({
    workload, sql_sha256: "d".repeat(64),
    digest: { rows: 3, types: Array(width).fill(workload === "W2" ? 'Timestamp(µs, "UTC")' : "Int64"),
      value: ["O", "K"].includes(workload) ? "sequence:" + "5".repeat(64) : "multiset:" + "5".repeat(48) },
    attempted: 2 * levels.reduce((n, c) => n + c, 0), complete: true,
  }));
  if (status === "failed") workloads.splice(1, 9, {
    ...workloads[1], attempted: levels[0], complete: false, digest: null,
  });
  return {
    schema: "axon-native-baseline-summary-v1", source: { revision: REVISION, tracked_tree: "clean", binary_sha256: BINARY_SHA },
    fixture_sha256: FIXTURE_SHA, fixture_prefix: tier, status, attempt_count: workloads.reduce((n, w) => n + w.attempted, 0),
    attempts_sha256: ATTEMPTS_HASH, attempts_path: ATTEMPTS_PATH,
    concurrency: levels, warm_reps: 1, deadline_ms: 600000,
    pins: Object.entries(PINS).map(([name, version]) => [name, `s3://${BUCKET}/${tier}${name}/`, version]),
    workloads,
  };
}

// The stub: logs each call's arguments, answers by subcommand; behaviour via STUB_* variables.
//   STUB_START=lost   start-instances starts the instance, then the CLI fails (lost response)
//   STUB_TIMER=ok|empty|far|missing   the timer read-back (a real deadline, `USEC=`, +5 h, none)
//   STUB_FINAL=stopped|stopping       what the instance reaches after stop-instances
//   STUB_STOP=fail                    every stop-instances request fails
//   STUB_DESCRIBE=stopped             describe-instances always reads stopped (a stale view)
//   STUB_STALE=1                      the stopped state's transition time predates the run
//   STUB_WAIT_SLEEP=N                 wait instance-stopped takes N seconds
const STUB = `#!/usr/bin/env bash
echo "$*" >> "$STUB_LOG"
args="$*"
case "$args" in
  *"sts get-caller-identity"*)
    [[ "$args" == *"--query Account"* && "$args" == *"--output text"* ]] || exit 1
    echo "\${STUB_CALLER-$AWS_ACCOUNT_ID}"
    exit "\${STUB_STS_RC:-0}" ;;
  *describe-instance-attribute*)
    if [[ -n "\${STUB_DIAGNOSTIC:-}" ]]; then echo "caller account $AWS_ACCOUNT_ID" >&2; echo "$AWS_ACCOUNT_ID"; exit 42; fi
    echo "\${STUB_BEHAVIOR:-stop}" ;;
  *"ec2 describe-instances"*)
    if [[ "$args" == *InstanceType* ]]; then
      if [[ "$args" == *"--filters Name=tag:Purpose,Values=temporary-native-baseline"* &&
            "\${STUB_PURPOSE-temporary-native-baseline}" != temporary-native-baseline ]]; then
        echo None
        exit 0
      fi
      printf '%s\t%s\t%s\tUser initiated (2020-01-01 00:00:00 GMT)\n' "\${STUB_STATE:-stopped}" m7i.2xlarge "\${STUB_PROFILE:-arn:aws:iam::123456789012:instance-profile/baseline}"
    else
      if [[ -n "\${STUB_DESCRIBE:-}" ]]; then state=$STUB_DESCRIBE
      elif [[ -f "$STUB_LOG.stopped" ]]; then state=\${STUB_FINAL:-stopped}
      elif [[ -f "$STUB_LOG.started" ]]; then state=running
      else state=\${STUB_STATE:-stopped}; fi
      if [[ "$args" == *StateTransitionReason* ]]; then
        when="2020-01-01 00:00:00"
        [[ -f "$STUB_LOG.stopped" ]] && when=$(cat "$STUB_LOG.stopped")
        [[ -n "\${STUB_RECENT_STALE:-}" && -f "$STUB_LOG.recent-stale" ]] && when=$(cat "$STUB_LOG.recent-stale")
        [[ -n "\${STUB_STALE:-}" || -n "\${STUB_DESCRIBE:-}" ]] && when="2020-01-01 00:00:00"
        printf '%s\tUser initiated (%s GMT)\n' "$state" "$when"
      else echo "$state"; fi
    fi ;;
  *start-instances*)
    if [[ -n "\${STUB_RECENT_STALE:-}" ]]; then
      python3 -c 'import datetime,sys; print(datetime.datetime.fromtimestamp(int(sys.argv[1])-10, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))' "$STUB_EPOCH" > "$STUB_LOG.recent-stale"
    fi
    touch "$STUB_LOG.started"
    if [[ "\${STUB_START:-ok}" == lost ]]; then echo "Connection reset by peer" >&2; exit 255; fi ;;
  *stop-instances*)
    [[ "\${STUB_STOP:-ok}" == fail ]] && { echo "An error occurred (RequestLimitExceeded)" >&2; exit 255; }
    # EC2 records the transition when it happens. Later describe calls return that same time.
    [[ -n "\${STUB_RECENT_STALE:-}" ]] || sleep 1
    [[ -f "$STUB_LOG.started" ]] && date -u '+%Y-%m-%d %H:%M:%S' > "$STUB_LOG.stopped"
    printf '%s\n' "\${STUB_STOP_STATES:-running stopping}" ;;
  *"wait instance-stopped"*)
    [[ -n "\${STUB_WAIT_SLEEP:-}" ]] && sleep "$STUB_WAIT_SLEEP"
    [[ "\${STUB_WAITER:-ok}" == ok && "\${STUB_FINAL:-stopped}" == stopped ]] || exit 255 ;;
  *"wait instance-"*) ;;
  *describe-instance-information*) echo Online ;;
  *send-command*)
    if [[ "$args" == *shutdown* ]]; then
      echo cmd-timer
    elif [[ "$args" == *AXON_RETAIN_ATTEMPTS_PY* ]]; then
      [[ -z "\${STUB_LOST_UPLOAD:-}" ]] || exit 255
      echo "${RETAIN_CMD}"
    else
      echo cmd-bench
      touch "$STUB_LOG.bench"
      attempt_dir='(/var/tmp/axon-native-baseline[.][a-zA-Z0-9]{8})'
      if [[ "$args" == *"mkdir -m 700 --"* && "$args" =~ $attempt_dir ]]; then
        printf '%s\\n' "\${BASH_REMATCH[1]}/attempts.json" > "$STUB_LOG.attempts"
      fi
      pattern='python3 -I - (i-[0-9a-f]+) ([0-9a-f-]+) ([0-9a-f]+)'
      if [[ "$args" =~ $pattern ]]; then
        case "\${STUB_BOOTSTRAP:-ready}" in
          ready) printf 'AXON_R2_BOOTSTRAP_READY %s %s\\n' "\${BASH_REMATCH[3]}" "\${BASH_REMATCH[2]}" > "$STUB_LOG.bootstrap" ;;
          wrong) printf 'AXON_R2_BOOTSTRAP_READY wrong-boot-and-nonce\\n' > "$STUB_LOG.bootstrap" ;;
        esac
      fi
    fi ;;
  *get-command-invocation*)
    if [[ "$args" == *cmd-timer* ]]; then
      if [[ "$args" == *StandardOutputContent* ]]; then
        minutes=$(grep -o 'shutdown -h +[0-9]*' "$STUB_LOG" | head -1 | grep -o '[0-9]*$')
        case "\${STUB_TIMER:-ok}" in
          ok) printf 'USEC=%s000000\\nWARN_WALL=1\\nMODE=poweroff\\n' "$(( $(date +%s) + 60 * minutes ))" ;;
          empty) printf 'USEC=\\nWARN_WALL=1\\nMODE=poweroff\\n' ;;
          far) printf 'USEC=%s000000\\nMODE=poweroff\\n' "$(( $(date +%s) + 60 * minutes + 5 * 3600 ))" ;;
          near) printf 'USEC=%s000000\\nMODE=poweroff\\n' "$(( $(date +%s) + 60 * minutes - 60 ))" ;;
          *) ;;
        esac
        if grep -q 'BOOT_ID=' "$STUB_LOG" && [[ -z "\${STUB_MISSING_BOOT:-}" ]]; then
          printf 'BOOT_ID=${BOOT_ID}\\n'
        fi
      else echo Success; fi
    elif [[ "$args" == *"${RETAIN_CMD}"* ]]; then
      if [[ "$args" == *StandardOutputContent* ]]; then
        printf '%s\\n' "\${STUB_UPLOAD_OUTPUT-AXON_ATTEMPTS_RETAINED ${ATTEMPTS_HASH}}"
        exit "\${STUB_UPLOAD_OUTPUT_RC:-0}"
      else echo "\${STUB_UPLOAD_STATUS:-Success}"; fi
    else
      if [[ "$args" == *StandardOutputContent* ]]; then
        [[ ! -f "$STUB_LOG.bootstrap" ]] || cat "$STUB_LOG.bootstrap"
        result="$STUB_RESULT"
        if [[ -f "$STUB_LOG.attempts" ]]; then
          path=$(cat "$STUB_LOG.attempts")
          fixture_path="${ATTEMPTS_PATH}"
          result=\${result//"$fixture_path"/"$path"}
        fi
        printf '%s\\n' "$result"
      else echo "\${STUB_BENCH:-Success}"; fi
    fi ;;
  *create-schedule*) [[ -z "\${STUB_SCHEDULE_UNCONFIRMED:-}" ]] || exit 1 ;;
  *put-metric-alarm*|*delete-alarms*|*delete-schedule*) ;;
  *describe-alarms*) [[ -z "\${STUB_ALARM_UNCONFIRMED:-}" ]] || exit 1
    printf 'True\\tarn:aws:automate:us-east-2:ec2:stop\\n' ;;
  *) echo "stub: unexpected call: $args" >&2; exit 1 ;;
esac
`;

const sandboxes = [];
after(() => {
  for (const dir of sandboxes) rmSync(dir, { recursive: true, force: true });
});

function sandbox(config = {}, { nonce } = {}) {
  const dir = mkdtempSync(join(tmpdir(), "axon-runbook-"));
  sandboxes.push(dir);
  const bin = join(dir, "bin");
  spawnSync("mkdir", ["-p", bin]);
  writeFileSync(join(bin, "aws"), STUB);
  chmodSync(join(bin, "aws"), 0o755);
  if (nonce) {
    // Test-only: intercepts only an invocation of exactly two argv entries, `-c` and the production
    // statement. That statement still runs: the real secrets.token_hex(16) executes, with token_bytes
    // (the only entropy source) pinned to the fixed nonce's bytes. Any other shape, such as a split -c
    // program or an extra argument, is not intercepted and draws real entropy, so it cannot hide.
    writeFileSync(join(bin, "python3"), `#!/usr/bin/env bash
if [[ $# -eq 2 && "$1" == "-c" && "$2" == "import secrets; print(secrets.token_hex(16))" ]]; then
  exec ${REAL_PYTHON} -c 'import secrets, sys
secrets.token_bytes = lambda n: bytes.fromhex(sys.argv[1])[:n]
exec(sys.argv[2])' ${nonce} "$2"
fi
exec ${REAL_PYTHON} "$@"
`);
    chmodSync(join(bin, "python3"), 0o755);
  }
  // Only the runbook's observation advances. The EC2 event is captured once at start.
  writeFileSync(join(bin, "date"), `#!/usr/bin/env bash
if [[ -n "\${STUB_RECENT_STALE:-}" && "$*" == "-u +%s" ]]; then
  [[ -f "$STUB_LOG.stopped" ]] && echo "$(( STUB_EPOCH + 120 ))" || echo "$STUB_EPOCH"
else
  exec /bin/date "$@"
fi
`);
  chmodSync(join(bin, "date"), 0o755);
  const cfg = {
    region: "us-east-2", instance_type: "m7i.2xlarge", hourly_usd: 0.4032, timer_minutes: 90,
    alarm_period_seconds: 600, alarm_evaluation_periods: 3, alarm_cpu_threshold: 5,
    scheduler_role_arn: "<OPTIONAL_SCHEDULER_EXECUTION_ROLE_ARN>",
    r2_env_file: "/etc/axon/r2-fixtures-readonly.env", benchmark_command: "/opt/axon/run-baseline.sh",
    fixtures_bucket: BUCKET, fixture_prefix: "tiny/", fact_snapshot_version: PINS.fact, dim_snapshot_version: PINS.dim,
    fixture_sha256: FIXTURE_SHA, source_revision: REVISION, binary_sha256: BINARY_SHA,
    ...config,
  };
  writeFileSync(join(dir, "aws-vm.json"), JSON.stringify(cfg));
  return { dir, bin, log: join(dir, "aws.log"), config: join(dir, "aws-vm.json"), receipt: join(dir, "receipt.json") };
}

const GUARDED = (box) => [
  "--config", box.config, "--instance-id", INSTANCE, "--allow-hosted", "--spend-cap-usd", "50",
  "--stop-owner", "ops on-call", "--bucket-allowlist", "axon-dist-bench-fixtures",
  "--receipt", box.receipt,
];

function env(box, extra = {}) {
  return {
    PATH: `${box.bin}:/usr/bin:/bin`, STUB_LOG: box.log, AWS_ACCOUNT_ID: ACCOUNT,
    STUB_EPOCH: String(Math.floor(Date.now() / 1000)),
    STUB_RESULT: "AXON_NATIVE_RECEIPT " + JSON.stringify(summary(extra.STUB_BENCH === "Failed" ? "failed" : "completed")),
    AXON_BASELINE_INSTANCE_IDS: `i-0aaaaaaaaaaaaaaaa, ${INSTANCE}`, ...extra,
  };
}

function run(box, args, extra) {
  const r = spawnSync("bash", [script, ...args], { env: env(box, extra), encoding: "utf8" });
  return { code: r.status, text: r.stdout + r.stderr, calls: existsSync(box.log) ? readFileSync(box.log, "utf8").trim().split("\n") : [] };
}

const index = (calls, needle) => calls.findIndex((c) => c.includes(needle));

// Parses the logged `ssm send-command` that hands the credentials to the guest. The JSON parameters
// are the logged argument between --parameters and the trailing --query. The guest command must be
// the whole bootstrap invocation through its heredoc marker, and its argv is split the way a POSIX
// shell splits it (shlex), so the arity is exact: python3, -I, -, instance, boot, nonce, deadline, command.
function handoff(calls) {
  const line = calls.find((c) => c.includes("send-command") && c.includes("python3 -I -"));
  assert.ok(line, "the handoff SSM command was sent");
  const start = line.indexOf("--parameters ") + "--parameters ".length;
  const parameters = JSON.parse(line.slice(start, line.lastIndexOf(" --query Command.CommandId")));
  assert.equal(parameters.commands.length, 1, "the handoff is a single guest command");
  const [command] = parameters.commands;
  const marker = "<<'AXON_R2_BOOTSTRAP_PY'\n";
  const at = command.indexOf(marker);
  assert.ok(at > 0 && command.endsWith("\nAXON_R2_BOOTSTRAP_PY"), "the loader is delivered whole through its heredoc marker");
  // Single physical line: the Python invocation and its heredoc operator share one line, separated by
  // exactly one space, and the first newline in the command is the one that ends the marker line.
  const prefix = command.slice(0, at);
  assert.ok(prefix.endsWith(" ") && !prefix.slice(0, -1).endsWith(" "), "exactly one space before the heredoc operator");
  assert.ok(!prefix.includes("\n") && command.indexOf("\n") === at + marker.length - 1, "no newline separates the command from its heredoc");
  const invocation = prefix.slice(0, -1);
  const split = spawnSync("python3", ["-I", "-c", "import json, shlex, sys; print(json.dumps(shlex.split(sys.stdin.read())))"], {
    input: invocation, encoding: "utf8",
  });
  assert.equal(split.status, 0, split.stderr);
  const argv = JSON.parse(split.stdout);
  assert.equal(argv.length, 8, `the handoff has exactly 8 argv entries, got ${argv.length}`);
  // Exact raw equality: the command up to and including the heredoc marker must equal the canonical
  // shell-quoted rendering of the parsed argv (the same shlex.quote join the runbook uses), with the
  // marker attached directly to it. A command separator, a newline or any other extra text before the
  // marker cannot match, and no general shell parser is involved.
  const canonical = spawnSync("python3", ["-I", "-c", "import shlex, sys; print(' '.join(map(shlex.quote, sys.argv[1:])))", ...argv.slice(1)], {
    encoding: "utf8",
  });
  assert.equal(canonical.status, 0, canonical.stderr);
  const canonicalLine = `python3 ${canonical.stdout.replace(/\n$/, "")}`;
  assert.equal(command.slice(0, at + marker.length), `${canonicalLine} ${marker}`, "the heredoc is attached to the exact canonical invocation");
  const source = command.slice(at + marker.length, -"\nAXON_R2_BOOTSTRAP_PY".length);
  return { argv, source, guest: argv[7] };
}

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
    [without("--spend-cap-usd"), {}, "explicit positive spend cap"],
    [without("--bucket-allowlist"), {}, "bucket allowlist"],
    [[...without("--bucket-allowlist"), "--bucket-allowlist", "someone-elses-bucket"], {}, "bucket allowlist"],
    [[...without("--spend-cap-usd"), "--spend-cap-usd", "0"], {}, "spend cap"],
    [[...full, "--timer-minutes", "181"], {}, "--timer-minutes"],
    [[...full, "--retain-attempts-bucket"], {}, "private AWS staging bucket"],
    [[...full, "--retain-attempts-bucket", BUCKET], {}, "private AWS staging bucket"],
    [[...full, "--retain-attempts-bucket", RETAIN_BUCKET, "--timer-minutes", "5"], {}, "longer than five minutes"],
    [[...without("--spend-cap-usd"), "--timer-minutes", "180", "--spend-cap-usd", "1"], {}, "covers the timer"],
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
  for (const cfg of [
    { fixture_prefix: null }, { fixture_prefix: "" }, { fixture_prefix: "/" },
    { fixture_prefix: "tiny" }, { fixture_prefix: "tiny//" }, { fixture_prefix: "../tiny/" },
    { fixture_prefix: "%74iny/" }, { fixture_prefix: "tiny/\n" },
    { fact_snapshot_version: "1" }, { fact_snapshot_version: null },
    { dim_snapshot_version: -1 }, { dim_snapshot_version: false },
  ]) {
    const bad = sandbox(cfg);
    const r = run(bad, GUARDED(bad));
    assert.equal(r.code, 2, r.text);
    assert.match(r.text, /fixture_prefix.*snapshot_version/);
    assert.deepEqual(r.calls, []);
  }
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

for (const [scenario, extra, diagnostic] of [
  ["incorrect caller account", { STUB_CALLER: "210987654321" }, "caller account"],
  ["missing caller account", { STUB_CALLER: "" }, "caller account"],
  ["failed STS lookup", { STUB_STS_RC: "42" }, "caller account"],
  ["missing instance Purpose", { STUB_PURPOSE: "" }, "Purpose=temporary-native-baseline"],
  ["incorrect instance Purpose", { STUB_PURPOSE: "production" }, "Purpose=temporary-native-baseline"],
]) {
  test(`${scenario} refuses before start`, () => {
    const box = sandbox();
    const r = run(box, GUARDED(box), extra);
    assert.equal(r.code, 4, r.text);
    assert.ok(r.text.includes(diagnostic), r.text);
    assert.doesNotMatch(r.text, /[0-9]{12}/);
    assert.equal(index(r.calls, "start-instances"), -1);
  });
}

test("the safeties run in order and the instance is stopped, the alarm deleted, a receipt written", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box));
  assert.equal(r.code, 0, r.text);
  const order = [
    "sts get-caller-identity",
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
  const before = r.calls[index(r.calls, "ec2 describe-instances")];
  assert.ok(before.includes(`--instance-ids ${INSTANCE}`));
  assert.ok(before.includes("--filters Name=tag:Purpose,Values=temporary-native-baseline"));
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
  assert.equal(receipt.waiter_succeeded, true);
  assert.deepEqual(receipt.stop_request, {previous: "running", current: "stopping"});
  assert.equal(receipt.attempts_retention, undefined);
  assert.equal(index(r.calls, "AXON_RETAIN_ATTEMPTS_PY"), -1);
  assert.equal(index(r.calls, "BOOT_ID="), -1);
  assert.equal(receipt.benchmark_result.attempt_count, 180);
  assert.equal(receipt.benchmark_result.attempts_sha256, ATTEMPTS_HASH);
  assert.deepEqual(receipt.benchmark_expected, {
    fixture_sha256: FIXTURE_SHA, source_revision: REVISION, binary_sha256: BINARY_SHA,
    fixtures_bucket: BUCKET, fixture_prefix: "tiny/", snapshot_versions: PINS,
  });
  assert.deepEqual(receipt.benchmark_result.pins, summary("completed").pins);
  const ssm = r.calls[index(r.calls, "/opt/axon/run-baseline.sh")];
  assert.ok(ssm.includes(`--catalog 'fact=s3://${BUCKET}/tiny/fact/,dim=s3://${BUCKET}/tiny/dim/' --fixture-prefix 'tiny/'`));
  assert.match(ssm, /--fixture-sha256 '[a-f0-9]{64}'/);
  assert.ok(ssm.includes('/var/tmp/axon-native-baseline.XXXXXXXX') && ssm.includes('/attempts.json'));
  assert.ok(receipt.observed_transition_unix > receipt.before.transition_unix);
  assert.ok(receipt.observed_transition_unix > receipt.start_unix);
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

test("an unconfirmed timer (none, an empty USEC=, a wrong deadline) stops the instance before any benchmark work", () => {
  for (const timer of ["missing", "empty", "far"]) {
    const box = sandbox();
    const r = run(box, GUARDED(box), { STUB_TIMER: timer });
    assert.equal(r.code, 5, `${timer}: ${r.text}`);
    assert.match(r.text, /timer could not be confirmed/);
    assert.equal(index(r.calls, "/opt/axon/run-baseline.sh"), -1, "no benchmark");
    assert.equal(index(r.calls, "put-metric-alarm"), -1);
    assert.ok(index(r.calls, "start-instances") < index(r.calls, "stop-instances"));
    const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
    assert.equal(receipt.final_state, "stopped");
    assert.equal(receipt.benchmark, "not-run");
    assert.match(receipt.status, /stopped after a failure \(exit 5\)/);
  }
});

test("a start whose response was lost is still stopped and reconciled", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box), { STUB_START: "lost" });
  assert.notEqual(r.code, 0, r.text);
  assert.ok(index(r.calls, "start-instances") >= 0);
  assert.ok(index(r.calls, "stop-instances") > index(r.calls, "start-instances"), r.calls.join("\n"));
  assert.equal(index(r.calls, "send-command"), -1, "nothing ran on the instance");
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.final_state, "stopped");
  assert.match(r.text, /instance state: stopped/);
});

test("a confirmed stop with an unwritable completion receipt fails", () => {
  const box = sandbox();
  box.receipt = join(box.dir, "missing-directory", "receipt.json");
  const r = run(box, GUARDED(box));
  assert.notEqual(r.code, 0, r.text);
  assert.match(r.text, /instance state: stopped \(confirmed: yes\)/);
  assert.match(r.text, /completion receipt could not be persisted/i);
  assert.ok(!existsSync(box.receipt));
});

test("a receipt sync failure preserves the previous receipt and exits nonzero", () => {
  const box = sandbox();
  writeFileSync(box.receipt, "previous receipt");
  writeFileSync(join(box.dir, "sitecustomize.py"), [
    "import os",
    "def fail_sync(fd):",
    "    raise OSError('simulated receipt sync failure')",
    "os.fsync = fail_sync",
  ].join("\n"));
  const r = run(box, GUARDED(box), { PYTHONPATH: box.dir });
  assert.notEqual(r.code, 0, r.text);
  assert.match(r.text, /completion receipt could not be persisted/i);
  assert.equal(readFileSync(box.receipt, "utf8"), "previous receipt");
});

test("failed-stop diagnostics report only backstops established by this run", () => {
  for (const [extra, timer, alarm, schedule] of [
    [{ STUB_START: "lost" }, "no", "no", "no"],
    [{ STUB_TIMER: "empty" }, "unconfirmed", "no", "no"],
    [{ STUB_ALARM_UNCONFIRMED: "1" }, "shutdown -h +90 (read back)", "unconfirmed", "no"],
    [{ STUB_SCHEDULE_UNCONFIRMED: "1" }, "shutdown -h +90 (read back)", "yes", "unconfirmed"],
    [{}, "shutdown -h +90 (read back)", "yes", "yes"],
  ]) {
    const box = sandbox({ scheduler_role_arn: `arn:aws:iam::${ACCOUNT}:role/scheduler-stop` });
    const r = run(box, GUARDED(box), { STUB_STOP_STATES: "stopped stopped", ...extra });
    assert.equal(r.code, 6, r.text);
    const failure = JSON.parse(readFileSync(box.receipt.replace(".json", ".FAILURE.json")));
    assert.equal(failure.on_instance_timer, timer);
    assert.deepEqual(failure.off_instance_switch, { cloudwatch_alarm: alarm, scheduler: schedule });
    assert.ok(r.text.includes(`timer=${timer}, alarm=${alarm}, schedule=${schedule}`), r.text);
    assert.match(r.text, /stop it by hand/i);
    assert.doesNotMatch(r.text, /stay in place/);
    assert.equal(index(r.calls, "delete-alarms"), -1);
    assert.equal(index(r.calls, "delete-schedule"), -1);
    if (Object.keys(extra).length) assert.equal(index(r.calls, "/opt/axon/run-baseline.sh"), -1);
  }
});

test("a failed benchmark still stops the instance and deletes the alarm", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box), { STUB_BENCH: "Failed" });
  assert.equal(r.code, 7, r.text);
  assert.ok(index(r.calls, "stop-instances") > index(r.calls, "/opt/axon/run-baseline.sh"));
  assert.ok(index(r.calls, "delete-alarms") > index(r.calls, "wait instance-stopped"));
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.benchmark, "Failed");
  assert.equal(receipt.benchmark_result.status, "failed");
  assert.equal(receipt.benchmark_result.attempt_count, 19);
  assert.equal(receipt.benchmark_result.attempts_sha256, ATTEMPTS_HASH);
  assert.equal(receipt.benchmark_result.workloads[1].complete, false);
});

test("retention binds the validated native summary to a create-only upload before stop", () => {
  const keys = [];
  for (const config of [{}, { r2_bootstrap_seconds: 30 }]) {
    const box = sandbox(config);
    const r = run(box, [...GUARDED(box), "--retain-attempts-bucket", RETAIN_BUCKET]);
    assert.equal(r.code, 0, r.text);
    const receipt = JSON.parse(readFileSync(box.receipt));
    const retained = receipt.attempts_retention;
    assert.equal(receipt.benchmark, "Success");
    assert.equal(receipt.final_state, "stopped");
    assert.equal(retained.status, "retained");
    assert.equal(retained.bucket, RETAIN_BUCKET);
    assert.equal(retained.sha256, receipt.benchmark_result.attempts_sha256);
    assert.equal(retained.command_id, RETAIN_CMD);
    assert.match(retained.key, /^outputs\/native-baseline\/[a-f0-9]{32}\/attempts\.json$/);
    keys.push(retained.key);
    const upload = index(r.calls, "AXON_RETAIN_ATTEMPTS_PY");
    const benchRead = index(r.calls, "--command-id cmd-bench --instance-id " + INSTANCE + " --query StandardOutputContent");
    const uploadRead = index(r.calls, `--command-id ${RETAIN_CMD} --instance-id ${INSTANCE} --query StandardOutputContent`);
    assert.ok(benchRead > index(r.calls, "describe-alarms") && upload > benchRead);
    assert.ok(uploadRead > upload && uploadRead < index(r.calls, "stop-instances"));
    const path = receipt.benchmark_result.attempts_path;
    const benchSend = index(r.calls, "/opt/axon/run-baseline.sh");
    assert.ok(r.calls[benchSend].includes(path.replace("/attempts.json", "")));
    assert.match(r.calls[upload], new RegExp(`--instance-ids ${INSTANCE} .*${BOOT_ID} ${ACCOUNT} ${RETAIN_BUCKET}`));
    assert.ok(r.calls[upload].includes(`${retained.key} ${path} ${ATTEMPTS_HASH}`));
    assert.ok(!r.text.includes(ACCOUNT) && !r.text.includes("AXON_ATTEMPTS_RETAINED"));
  }
  assert.notEqual(...keys);
});

test("failed or ambiguous retention still stops and preserves the benchmark result", () => {
  for (const stub of [
    { STUB_UPLOAD_STATUS: "Failed", STUB_UPLOAD_OUTPUT: "private guest text" },
    { STUB_UPLOAD_OUTPUT: "AXON_ATTEMPTS_RETAINED " + "0".repeat(64) },
    { STUB_UPLOAD_OUTPUT_RC: "255" },
    { STUB_LOST_UPLOAD: "1" },
  ]) {
    const box = sandbox();
    const r = run(box, [...GUARDED(box), "--retain-attempts-bucket", RETAIN_BUCKET], stub);
    assert.equal(r.code, 9, r.text);
    const receipt = JSON.parse(readFileSync(box.receipt));
    assert.equal(receipt.attempts_retention.status, "unconfirmed");
    assert.equal(receipt.attempts_retention.sha256, ATTEMPTS_HASH);
    assert.match(receipt.attempts_retention.key, /^outputs\/native-baseline\//);
    assert.equal(receipt.benchmark, "Success");
    assert.equal(receipt.benchmark_result.status, "completed");
    assert.equal(receipt.final_state, "stopped");
    assert.equal(receipt.off_instance_switch.cloudwatch_alarm, "deleted");
    assert.doesNotMatch(r.text + JSON.stringify(receipt), /private guest text|AXON_ATTEMPTS_RETAINED/);
  }
});

test("retention needs a confirmed boot and completed benchmark, and stop failure takes precedence", () => {
  for (const [stub, code, status] of [
    [{ STUB_MISSING_BOOT: "1" }, 5, "not-attempted"],
    [{ STUB_BENCH: "Failed" }, 7, "not-attempted"],
    [{ STUB_RESULT: "private guest text" }, 7, "not-attempted"],
    [{ STUB_UPLOAD_STATUS: "Failed", STUB_STOP_STATES: "stopped stopped" }, 6, "unconfirmed"],
  ]) {
    const box = sandbox();
    const r = run(box, [...GUARDED(box), "--retain-attempts-bucket", RETAIN_BUCKET], stub);
    assert.equal(r.code, code, r.text);
    const path = code === 6 ? box.receipt.replace(".json", ".FAILURE.json") : box.receipt;
    const receipt = JSON.parse(readFileSync(path));
    assert.equal(receipt.attempts_retention.status, status);
    assert.ok(index(r.calls, "stop-instances") >= 0);
    assert.equal(index(r.calls, "AXON_RETAIN_ATTEMPTS_PY") >= 0, status === "unconfirmed");
  }
});

test("invalid or mismatched attempt metadata is refused before uploader submission", () => {
  for (const [metadata, code] of [
    [{ attempts_path: "/var/tmp/axon-native-baseline.OtherRun/attempts.json" }, 9],
    [{ attempts_path: "/var/tmp/attempts.json" }, 7],
    [{ attempts_sha256: ATTEMPTS_HASH.toUpperCase() }, 7],
    [{ attempts_sha256: undefined }, 7],
  ]) {
    const box = sandbox();
    const result = { ...summary("completed"), ...metadata };
    const r = run(box, [...GUARDED(box), "--retain-attempts-bucket", RETAIN_BUCKET], {
      STUB_RESULT: "AXON_NATIVE_RECEIPT " + JSON.stringify(result),
    });
    assert.equal(r.code, code, r.text);
    assert.equal(index(r.calls, "AXON_RETAIN_ATTEMPTS_PY"), -1);
    const receipt = JSON.parse(readFileSync(box.receipt));
    assert.deepEqual(receipt.attempts_retention, {
      status: "not-attempted", bucket: RETAIN_BUCKET, key: null, sha256: null, command_id: null,
    });
    assert.equal(receipt.final_state, "stopped");
    assert.equal(receipt.off_instance_switch.cloudwatch_alarm, "deleted");
    if (code === 9) {
      assert.match(r.text, /invalid metadata for this run/);
      assert.equal(receipt.benchmark, "Success");
      assert.deepEqual(receipt.benchmark_result, result);
    } else {
      assert.equal(receipt.benchmark, "invalid-result-receipt");
      assert.equal(receipt.benchmark_result, null);
    }
  }
});

test("bounded decoder accepts native schedules and rejects invalid result evidence", () => {
  const parse = (result, ssmStatus, tier = "tiny/") => spawnSync("python3", [
    join(here, "result-summary.py"), FIXTURE_SHA, REVISION, BINARY_SHA,
    `s3://${BUCKET}/${tier}`, tier, String(PINS.fact), String(PINS.dim), ssmStatus,
  ], { input: "AXON_NATIVE_RECEIPT " + JSON.stringify(result), encoding: "utf8" });
  for (const levels of [[1], [8], [1, 8], [8, 1]]) {
    for (const status of ["completed", "failed"]) {
      const result = summary(status, levels);
      const output = parse(result, status === "completed" ? "Success" : "Failed");
      assert.equal(output.status, 0, output.stderr);
      assert.deepEqual(JSON.parse(output.stdout), result);
    }
  }
  const badWidth = summary("completed");
  badWidth.workloads[0].digest.types.pop();
  assert.equal(parse(badWidth, "Success").status, 1);
  const badCount = summary("failed", [8]);
  badCount.workloads[1].attempted--;
  badCount.attempt_count--;
  assert.equal(parse(badCount, "Failed").status, 1);
  const larger = summary("completed", [1], "10g/");
  assert.equal(parse(larger, "Success", "10g/").status, 0);
  assert.equal(parse(larger, "Success").status, 1);
  assert.equal(parse({ ...larger, fixture_prefix: "tiny/" }, "Success", "10g/").status, 1);
  for (const uri of [
    `s3://${BUCKET}/fact/`, `s3://${BUCKET}/tiny-extra/fact/`, `s3://${BUCKET}/tiny/nested/fact/`,
    `s3://${BUCKET}/tiny/%66act/`, `s3://${BUCKET}/tiny/dim/`, "s3://other-bucket/tiny/fact/",
    `r2://${BUCKET}/tiny/fact/`, `s3://${BUCKET}/tiny/fact`, `s3://${BUCKET}/tiny/fact//`,
  ]) {
    const wrong = summary("completed");
    wrong.pins[0][1] = uri;
    assert.equal(parse(wrong, "Success").status, 1, uri);
  }
  for (const version of [0, "1", true]) {
    const wrong = summary("completed");
    wrong.pins[0][2] = version;
    assert.equal(parse(wrong, "Success").status, 1);
  }
});

test("tiny W1 smoke requires version-zero tiny pins before contacting AWS", () => {
  for (const config of [
    { benchmark_mode: "typo" }, { benchmark_mode: null },
    { benchmark_mode: "tiny-w1-smoke" },
    { benchmark_mode: "tiny-w1-smoke", fact_snapshot_version: 0, fixture_prefix: "1g/" },
    { benchmark_mode: "tiny-w1-smoke", fact_snapshot_version: 0, dim_snapshot_version: 1 },
  ]) {
    const box = sandbox(config);
    const r = run(box, GUARDED(box));
    assert.equal(r.code, 2, r.text);
    assert.match(r.text, /benchmark_mode/);
    assert.deepEqual(r.calls, []);
  }
});

test("tiny W1 smoke binds the guarded command and receipt to exactly one typed W1 attempt", () => {
  const mode = "tiny-w1-smoke";
  const result = summary("completed", [1]);
  result.mode = mode;
  result.pins[0][2] = 0;
  result.warm_reps = 0;
  result.attempt_count = 1;
  result.workloads.length = 1;
  const w1 = result.workloads[0];
  w1.attempted = 1;
  w1.sql_sha256 = "afc9bb7162995efe8d07090cf2f56ff7f14ea509b0641298c9a6022c70a13f7f";
  const line = (doc) => "AXON_NATIVE_RECEIPT " + JSON.stringify(doc);
  const box = sandbox({ benchmark_mode: mode, fact_snapshot_version: 0 });
  const r = run(box, GUARDED(box), { STUB_RESULT: line(result) });
  assert.equal(r.code, 0, r.text);
  const benchmark = index(r.calls, "/opt/axon/run-baseline.sh --tiny-w1-smoke");
  assert.ok(benchmark > index(r.calls, "describe-alarms"));
  assert.ok(benchmark < index(r.calls, "stop-instances"));
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.benchmark_expected.mode, mode);
  assert.deepEqual(receipt.benchmark_result, result);

  const decode = (output, expectedMode = mode, status = "Success") => spawnSync("python3", [
    join(here, "result-summary.py"), FIXTURE_SHA, REVISION, BINARY_SHA,
    `s3://${BUCKET}/tiny/`, "tiny/", "0", "0", status, expectedMode,
  ], { input: output, encoding: "utf8" });
  const failed = line({
    ...result, status: "failed", workloads: [{ ...w1, digest: null, complete: false }],
  });
  assert.equal(decode(failed, mode, "Failed").status, 0);
  assert.equal(decode(failed).status, 1);
  assert.equal(decode(line(result), "matrix").status, 1);
  for (const output of [
    "", "AXON_NATIVE_RECEIPT {", line(result) + "\n" + line(result),
    line(result).replace('"warm_reps":0', '"warm_reps":1,"warm_reps":0'),
    line(summary("completed")),
    line({ ...result, mode: undefined }),
    line({ ...result, concurrency: [true] }),
    line({ ...result, warm_reps: 1 }),
    line({ ...result, attempt_count: 2 }),
    line({ ...result, workloads: [] }),
    line({ ...result, workloads: [{ ...w1, workload: "W2" }] }),
    line({ ...result, workloads: [{ ...w1, sql_sha256: "0".repeat(64) }] }),
    line({ ...result, workloads: [{ ...w1, digest: { ...w1.digest, types: ["Int64", "UInt64", "Int64"] } }] }),
  ]) {
    const rejected = decode(output);
    assert.equal(rejected.status, 1, output);
    assert.equal(rejected.stdout, "");
  }
  const wrong = sandbox({ benchmark_mode: mode, fact_snapshot_version: 0 });
  const invalid = run(wrong, GUARDED(wrong), { STUB_RESULT: line(summary("completed")) });
  assert.equal(invalid.code, 7, invalid.text);
  const failure = JSON.parse(readFileSync(wrong.receipt, "utf8"));
  assert.equal(failure.benchmark, "invalid-result-receipt");
  assert.equal(failure.benchmark_result, null);
  assert.equal(failure.final_state, "stopped");
});

const JOIN_CONFIG = {
  benchmark_mode: "1g-j-c8-focus", fixture_prefix: "1g/",
  fact_snapshot_version: 0, dim_snapshot_version: 0,
  memory_bytes: 2147483648, spill_bytes: 4294967296,
};

test("1g J c8 focus refuses invalid pins, tier, or caps before any AWS invocation", () => {
  for (const override of [
    { fixture_prefix: "tiny/" }, { fact_snapshot_version: 1 }, { dim_snapshot_version: 1 },
    { memory_bytes: undefined }, { memory_bytes: "2147483648" }, { memory_bytes: 0 },
    { memory_bytes: 8 * 2 ** 30 + 1 }, { spill_bytes: true }, { spill_bytes: 64 * 2 ** 30 + 1 },
  ]) {
    const box = sandbox({ ...JOIN_CONFIG, ...override });
    const r = run(box, GUARDED(box));
    assert.equal(r.code, 2, r.text);
    assert.match(r.text, /benchmark_mode.*1g-j-c8-focus/);
    assert.deepEqual(r.calls, []);
  }
});

test("1g J c8 focus binds one exact typed workload and 16 attempts to the guarded run", () => {
  const { benchmark_mode: mode, fixture_prefix: tier, memory_bytes, spill_bytes } = JOIN_CONFIG;
  const matrix = summary("completed", [8], tier);
  const j = {
    ...matrix.workloads.find((w) => w.workload === "J"),
    sql_sha256: "343b205bc7bafa949ad29b11ff47c4c79fe37bb250791165537aa7b3693f0bac",
  };
  j.digest.types = ["Int64", "Int64", "Decimal128(28, 4)", "Int64", "Int64", "Utf8"];
  const pins = matrix.pins.map(([name, uri]) => [name, uri, 0]);
  const result = { ...matrix, mode, pins, memory_bytes, spill_bytes, attempt_count: 16, workloads: [j] };
  const line = (doc) => "AXON_NATIVE_RECEIPT " + JSON.stringify(doc);
  const box = sandbox({
    ...JOIN_CONFIG, r2_bootstrap_seconds: 30,
    scheduler_role_arn: `arn:aws:iam::${ACCOUNT}:role/baseline-scheduler`,
  });
  const r = run(box, [...GUARDED(box), "--retain-attempts-bucket", RETAIN_BUCKET], { STUB_RESULT: line(result) });
  assert.equal(r.code, 0, r.text);
  const bench = index(r.calls, `--1g-j-c8-focus --memory-bytes ${memory_bytes} --spill-bytes ${spill_bytes}`);
  const upload = index(r.calls, "AXON_RETAIN_ATTEMPTS_PY");
  assert.ok(bench > index(r.calls, "describe-alarms"));
  assert.ok(bench > index(r.calls, "create-schedule"));
  assert.ok(r.calls[bench].includes("AXON_R2_BOOTSTRAP_PY"));
  assert.match(r.calls[bench], /--fixture-prefix .*1g\//);
  assert.ok(bench < upload && upload < index(r.calls, "stop-instances"));
  const receipt = JSON.parse(readFileSync(box.receipt));
  assert.deepEqual(receipt.benchmark_expected, {
    fixture_sha256: FIXTURE_SHA, source_revision: REVISION, binary_sha256: BINARY_SHA,
    fixtures_bucket: BUCKET, fixture_prefix: tier, snapshot_versions: { fact: 0, dim: 0 },
    mode, concurrency: [8], warm_reps: 1, memory_bytes, spill_bytes,
  });
  assert.deepEqual(receipt.benchmark_result, { ...result, attempts_path: receipt.benchmark_result.attempts_path });
  assert.equal(receipt.attempts_retention.status, "retained");
  assert.equal(receipt.attempts_retention.sha256, ATTEMPTS_HASH);
  assert.equal(receipt.final_state, "stopped");

  const decode = (doc, status = "Success") => spawnSync("python3", [
    join(here, "result-summary.py"), FIXTURE_SHA, REVISION, BINARY_SHA,
    `s3://${BUCKET}/${tier}`, tier, "0", "0", status, mode, String(memory_bytes), String(spill_bytes),
  ], { input: line(doc), encoding: "utf8" });
  assert.equal(decode(result).status, 0);
  const partial = { ...result, status: "failed", attempt_count: 8, workloads: [
    { ...j, attempted: 8, complete: false },
  ] };
  assert.equal(decode(partial, "Failed").status, 0);
  assert.equal(decode(partial).status, 1);
  for (const override of [
    { mode: undefined }, { fixture_prefix: "tiny/" }, { memory_bytes: 536870912 },
    { spill_bytes: String(spill_bytes) }, { pins: null }, { pins: [pins[0], ["dim", pins[1][1], 1]] },
    { warm_reps: 0 }, { warm_reps: 2 }, { concurrency: [1, 8] }, { attempt_count: 15 },
    { workloads: [] }, { workloads: [j, j] }, { workloads: [{ ...j, workload: "W1" }] },
    { workloads: [{ ...j, sql_sha256: "0".repeat(64) }] },
    { workloads: [{ ...j, digest: { ...j.digest, types: [...j.digest.types].fill("Int64", 2, 3) } }] },
    { attempt_count: 8, workloads: [{ ...j, attempted: 8, complete: true }] },
    { workloads: [{ ...j, complete: false }] },
  ]) {
    const decoded = decode({ ...result, ...override });
    assert.equal(decoded.status, 1, JSON.stringify(override));
    assert.equal(decoded.stdout, "");
  }
  const wrong = sandbox(JOIN_CONFIG);
  const failed = run(wrong, [...GUARDED(wrong), "--retain-attempts-bucket", RETAIN_BUCKET], {
    STUB_RESULT: line({ ...partial, status: "completed" }),
  });
  assert.equal(failed.code, 7, failed.text);
  assert.equal(index(failed.calls, "AXON_RETAIN_ATTEMPTS_PY"), -1);
  const failure = JSON.parse(readFileSync(wrong.receipt));
  assert.equal(failure.benchmark, "invalid-result-receipt");
  assert.equal(failure.benchmark_result, null);
  assert.equal(failure.final_state, "stopped");
});

test("the shipped VM command uses the sourced canonical endpoint and parses in /bin/bash", () => {
  const cfg = JSON.parse(readFileSync(join(here, "aws-vm.example.json"), "utf8"));
  const box = sandbox();
  const envFile = join(box.dir, "fixtures readonly.env");
  writeFileSync(envFile, "AWS_ENDPOINT_URL_S3=https://fixtures.invalid\n");
  const command = cfg.benchmark_command.replace(/^\/opt\/axon\/axon-dist-bench /, "printf '%s\\n' ");
  const r = spawnSync("/bin/bash", [
    "-c", `set -e; set -a; . "$1"; set +a; ${command}`, "--", envFile,
  ], { env: { AWS_ENDPOINT_URL_S3: "https://inherited.invalid", R2_ENDPOINT: "https://legacy.invalid" }, encoding: "utf8" });
  assert.equal(r.status, 0, r.stderr);
  assert.match(r.stdout, /^native-baseline\n--allow-remote\n--tables-s3-endpoint\nhttps:\/\/fixtures\.invalid\n/);
});

test("the guarded R2 bootstrap starts after both stop safeguards and binds readiness to this attempt", () => {
  const box = sandbox({ r2_bootstrap_seconds: 30 });
  const r = run(box, GUARDED(box));
  assert.equal(r.code, 0, r.text);
  const sent = index(r.calls, "python3 -I -");
  assert.ok(sent > index(r.calls, "describe-alarms"));
  assert.ok(sent < index(r.calls, "stop-instances"));
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  const boot = receipt.r2_bootstrap;
  assert.equal(boot.status, "ready");
  assert.equal(boot.boot_id, BOOT_ID);
  assert.match(boot.nonce, /^[0-9a-f]{32}$/);
  assert.equal(boot.timer_command_id, "cmd-timer");
  assert.equal(boot.benchmark_command_id, "cmd-bench");
  assert.match(r.calls[sent], /"executionTimeout": \["[1-9][0-9]*"\]/);
  assert.ok(r.calls[sent].includes(`${INSTANCE} ${BOOT_ID} ${boot.nonce} ${boot.wait_until_unix}`));
  assert.doesNotMatch(r.calls[sent], /r2-fixtures-readonly\.env/);
  assert.equal(r.text.includes(boot.nonce), false, r.text);
});

test("the R2 handoff is exact: both shutdown safeguards first, the real loader's path, the full status line", () => {
  const box = sandbox({ r2_bootstrap_seconds: 30 }, { nonce: FIXED_NONCE });
  const r = run(box, GUARDED(box));
  assert.equal(r.code, 0, r.text);
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  const boot = receipt.r2_bootstrap;
  assert.equal(boot.status, "ready");
  assert.equal(boot.nonce, FIXED_NONCE);
  assert.equal(boot.boot_id, BOOT_ID);

  // Both shutdown safeguards are in place before the credential handoff is sent: the on-instance
  // timer (sent first, read back in the mocks) and the CloudWatch stop alarm (created, then confirmed).
  const sent = index(r.calls, "python3 -I -");
  assert.ok(sent !== -1, r.text);
  const timer = index(r.calls, "shutdown -h +90");
  assert.ok(timer !== -1 && timer < sent, "on-instance timer precedes the handoff");
  // The timer must be read back successfully (status Success, then MODE/USEC/BOOT_ID output), not merely submitted.
  const timerStatus = r.calls.findIndex((c) => c.includes("get-command-invocation") && c.includes("cmd-timer") && c.endsWith("--query Status"));
  const timerRead = r.calls.findIndex((c) => c.includes("get-command-invocation") && c.includes("cmd-timer") && c.endsWith("--query StandardOutputContent"));
  assert.ok(timer < timerStatus && timerStatus < timerRead && timerRead < sent, "timer read-back completes before the handoff");
  assert.equal(receipt.on_instance_timer, "shutdown -h +90 (read back)");
  const alarm = index(r.calls, "put-metric-alarm");
  const confirmed = index(r.calls, "describe-alarms");
  assert.ok(alarm !== -1 && alarm < confirmed && confirmed < sent, "CloudWatch stop alarm is confirmed before the handoff");

  // The handoff boundary: the complete guest invocation, exact argv, and the loader source that is the
  // repository's r2-bootstrap.py (the runbook embeds the file with trailing newlines stripped).
  const h = handoff(r.calls);
  assert.deepEqual(h.argv.slice(0, 3), ["python3", "-I", "-"]);
  assert.deepEqual(h.argv.slice(3, 7), [INSTANCE, BOOT_ID, FIXED_NONCE, String(boot.wait_until_unix)]);
  assert.ok(h.guest.startsWith("set -e; umask 077; "), "the guest command is the bench payload under set -e");
  assert.equal(h.source, readFileSync(join(here, "r2-bootstrap.py"), "utf8").replace(/\n+$/, ""));

  // Real loader on the captured argv: the path it polls is the whole guest path, nothing rewritten.
  const root = join(box.dir, "run");
  mkdirSync(root);
  const loader = join(box.dir, "r2-bootstrap.py");
  const harness = join(box.dir, "loader-handoff.py");
  const bootFile = join(box.dir, "boot_id");
  const mounts = join(box.dir, "mountinfo");
  writeFileSync(loader, h.source);
  writeFileSync(harness, HANDOFF_HARNESS);
  writeFileSync(bootFile, BOOT_ID);
  writeFileSync(mounts, `1 0 0:1 / ${root} rw - tmpfs tmpfs rw\n`);
  const g = spawnSync("python3", ["-I", harness, loader, root, bootFile, mounts, ...h.argv.slice(3, 7)], { encoding: "utf8" });
  assert.equal(g.status, 0, g.stderr);
  assert.deepEqual(JSON.parse(g.stdout).polled, [`/run/axon-r2-${FIXED_NONCE}/credentials.json`]);

  // The human log: one exact status line, deadline from this attempt, no nonce, no guest path,
  // and account ids still masked (the nonce itself carries the account id).
  const armed = r.text.split("\n").filter((line) => line.includes("R2 bootstrap"));
  assert.equal(armed.length, 1, r.text);
  assert.match(armed[0], new RegExp(
    `^\\d{2}:\\d{2}:\\d{2}Z R2 bootstrap armed: until_unix=${boot.wait_until_unix} ` +
    "\\(guest nonce and credential path are recorded in the receipt, not printed\\)$",
  ));
  assert.equal(r.text.includes(FIXED_NONCE), false, r.text);
  assert.equal(r.text.includes("axon-r2"), false, r.text);
  assert.equal(r.text.includes(ACCOUNT), false, r.text);
  assert.ok(r.text.includes("<AWS_ACCOUNT_ID>"), r.text);
});

test("the human log masks account ids without rewriting the guest-facing status", () => {
  // The same mask_provider the script pipes every printed line through, extracted verbatim.
  const source = readFileSync(script, "utf8");
  const fn = source.match(/^mask_provider\(\) \{\n[\s\S]*?\n\}\n/m);
  assert.ok(fn, "mask_provider is defined in the runbook");
  // 9876543210987 is 13 digits, so it is not an account id and must pass through unchanged.
  const longer = "9876543210987";
  const line = `caller account ${ACCOUNT} longer ${longer} instance ${INSTANCE}`;
  const r = spawnSync("bash", ["-c", `instance=${INSTANCE}\n${fn[0]}\nmask_provider`], {
    input: `${line}\n`, encoding: "utf8",
  });
  assert.equal(r.status, 0, r.stderr);
  assert.ok(r.stdout.includes(`caller account <AWS_ACCOUNT_ID> longer ${longer}`), r.stdout);
  assert.equal(r.stdout.includes(ACCOUNT), false, r.stdout);
  assert.equal(r.stdout.includes(INSTANCE), false, r.stdout);
  assert.ok(r.stdout.includes("<INSTANCE_ID>"), r.stdout);
});

test("the guarded R2 bootstrap fails closed with a durable stop receipt", () => {
  for (const [extra, code, status] of [
    [{ STUB_MISSING_BOOT: "1" }, 5, "not-started"],
    [{ STUB_ALARM_UNCONFIRMED: "1" }, 1, "not-started"],
    [{ STUB_BOOTSTRAP: "missing", STUB_BENCH: "TimedOut" }, 7, "failed"],
    [{ STUB_BOOTSTRAP: "wrong" }, 7, "failed"],
  ]) {
    const box = sandbox({ r2_bootstrap_seconds: 30 });
    const r = run(box, GUARDED(box), extra);
    assert.equal(r.code, code, r.text);
    const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
    assert.equal(receipt.r2_bootstrap.status, status);
    assert.equal(receipt.benchmark_result, null);
    assert.equal(receipt.final_state, "stopped");
    assert.equal(index(r.calls, "python3 -I -") !== -1, code === 7);
  }
  const short = sandbox({ r2_bootstrap_seconds: 60, timer_minutes: 6 });
  const refused = run(short, GUARDED(short));
  assert.equal(refused.code, 2, refused.text);
  assert.deepEqual(refused.calls, []);
  const near = sandbox({ r2_bootstrap_seconds: 30, timer_minutes: 6 });
  const exhausted = run(near, GUARDED(near), { STUB_TIMER: "near" });
  assert.equal(exhausted.code, 5, exhausted.text);
  assert.equal(index(exhausted.calls, "python3 -I -"), -1);
  assert.equal(JSON.parse(readFileSync(near.receipt, "utf8")).r2_bootstrap.status, "insufficient-time");
});

test("the R2 bootstrap loader rejects invalid handoffs in guest-local mocks", () => {
  const r = spawnSync("python3", ["-B", join(here, "test_r2_bootstrap.py")], { encoding: "utf8" });
  assert.equal(r.status, 0, r.stderr);
});

test("the runbook sends and retains the selected larger-tier binding", () => {
  const box = sandbox({ fixture_prefix: "10g/" });
  const result = summary("completed", [1, 8], "10g/");
  const r = run(box, GUARDED(box), { STUB_RESULT: "AXON_NATIVE_RECEIPT " + JSON.stringify(result) });
  assert.equal(r.code, 0, r.text);
  assert.ok(r.calls.some((call) => call.includes(`--catalog 'fact=s3://${BUCKET}/10g/fact/,dim=s3://${BUCKET}/10g/dim/' --fixture-prefix '10g/'`)));
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.benchmark_expected.fixture_prefix, "10g/");
  assert.deepEqual(receipt.benchmark_result, result);
});

test("SSM success must carry a bounded completed result from the pinned source and fixture", () => {
  for (const output of [
    "bench output",
    "AXON_NATIVE_RECEIPT " + JSON.stringify({ ...summary("completed"), fixture_sha256: "0".repeat(64) }),
    "AXON_NATIVE_RECEIPT " + JSON.stringify({ ...summary("completed"), source: { ...summary("completed").source, revision: "0".repeat(40) } }),
    "AXON_NATIVE_RECEIPT " + JSON.stringify({ ...summary("completed"), source: { ...summary("completed").source, binary_sha256: "0".repeat(64) } }),
    "AXON_NATIVE_RECEIPT " + JSON.stringify({ ...summary("completed"), source: { ...summary("completed").source, tracked_tree: "dirty" } }),
    "AXON_NATIVE_RECEIPT " + JSON.stringify(summary("completed", [1, 8], "10g/")),
    "AXON_NATIVE_RECEIPT " + JSON.stringify(summary("failed")),
    "X".repeat(24_001),
  ]) {
    const box = sandbox();
    const r = run(box, GUARDED(box), { STUB_RESULT: output });
    assert.equal(r.code, 7, r.text);
    const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
    assert.equal(receipt.benchmark, "invalid-result-receipt");
    assert.equal(receipt.benchmark_result, null);
    assert.equal(receipt.final_state, "stopped");
    assert.ok(index(r.calls, "delete-alarms") > index(r.calls, "wait instance-stopped"));
    assert.match(r.text, /bounded result receipt missing or invalid/);
  }
});

test("an instance that never reaches stopped: no completion receipt, a loud FAILURE receipt, the alarm kept", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box), { STUB_FINAL: "stopping" });
  assert.equal(r.code, 6, r.text);
  assert.equal(index(r.calls, "delete-alarms"), -1);
  assert.ok(index(r.calls, "wait instance-stopped") >= 0);
  assert.match(r.text, /FAILURE: instance .* NOT confirmed stopped/);
  assert.ok(!existsSync(box.receipt), "no completion receipt");
  const failure = JSON.parse(readFileSync(box.receipt.replace(/\.json$/, ".FAILURE.json"), "utf8"));
  assert.match(failure.status, /^FAILURE/);
  assert.equal(failure.final_state, "stopping");
  assert.ok(!r.text.includes(INSTANCE));
});

test("Ctrl-C (SIGINT to the script alone) during the benchmark stops the instance", async () => {
  const box = sandbox();
  const child = spawn("bash", [script, ...GUARDED(box)], { env: env(box, { STUB_BENCH: "InProgress" }) });
  let text = "";
  child.stdout.on("data", (d) => (text += d));
  child.stderr.on("data", (d) => (text += d));
  for (let i = 0; i < 200 && !existsSync(`${box.log}.bench`); i++) await new Promise((r) => setTimeout(r, 50));
  assert.ok(existsSync(`${box.log}.bench`), text);
  child.kill("SIGINT");
  const code = await new Promise((resolve) => child.on("exit", (c) => resolve(c)));
  assert.equal(code, 130, text);
  const calls = readFileSync(box.log, "utf8").trim().split("\n");
  assert.ok(index(calls, "stop-instances") > index(calls, "/opt/axon/run-baseline.sh"), calls.join("\n"));
  assert.ok(index(calls, "delete-alarms") > index(calls, "wait instance-stopped"));
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.final_state, "stopped");
  assert.equal(receipt.benchmark, "interrupted");
});

test("a failed stop request with a stale stopped view is a FAILURE, never a stopped receipt", () => {
  for (const extra of [{ STUB_STOP: "fail", STUB_DESCRIBE: "stopped" }, { STUB_STALE: "1" }]) {
    const box = sandbox();
    const r = run(box, GUARDED(box), { STUB_TIMER: "missing", ...extra });
    assert.equal(r.code, 6, `${JSON.stringify(extra)}: ${r.text}`);
    assert.ok(!existsSync(box.receipt), "no completion receipt");
    const failure = JSON.parse(readFileSync(box.receipt.replace(/\.json$/, ".FAILURE.json"), "utf8"));
    assert.match(failure.status, /^FAILURE/);
    // The observation is recorded; the stop time and the cost stay open.
    assert.ok(failure.observed_unix > 0);
    assert.equal(failure.stop_unix, null);
    assert.equal(failure.cost_estimate_usd, null);
    assert.equal(failure.billed_hours_estimate, null);
    assert.match(r.text, /NOT confirmed stopped by this run/);
  }
});

test("a second TERM during reconciliation never interrupts it", async () => {
  const box = sandbox();
  const child = spawn("bash", [script, ...GUARDED(box)], {
    env: env(box, { STUB_BENCH: "InProgress", STUB_WAIT_SLEEP: "3" }),
  });
  let text = "";
  child.stdout.on("data", (d) => { text += d; });
  child.stderr.on("data", (d) => { text += d; });
  for (let i = 0; i < 300 && !existsSync(`${box.log}.bench`); i++) await new Promise((r) => setTimeout(r, 50));
  child.kill("SIGTERM");
  // While the stop is being reconciled (the wait takes 3 s), TERM again, twice.
  for (let i = 0; i < 100 && !text.includes("stopping the instance"); i++) await new Promise((r) => setTimeout(r, 50));
  await new Promise((r) => setTimeout(r, 300));
  child.kill("SIGTERM");
  await new Promise((r) => setTimeout(r, 300));
  child.kill("SIGINT");
  const code = await new Promise((resolve) => child.on("exit", (c) => resolve(c)));
  assert.equal(code, 143, text);
  const receipt = JSON.parse(readFileSync(box.receipt, "utf8"));
  assert.equal(receipt.final_state, "stopped");
  assert.match(receipt.status, /stopped after a failure \(exit 143\)/);
  assert.ok(receipt.stop_unix > 0 && receipt.observed_unix > 0);
});

test("stop requires an attributable transition and a successful waiter", () => {
  for (const extra of [{ STUB_WAITER: "fail" }, { STUB_WAITER: "fail", STUB_RECENT_STALE: "1" },
                       { STUB_RECENT_STALE: "1" }, { STUB_STOP_STATES: "stopped stopped" }]) {
    const box = sandbox();
    const r = run(box, GUARDED(box), extra);
    assert.equal(r.code, 6);
    assert.ok(!existsSync(box.receipt));
    assert.equal(index(r.calls, "delete-alarms"), -1);
    assert.equal(JSON.parse(readFileSync(box.receipt.replace(".json", ".FAILURE.json"))).stop_unix, null);
  }
});

test("a fixed recent pre-start transition stays stale after delayed observation", () => {
  const box = sandbox({ scheduler_role_arn: `arn:aws:iam::${ACCOUNT}:role/scheduler-stop` });
  const r = run(box, GUARDED(box), { STUB_RECENT_STALE: "1" });
  assert.equal(r.code, 6, r.text);
  assert.equal(index(r.calls, "delete-alarms"), -1);
  assert.equal(index(r.calls, "delete-schedule"), -1);
  assert.ok(!existsSync(box.receipt), "no completion receipt");
  const failure = JSON.parse(readFileSync(box.receipt.replace(".json", ".FAILURE.json")));
  const captured = Date.parse(readFileSync(`${box.log}.recent-stale`, "utf8").trim().replace(" ", "T") + "Z") / 1000;
  assert.equal(captured, failure.start_unix - 10);
  assert.equal(failure.observed_transition_unix, captured);
  assert.ok(failure.before.transition_unix < captured);
  assert.equal(failure.observed_unix, failure.start_unix + 120);
  assert.equal(failure.waiter_succeeded, true);
  assert.equal(failure.final_state, "stopped");
  assert.deepEqual(failure.stop_request, { previous: "running", current: "stopping" });
  assert.equal(failure.on_instance_timer, "shutdown -h +90 (read back)");
  assert.deepEqual(failure.off_instance_switch, { cloudwatch_alarm: "yes", scheduler: "yes" });
  assert.equal(failure.stop_unix, null);
  assert.equal(failure.cost_estimate_usd, null);
});

test("provider diagnostics are masked and CLI failure status survives", () => {
  const box = sandbox();
  const r = run(box, GUARDED(box), { STUB_DIAGNOSTIC: "1" });
  assert.equal(r.code, 42);
  assert.ok(r.text.includes("caller account <AWS_ACCOUNT_ID>"));
  assert.equal(r.text.includes(ACCOUNT), false);
});
