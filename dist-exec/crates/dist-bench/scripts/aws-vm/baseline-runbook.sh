#!/usr/bin/env bash
# The AWS baseline runbook (`--target aws-vm`): start ONE pre-existing, stopped
# `temporary-native-baseline` m7i.2xlarge in us-east-2, run the matched single-node baseline on
# it, and ALWAYS stop it again. Not run in PR 7 (dry run); tests drive it against a stub `aws`.
#
# Mandatory safeties, in this order (the script refuses to go on if one cannot be confirmed):
#   0. The hosted guard: --allow-hosted, an EXPLICIT positive --spend-cap-usd (no default) that
#      the timer's worst case fits, a named stop owner, AWS_ACCOUNT_ID from the environment, an
#      explicit instance-id allowlist (AXON_BASELINE_INSTANCE_IDS, pre-existing baseline instances
#      only) and a bucket allowlist (--bucket-allowlist) covering the fixtures bucket the VM reads.
#   1. Before start: STS confirms AWS_ACCOUNT_ID, EC2 confirms Purpose=temporary-native-baseline,
#      and the instance's InstanceInitiatedShutdownBehavior is `stop` (never
#      `terminate`), it is `stopped`, of the configured type, with an instance profile (for SSM);
#      the before-state is recorded.
#   4. The stop-on-exit trap is armed for an ATTEMPTED start before `start-instances` is called:
#      ANY exit after it (success, error, Ctrl-C, TERM, a start whose response was lost) stops the
#      instance, waits for `stopped`, reconciles the state with `describe-instances` and prints it.
#   2. Immediately after start: an ON-INSTANCE hard timer, `sudo shutdown -h +N` (N defaults to
#      90 minutes, at most 180) through SSM Run Command, read back from
#      /run/systemd/shutdown/scheduled before any benchmark work: MODE=poweroff|halt and a USEC=
#      deadline within two minutes of arming + N minutes (an empty or other deadline fails).
#   3. An OFF-INSTANCE switch that does not depend on this session: a CloudWatch alarm with the
#      built-in EC2 stop action (arn:aws:automate:us-east-2:ec2:stop) on CPU below a threshold
#      for 3 × 10-minute periods; plus, only when an execution role is configured, an
#      EventBridge Scheduler one-time stop at start + N + 15 minutes. The alarm is read back;
#      the optional schedule requires a successful create response.
#   5. Only after the CONFIRMED stop: the alarm (and schedule) are deleted and a completion
#      receipt is written (start/stop timestamps, billed-hours estimate at the configured $/h, the
#      stopped state). Success requires a durable receipt. On an unconfirmed stop, report which
#      backstops this run installed, retain them, write <receipt>.FAILURE.json and exit 6.
#
# The VM reads the fixtures with read-only R2 S3 credentials scoped to axon-dist-bench-fixtures,
# kept on the VM in a root-only env file (`r2_env_file` in the config); this script never sees
# them. It creates no instance, terminates nothing, and changes no security group or IAM.
#
# Usage: baseline-runbook.sh --config aws-vm.json --instance-id i-… --allow-hosted \
#          --spend-cap-usd 50 --stop-owner "NAME" --bucket-allowlist axon-dist-bench-fixtures \
#          [--timer-minutes 90] [--receipt PATH] [--retain-attempts-bucket PRIVATE_BUCKET]
set -euo pipefail
set +x
# The original stdout/stderr, restored by the exit trap: when a redirected function call
# (`ec2 … >/dev/null`) fails under errexit, bash exits with that redirection still in place.
exec 8>&1 9>&2

allow=0 cap= owner= instance= config= timer= receipt= buckets= attempts_bucket= retain_attempts=0
while [[ $# -gt 0 ]]; do
    case "$1" in
        --allow-hosted) allow=1; shift ;;
        --spend-cap-usd) cap=${2-}; shift 2 || shift ;;
        --stop-owner) owner=${2-}; shift 2 || shift ;;
        --instance-id) instance=${2-}; shift 2 || shift ;;
        --config) config=${2-}; shift 2 || shift ;;
        --timer-minutes) timer=${2-}; shift 2 || shift ;;
        --retain-attempts-bucket) retain_attempts=1; attempts_bucket=${2-}; shift 2 || shift ;;
        --receipt) receipt=${2-}; shift 2 || shift ;;
        --bucket-allowlist) buckets=${2-}; shift 2 || shift ;;
        *) echo "refusing: unknown argument $1" >&2; exit 2 ;;
    esac
done

MAX_TIMER_MINUTES=180
account=${AWS_ACCOUNT_ID:-}
allowlist=${AXON_BASELINE_INSTANCE_IDS:-}

mask() {
    local v=$1
    if [[ ${#v} -le 8 ]]; then printf '<%s chars>' "${#v}"; else printf '%s…<%s chars>' "${v:0:6}" "${#v}"; fi
}
# Every line printed goes through this: the instance and account ids are masked.
say() {
    local line="$*"
    [[ -n "$instance" ]] && line=${line//$instance/$(mask "$instance")}
    [[ -n "$account" ]] && line=${line//$account/<AWS_ACCOUNT_ID>}
    printf '%s %s\n' "$(date -u +%H:%M:%SZ)" "$line" | mask_provider
}
cfg() {
    python3 -c 'import json,sys; v=json.load(open(sys.argv[1])).get(sys.argv[2]); print("" if v is None else v)' "$config" "$1"
}

# 0. The hosted guard. Nothing is contacted before it passes.
missing=()
[[ $allow == 1 ]] || missing+=("the explicit --allow-hosted flag")
if ! python3 -c 'import math,sys; v=float(sys.argv[1]); sys.exit(0 if math.isfinite(v) and v > 0 else 1)' "${cap:-x}" 2>/dev/null; then
    missing+=("an explicit positive spend cap in USD (--spend-cap-usd; no default)")
fi
owner_clean=$(printf '%s' "$owner" | tr -d '[:cntrl:]' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
[[ -n "$owner_clean" && ${#owner_clean} -le 128 ]] || missing+=("a named stop owner (--stop-owner)")
[[ "$account" =~ ^[0-9]{12}$ ]] || missing+=("the account id in AWS_ACCOUNT_ID (from the environment, 12 digits)")
allowed=0
if [[ -z "$allowlist" ]]; then
    missing+=("an instance-id allowlist in AXON_BASELINE_INSTANCE_IDS (the pre-existing baseline instances)")
elif [[ ! "$instance" =~ ^i-[0-9a-f]{8,17}$ ]]; then
    missing+=("an instance id (--instance-id i-…)")
else
    IFS=',' read -r -a ids <<<"$allowlist"
    for id in "${ids[@]}"; do [[ "$(echo "$id" | tr -d ' ')" == "$instance" ]] && allowed=1; done
    [[ $allowed == 1 ]] || missing+=("--instance-id on the allowlist (AXON_BASELINE_INSTANCE_IDS)")
fi
if [[ -z "$config" || ! -f "$config" ]] || ! python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$config" 2>/dev/null; then
    missing+=("a readable JSON --config (see aws-vm.example.json)")
fi
if [[ ${#missing[@]} -eq 0 ]]; then
    fixtures=$(cfg fixtures_bucket)
    in_list=0
    IFS=',' read -r -a allowed_buckets <<<"$buckets"
    for b in ${allowed_buckets[@]+"${allowed_buckets[@]}"}; do [[ "$(echo "$b" | tr -d ' ')" == "$fixtures" ]] && in_list=1; done
    if [[ -z "$buckets" || -z "$fixtures" || $in_list == 0 ]]; then
        missing+=("a bucket allowlist (--bucket-allowlist) covering the config's fixtures_bucket")
    fi
    [[ "$fixtures" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]] || missing+=("a plain S3 fixtures_bucket name")
    if layout=$(python3 - "$config" <<'PY'
import json, re, sys
config = json.load(open(sys.argv[1]))
prefix = config.get("fixture_prefix")
if not isinstance(prefix, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,62}/", prefix):
    sys.exit(1)
pins = [config.get(f"{name}_snapshot_version") for name in ("fact", "dim")]
if not all(type(pin) is int and 0 <= pin < 2**64 for pin in pins):
    sys.exit(1)
mode = config.get("benchmark_mode", "matrix")
if mode not in ("matrix", "tiny-w1-smoke", "1g-j-c8-focus"):
    sys.exit(1)
if mode == "tiny-w1-smoke" and (prefix != "tiny/" or pins != [0, 0]):
    sys.exit(1)
caps = []
if mode == "1g-j-c8-focus":
    if prefix != "1g/" or pins != [0, 0]:
        sys.exit(1)
    for key, limit in (("memory_bytes", 8 << 30), ("spill_bytes", 64 << 30)):
        value = config.get(key)
        if type(value) is not int or not 1 <= value <= limit:
            sys.exit(1)
        caps.append(value)
print(prefix, *pins, mode, *caps)
PY
    ); then
        read -r fixture_prefix fact_version dim_version benchmark_mode memory_bytes spill_bytes <<<"$layout"
    else
        missing+=("a normalized fixture_prefix and pinned fact_snapshot_version and dim_snapshot_version, with benchmark_mode matrix, tiny-w1-smoke (tiny/, pins 0, 0), or 1g-j-c8-focus (1g/, pins 0, 0, integer memory_bytes in 1..8 GiB and spill_bytes in 1..64 GiB)")
    fi
    region=$(cfg region)
    [[ "$region" == us-east-2 ]] || missing+=("config region us-east-2 (the approved region), not '$region'")
    if ! bootstrap_seconds=$(python3 -c '
import json, sys
seconds = json.load(open(sys.argv[1])).get("r2_bootstrap_seconds", 0)
if type(seconds) is not int or not 0 <= seconds <= 300:
    sys.exit(1)
print(seconds)
' "$config"); then
        missing+=("r2_bootstrap_seconds as a JSON integer in 0..300")
    elif (( bootstrap_seconds > 0 )); then
        if ! bootstrap_source=$(cat "$(dirname "$0")/r2-bootstrap.py"); then
            missing+=("the fixed guest R2 bootstrap loader")
        fi
    fi
    if (( retain_attempts )); then
        [[ "$attempts_bucket" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ && "$attempts_bucket" != "$fixtures" ]] ||
            missing+=("a named private AWS staging bucket for --retain-attempts-bucket")
        if ! attempts_source=$(cat "$(dirname "$0")/retain-attempts.py"); then
            missing+=("the fixed guest attempt uploader")
        fi
    fi
    timer=${timer:-$(cfg timer_minutes)}
    if [[ ! "$timer" =~ ^[0-9]+$ ]] || (( timer < 1 || timer > MAX_TIMER_MINUTES )); then
        missing+=("--timer-minutes in 1..$MAX_TIMER_MINUTES")
    elif [[ -n "$bootstrap_seconds" ]] && (( bootstrap_seconds > 0 && (timer - 5) * 60 <= bootstrap_seconds )); then
        missing+=("an R2 bootstrap window that fits inside the timer with five minutes reserved")
    elif (( retain_attempts && timer <= 5 )); then
        missing+=("a timer longer than five minutes for attempt retention")
    fi
    rate=$(cfg hourly_usd)
    bench=$(cfg benchmark_command)
    fixture_sha=$(cfg fixture_sha256)
    revision=$(cfg source_revision)
    binary_sha=$(cfg binary_sha256)
    [[ "$fixture_sha" =~ ^[0-9a-f]{64}$ ]] || missing+=("a pinned fixture_sha256 in the config")
    [[ "$revision" =~ ^[0-9a-f]{40}$ ]] || missing+=("a pinned source_revision in the config")
    [[ "$binary_sha" =~ ^[0-9a-f]{64}$ ]] || missing+=("a pinned binary_sha256 in the config")
    [[ -r "$(dirname "$0")/result-summary.py" ]] || missing+=("the bounded native result decoder")
    [[ -n "$bench" && "$bench" != *"<"* ]] || missing+=("a benchmark_command in the config (no placeholder)")
    if [[ ${#missing[@]} -eq 0 ]] &&
        ! python3 -c 'import sys; t,r,c=map(float,sys.argv[1:]); sys.exit(0 if t/60*r <= c else 1)' "$timer" "$rate" "$cap"; then
        missing+=("a spend cap that covers the timer's worst case ($timer min at \$$rate/h)")
    fi
fi
if [[ ${#missing[@]} -gt 0 ]]; then
    echo "refusing: the AWS baseline is a hosted operation; missing:" >&2
    for m in "${missing[@]}"; do echo "  - $m" >&2; done
    exit 2
fi
for tool in aws python3; do
    command -v "$tool" >/dev/null || { echo "refusing: $tool is required on PATH" >&2; exit 3; }
done

# Freeze validated receipt expectations before any provider call or EXIT trap.
mode_arg=
summary_args=("$benchmark_mode")
case "$benchmark_mode" in
    tiny-w1-smoke) mode_arg=" --tiny-w1-smoke" ;;
    1g-j-c8-focus)
        mode_arg=" --1g-j-c8-focus --memory-bytes $memory_bytes --spill-bytes $spill_bytes"
        summary_args+=("$memory_bytes" "$spill_bytes")
        ;;
esac
fixture_root="s3://$fixtures/$fixture_prefix"
benchmark_expected=$(python3 - "$fixture_sha" "$revision" "$binary_sha" "$fixtures" "$fixture_prefix" "$fact_version" "$dim_version" "${summary_args[@]}" <<'PY'
import json, sys
fixture, revision, binary, bucket, prefix, fact, dim, mode = sys.argv[1:9]
expected = {
    "fixture_sha256": fixture, "source_revision": revision, "binary_sha256": binary,
    "fixtures_bucket": bucket, "fixture_prefix": prefix,
    "snapshot_versions": {"fact": int(fact), "dim": int(dim)},
}
if mode != "matrix":
    expected["mode"] = mode
if mode == "1g-j-c8-focus":
    memory, spill = map(int, sys.argv[9:])
    expected.update(concurrency=[8], warm_reps=1, memory_bytes=memory, spill_bytes=spill)
print(json.dumps(expected))
PY
)
instance_type=$(cfg instance_type)
r2_env=$(cfg r2_env_file)
role=$(cfg scheduler_role_arn)
period=$(cfg alarm_period_seconds); periods=$(cfg alarm_evaluation_periods); threshold=$(cfg alarm_cpu_threshold)
alarm="axon-baseline-idle-stop-${instance}"
schedule="axon-baseline-stop-${instance}"
receipt=${receipt:-$(cd "$(dirname "$0")/../../../.." && pwd)/docs/qualification/aws-baseline-receipt-$(date -u +%Y%m%dT%H%M%SZ).json}
# Keep machine-readable values intact. Mask both streams wherever they reach the operator.
mask_provider() {
    python3 -u -c 'import re,sys
for line in sys.stdin:
    line = re.sub(r"(?<![0-9])[0-9]{12}(?![0-9])", "<AWS_ACCOUNT_ID>", line)
    sys.stdout.write(line.replace(sys.argv[1], "<INSTANCE_ID>"))' "$instance"
}
aws_value() { command aws "$@" 2> >(mask_provider >&2); }
aws() { aws_value "$@" | mask_provider; }
ec2_value() { aws_value --region "$region" --output text ec2 "$@"; }
ec2() { ec2_value "$@" | mask_provider; }
say "hosted guard passed: account=<AWS_ACCOUNT_ID> instance=$instance spend_cap_usd=$cap stop_owner=$owner_clean timer=${timer}m"

# 1. Before start.
if ! caller_account=$(aws_value --region "$region" --output text sts get-caller-identity --query Account) ||
    [[ "$caller_account" != "$account" ]]; then
    say "refusing: could not verify the caller account against AWS_ACCOUNT_ID"
    exit 4
fi
behavior=$(ec2_value describe-instance-attribute --instance-id "$instance" --attribute instanceInitiatedShutdownBehavior --query 'InstanceInitiatedShutdownBehavior.Value')
if [[ "$behavior" != stop ]]; then
    say "refusing: InstanceInitiatedShutdownBehavior is '$behavior', not 'stop' (an on-instance shutdown could terminate it)"
    exit 4
fi
before=$(ec2_value describe-instances --instance-ids "$instance" \
    --filters 'Name=tag:Purpose,Values=temporary-native-baseline' \
    --query 'Reservations[0].Instances[0].[State.Name,InstanceType,IamInstanceProfile.Arn,StateTransitionReason]')
[[ "$before" != *$'\n'* ]] || { say "refusing: ambiguous pre-start observation"; exit 4; }
[[ -n "$before" && "$before" != None ]] || { say "refusing: no allowlisted instance with Purpose=temporary-native-baseline"; exit 4; }
read -r before_state before_type before_profile before_reason <<<"$before"
say "before: state=$before_state type=$before_type shutdown_behavior=$behavior"
[[ "$before_state" == stopped ]] || { say "refusing: the instance is '$before_state', not 'stopped' (in use?)"; exit 4; }
[[ "$before_type" == "$instance_type" ]] || { say "refusing: the instance is a $before_type, not $instance_type"; exit 4; }
[[ -n "$before_profile" && "$before_profile" != None ]] || { say "refusing: no instance profile (SSM Run Command is needed to arm the timer)"; exit 4; }

# 4. The stop-on-exit path, armed for an ATTEMPTED start (before start-instances is called).
start_attempted=0 start_ts= stop_ts= final_state=unknown timer_armed=no alarm_created=no
schedule_created=no bench_status=not-run bench_result=null
attempts_status=not-attempted attempts_key= attempts_sha= attempts_cmd=
bootstrap_status=not-started bootstrap_boot='' bootstrap_nonce='' bootstrap_until='' timer_cmd='' bench_cmd=''
# The state and its transition reason (EC2 records "User initiated (YYYY-MM-DD HH:MM:SS GMT)"
# when an API call stops it); "unknown" when the describe fails.
state_and_reason() {
    ec2_value describe-instances --instance-ids "$instance" \
        --query 'Reservations[0].Instances[0].[State.Name,StateTransitionReason]'
}
transition_epoch() {
    python3 -c '
import calendar, re, sys, time
m = re.fullmatch(r".+ \((\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) GMT\)", sys.argv[1])
if not m: sys.exit(1)
print(calendar.timegm(time.strptime(m[1], "%Y-%m-%d %H:%M:%S")))
' "$1"
}
before_transition=$(transition_epoch "$before_reason") || { say "refusing: missing dated pre-start transition"; exit 4; }
write_receipt() {
    python3 - "$1" "$2" "$(mask "$instance")" "$region" "$before_type" "$owner_clean" "$cap" \
        "$before_state" "$behavior" "$timer" "$timer_armed" "$alarm_created" "$schedule_created" \
        "$bench_status" "${start_ts:-0}" "${stop_ts:-}" "$rate" "$final_state" "$3" "${observed_ts:-0}" \
        "$before_transition" "${previous:-}" "${current:-}" "${waiter_ok:-}" "${transition:-}" "$bench_result" "$benchmark_expected" \
        "$bootstrap_seconds" "$bootstrap_status" "$bootstrap_boot" "$bootstrap_nonce" "$bootstrap_until" "$timer_cmd" "$bench_cmd" \
        "$attempts_bucket" "$attempts_status" "$attempts_key" "$attempts_sha" "$attempts_cmd" <<'PY'
import json, os, sys, tempfile
from pathlib import Path
(path, status, instance, region, itype, owner, cap, before_state, behavior, timer, armed, alarm,
 schedule, bench, start, stop, rate, final, rc, observed, before_at, previous, current, waiter, transition, result, expected,
 bootstrap_seconds, bootstrap_status, boot, nonce, until, timer_cmd, bench_cmd,
 attempts_bucket, attempts_status, attempts_key, attempts_sha, attempts_cmd) = sys.argv[1:]
start, rate, observed = int(start), float(rate), int(observed)
# Unconfirmed: the stop time and the cost stay open (null), never estimated.
stop = int(stop) if stop else None
billed = max(60, max(0, stop - start)) / 3600 if stop is not None else None
record = {
    "schema": "axon-aws-baseline-receipt-v1",
    "status": status,
    "instance": instance,
    "region": region,
    "instance_type": itype,
    "stop_owner": owner,
    "spend_cap_usd": float(cap),
    "before": {"state": before_state, "shutdown_behavior": behavior, "transition_unix": int(before_at)},
    "stop_request": {"previous": previous or None, "current": current or None},
    "waiter_succeeded": None if not waiter else waiter == "yes",
    "observed_transition_unix": int(transition) if transition else None,
    "timer_minutes": int(timer),
    "on_instance_timer": armed,
    "off_instance_switch": {"cloudwatch_alarm": alarm, "scheduler": schedule},
    "benchmark": bench,
    "benchmark_result": json.loads(result),
    "benchmark_expected": json.loads(expected),
    "start_unix": start,
    "stop_unix": stop,
    "observed_unix": observed,
    "billed_hours_estimate": round(billed, 4) if billed is not None else None,
    "cost_estimate_usd": round(billed * rate, 4) if billed is not None else None,
    "hourly_usd": rate,
    "final_state": final,
    "exit_code": int(rc),
}
if int(bootstrap_seconds):
    record["r2_bootstrap"] = {
        "status": bootstrap_status,
        "boot_id": boot or None,
        "nonce": nonce or None,
        "wait_until_unix": int(until) if until else None,
        "timer_command_id": timer_cmd or None,
        "benchmark_command_id": bench_cmd or None,
    }
if attempts_bucket:
    record["attempts_retention"] = {
        "status": attempts_status,
        "bucket": attempts_bucket,
        "key": attempts_key or None,
        "sha256": attempts_sha or None,
        "command_id": attempts_cmd or None,
    }
target = Path(path).resolve()
if target.exists() and not target.is_file():
    sys.exit("receipt destination must be a regular file")
staged = tempfile.NamedTemporaryFile(mode="w", dir=target.parent, delete=False)
try:
    with staged:
        json.dump(record, staged, indent=2)
        staged.flush()
        os.fsync(staged.fileno())
    os.replace(staged.name, target)
except BaseException:
    os.unlink(staged.name)
    raise
directory = os.open(target.parent, os.O_RDONLY)
try:
    os.fsync(directory)
finally:
    os.close(directory)
print("receipt:", path)
PY
}
stop_now() {
    local rc=$?
    # Reconciliation is never interrupted: repeated INT/TERM are ignored from here on.
    trap '' INT TERM
    trap - EXIT
    exec 1>&8 2>&9
    set +e
    [[ $bench_status == running ]] && bench_status=interrupted
    [[ $bootstrap_status == waiting ]] && bootstrap_status=interrupted
    if [[ $start_attempted == 1 ]]; then
        say "stopping the instance (exit code $rc)"
        # The start's response may have been lost: reconcile and stop whatever state it is in.
        # A stop is confirmed only when attributable to this attempt: a SUCCESSFUL stop request,
        # a successful wait, then a describe reading `stopped` whose transition time is not
        # older than the start attempt. Every exit status is checked; anything else is ambiguous.
        confirmed=no observed_ts=
        for attempt in 1 2 3; do
            if ! stop_states=$(ec2_value stop-instances --instance-ids "$instance" \
                --query 'StoppingInstances[0].[PreviousState.Name,CurrentState.Name]'); then
                say "stop request failed (attempt $attempt)"
                sleep 2
                continue
            fi
            read -r previous current extra <<<"$stop_states"
            if [[ "$stop_states" == *$'\n'* || "$previous" != running || ! "$current" =~ ^(stopping|stopped)$ || -n "$extra" ]]; then
                say "stop response did not establish a fresh transition"
                break
            fi
            waiter_ok=yes
            if ! ec2 wait instance-stopped --instance-ids "$instance"; then
                waiter_ok=no
                say "waiting for stopped failed (attempt $attempt)"
            fi
            observed_ts=$(date -u +%s)
            if ! observed=$(state_and_reason) || [[ "$observed" == *$'\n'* ]]; then
                final_state=unknown
                break
            fi
            read -r final_state reason <<<"$observed"
            [[ "$waiter_ok" == yes ]] || break
            if [[ "$final_state" == stopped && "$reason" != "$before_reason" ]] &&
                transition=$(transition_epoch "$reason") &&
                (( transition > before_transition && transition > start_ts && transition <= observed_ts )); then
                confirmed=yes
                break
            fi
            say "not confirmed stopped (state $final_state, attempt $attempt)"
            break
        done
        [[ -n "$observed_ts" ]] || observed_ts=$(date -u +%s)
        say "instance state: $final_state (confirmed: $confirmed)"
        if [[ $confirmed == yes ]]; then
            stop_ts=$observed_ts
            # 5. Cleanup and the completion receipt, only after the confirmed stop.
            if [[ $alarm_created != no ]]; then
                aws --region "$region" cloudwatch delete-alarms --alarm-names "$alarm" && alarm_created=deleted
            fi
            if [[ $schedule_created != no ]]; then
                aws --region "$region" scheduler delete-schedule --name "$schedule" && schedule_created=deleted
            fi
            local status=completed
            [[ $rc == 0 ]] || status="stopped after a failure (exit $rc)"
            if ! write_receipt "$receipt" "$status" "$rc"; then
                say "FAILURE: stop confirmed, but completion receipt could not be persisted" >&2
                [[ $rc != 0 ]] || rc=8
            fi
        else
            rc=6
            stop_ts=
            echo "!!!!!!!! FAILURE: instance $(mask "$instance") NOT confirmed stopped by this run (state $final_state)." | mask_provider >&2
            echo "!!!!!!!! Backstops installed by this run: timer=$timer_armed, alarm=$alarm_created, schedule=$schedule_created. Stop it by hand." >&2
            write_receipt "${receipt%.json}.FAILURE.json" "FAILURE: not confirmed stopped" "$rc" >&2 ||
                say "FAILURE: failure receipt could not be persisted" >&2
        fi
    fi
    exit "$rc"
}
trap stop_now EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# 2. Start, then immediately arm the on-instance timer and read it back.
start_attempted=1
start_ts=$(date -u +%s)
ec2 start-instances --instance-ids "$instance" >/dev/null
ec2 wait instance-running --instance-ids "$instance"
say "running; waiting for SSM"
for _ in $(seq 1 60); do
    ping=$(aws_value --region "$region" --output text ssm describe-instance-information \
        --filters "Key=InstanceIds,Values=$instance" --query 'InstanceInformationList[0].PingStatus' || true)
    [[ "$ping" == Online ]] && break
    sleep 5
done
[[ "$ping" == Online ]] || { say "refusing: SSM is not online on the instance; cannot arm the timer"; exit 5; }
run_on_instance() {
    local parameters
    parameters=$(python3 -c '
import json, sys
params = {"commands": [sys.argv[1]]}
if sys.argv[2]:
    params["executionTimeout"] = [sys.argv[2]]
print(json.dumps(params))
' "$1" "${2:-}")
    aws_value --region "$region" --output text ssm send-command --instance-ids "$instance" \
        --document-name AWS-RunShellScript --parameters "$parameters" --query 'Command.CommandId'
}
# Waits for an SSM command in THIS shell (never a `$(…)` subshell, so a signal to the script is
# handled within one poll) and sets CMD_STATUS and CMD_OUTPUT.
CMD_STATUS= CMD_OUTPUT=
wait_command() {
    local id=$1 limit=$2
    CMD_STATUS=Pending
    for _ in $(seq 1 "$limit"); do
        CMD_STATUS=$(aws_value --region "$region" --output text ssm get-command-invocation \
            --command-id "$id" --instance-id "$instance" --query 'Status' || echo Pending)
        case "$CMD_STATUS" in Success|Failed|Cancelled|TimedOut) break ;; esac
        sleep 2
    done
    CMD_OUTPUT=$(aws_value --region "$region" --output text ssm get-command-invocation --command-id "$id" \
        --instance-id "$instance" --query 'StandardOutputContent') || CMD_OUTPUT=
}
armed_at=$(date -u +%s)
timer_armed=unconfirmed
timer_command="sudo shutdown -h +$timer && cat /run/systemd/shutdown/scheduled"
if (( bootstrap_seconds > 0 || retain_attempts )); then
    timer_command+=" && printf 'BOOT_ID=' && cat /proc/sys/kernel/random/boot_id"
fi
timer_cmd=$(run_on_instance "$timer_command")
wait_command "$timer_cmd" 60
# The read-back must name a power-off and a deadline (USEC=, microseconds since the epoch) within
# two minutes of arming + N minutes; anything else (an empty USEC=, another deadline) fails.
if [[ "$CMD_STATUS" != Success ]] || ! printf '%s\n' "$CMD_OUTPUT" | grep -Eq '^MODE=(poweroff|halt)$' ||
    ! timer_identity=$(printf '%s\n' "$CMD_OUTPUT" | python3 -c '
import re, sys, time
armed, minutes, bind_boot = map(int, sys.argv[1:])
lines = sys.stdin.read().splitlines()
usec = [line[5:].strip() for line in lines if line.startswith("USEC=")]
if len(usec) != 1 or not usec[0].isdigit():
    sys.exit(1)
deadline = int(usec[0]) / 1e6
expected = armed + 60 * minutes
if not (abs(deadline - expected) <= 120 and deadline > time.time()):
    sys.exit(1)
if bind_boot:
    boots = [line[8:] for line in lines if line.startswith("BOOT_ID=")]
    if len(boots) != 1 or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", boots[0]):
        sys.exit(1)
    print(boots[0], int(deadline))
' "$armed_at" "$timer" "$(( bootstrap_seconds > 0 || retain_attempts ))"); then
    say "refusing: the on-instance timer could not be confirmed (status $CMD_STATUS)"
    exit 5
fi
timer_armed="shutdown -h +$timer (read back)"
say "on-instance timer armed: shutdown -h +$timer"

# 3. The off-instance switch: a CloudWatch alarm with the EC2 stop action (and, with an
#    execution role, a one-time EventBridge Scheduler stop).
stop_arn="arn:aws:automate:$region:ec2:stop"
alarm_created=unconfirmed
aws --region "$region" cloudwatch put-metric-alarm --alarm-name "$alarm" \
    --alarm-description "axon baseline: stop the instance when idle (owner: $owner_clean)" \
    --namespace AWS/EC2 --metric-name CPUUtilization --dimensions "Name=InstanceId,Value=$instance" \
    --statistic Average --period "$period" --evaluation-periods "$periods" --threshold "$threshold" \
    --comparison-operator LessThanThreshold --treat-missing-data notBreaching \
    --alarm-actions "$stop_arn"
actions=$(aws_value --region "$region" --output text cloudwatch describe-alarms --alarm-names "$alarm" \
    --query 'MetricAlarms[0].[ActionsEnabled,AlarmActions[0]]')
[[ "$actions" == "True"$'\t'"$stop_arn" ]] || { say "refusing: the idle-stop alarm could not be confirmed"; exit 5; }
alarm_created=yes
say "off-instance switch: CloudWatch alarm (EC2 stop action, CPU < $threshold% for $periods × ${period}s)"
if [[ -n "$role" && "$role" != *"<"* ]]; then
    at=$(python3 -c 'import datetime,sys; t=datetime.datetime.fromtimestamp(int(sys.argv[1])+60*(int(sys.argv[2])+15), datetime.timezone.utc); print(t.strftime("%Y-%m-%dT%H:%M:%S"))' "$start_ts" "$timer")
    schedule_created=unconfirmed
    aws --region "$region" scheduler create-schedule --name "$schedule" --schedule-expression "at($at)" \
        --schedule-expression-timezone UTC --flexible-time-window Mode=OFF --action-after-completion DELETE \
        --target "{\"Arn\":\"arn:aws:scheduler:::aws-sdk:ec2:stopInstances\",\"RoleArn\":\"$role\",\"Input\":\"{\\\"InstanceIds\\\":[\\\"$instance\\\"]}\"}" >/dev/null
    schedule_created=yes
    say "off-instance switch: EventBridge Scheduler one-time stop at $at UTC"
else
    say "off-instance switch: no scheduler execution role configured; the CloudWatch alarm is the backstop"
fi

# The benchmark receives its read-only fixtures credentials on the guest.
say "benchmark: starting"
make_run_dir='run_dir=$(mktemp -d /var/tmp/axon-native-baseline.XXXXXXXX)'
if (( retain_attempts )); then
    # Give the operator an exact path to check before accepting a retention request.
    run_suffix=$(python3 -c '
import secrets, string
print("".join(secrets.choice(string.ascii_letters + string.digits) for _ in range(8)))
')
    run_dir="/var/tmp/axon-native-baseline.$run_suffix"
    make_run_dir="run_dir='$run_dir'; mkdir -m 700 -- \"\$run_dir\""
fi
bench_payload="umask 077; $make_run_dir; $bench$mode_arg --catalog 'fact=${fixture_root}fact/,dim=${fixture_root}dim/' --fixture-prefix '$fixture_prefix' --fixture-sha256 '$fixture_sha' --receipt \"\$run_dir/attempts.json\""
polls=$(( (timer - 5) * 30 ))
if (( bootstrap_seconds > 0 || retain_attempts )); then
    read -r timer_boot shutdown_at <<<"$timer_identity"
    now=$(date -u +%s)
    remaining=$(( shutdown_at - now - 300 ))
    if (( remaining <= bootstrap_seconds )); then
        if (( bootstrap_seconds > 0 )); then
            bootstrap_status=insufficient-time
            say "refusing: R2 bootstrap window no longer fits the confirmed shutdown deadline"
        else
            say "refusing: the benchmark window no longer fits the confirmed shutdown deadline"
        fi
        exit 5
    fi
    (( remaining / 2 >= polls )) || polls=$(( remaining / 2 ))
fi
if (( bootstrap_seconds > 0 )); then
    bootstrap_boot=$timer_boot
    bootstrap_until=$(( now + bootstrap_seconds ))
    bootstrap_nonce=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
    bootstrap_command=$(python3 -c 'import shlex, sys; print(" ".join(map(shlex.quote, sys.argv[1:])))' \
        python3 -I - "$instance" "$bootstrap_boot" "$bootstrap_nonce" "$bootstrap_until" "set -e; $bench_payload")
    bootstrap_status=waiting bench_status=running
    bench_cmd=$(run_on_instance "$bootstrap_command <<'AXON_R2_BOOTSTRAP_PY'
$bootstrap_source
AXON_R2_BOOTSTRAP_PY" "$(( polls * 2 ))")
    say "R2 bootstrap armed: until_unix=$bootstrap_until (guest nonce and credential path are recorded in the receipt, not printed)"
else
    env_path=$(python3 -c 'import shlex,sys; print(shlex.quote(sys.argv[1]))' "$r2_env")
    bench_status=running
    if (( retain_attempts )); then
        bench_cmd=$(run_on_instance "set -e; test \"\$(cat /proc/sys/kernel/random/boot_id)\" = '$timer_boot'; set -a; . $env_path; set +a; $bench_payload" "$(( polls * 2 ))")
    else
        bench_cmd=$(run_on_instance "set -e; set -a; . $env_path; set +a; $bench_payload")
    fi
fi
wait_command "$bench_cmd" "$polls"
bench_status=$CMD_STATUS
if (( bootstrap_seconds > 0 )); then
    if [[ $(grep -c '^AXON_R2_BOOTSTRAP_READY ' <<<"$CMD_OUTPUT") != 1 ]] ||
        ! grep -Fxq "AXON_R2_BOOTSTRAP_READY $bootstrap_nonce $bootstrap_boot" <<<"$CMD_OUTPUT"; then
        bootstrap_status=failed
        bench_status=invalid-bootstrap
        say "benchmark: R2 bootstrap readiness missing or invalid"
        exit 7
    fi
    bootstrap_status=ready
fi
if result=$(printf '%s\n' "$CMD_OUTPUT" | python3 "$(dirname "$0")/result-summary.py" \
    "$fixture_sha" "$revision" "$binary_sha" "$fixture_root" "$fixture_prefix" "$fact_version" "$dim_version" "$bench_status" "${summary_args[@]}"); then
    bench_result=$result
else
    say "benchmark: bounded result receipt missing or invalid"
    if [[ "$bench_status" == Success ]]; then bench_status=invalid-result-receipt; fi
fi
say "benchmark: $bench_status"
[[ "$bench_status" == Success ]] || exit 7

if (( retain_attempts )); then
    if ! validated_sha=$(python3 -c '
import json, re, sys
try:
    result = json.load(sys.stdin)
    path, digest = result["attempts_path"], result["attempts_sha256"]
    if path != sys.argv[1] or not re.fullmatch(r"[0-9a-f]{64}", digest):
        sys.exit(1)
    print(digest)
except (TypeError, ValueError, KeyError):
    sys.exit(1)
' "$run_dir/attempts.json" <<<"$bench_result"); then
        say "attempt retention: invalid metadata for this run"
        exit 9
    fi
    # Keep a full upload window inside the read-back shutdown deadline.
    if (( $(date -u +%s) + 60 >= shutdown_at )); then
        say "attempt retention: insufficient time before shutdown"
        exit 9
    fi
    upload_key="outputs/native-baseline/$(python3 -c 'import uuid; print(uuid.uuid4().hex)')/attempts.json"
    if ! upload_command=$(python3 -c 'import shlex, sys; print(" ".join(map(shlex.quote, sys.argv[1:])))' \
        python3 -I - "$timer_boot" "$account" "$attempts_bucket" "$upload_key" "$run_dir/attempts.json" "$validated_sha"); then
        say "attempt retention: could not construct the upload command"
        exit 9
    fi
    attempts_status=unconfirmed attempts_key=$upload_key attempts_sha=$validated_sha
    if attempts_cmd=$(run_on_instance "$upload_command <<'AXON_RETAIN_ATTEMPTS_PY'
$attempts_source
AXON_RETAIN_ATTEMPTS_PY" 30) && [[ "$attempts_cmd" =~ ^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$ ]]; then
        wait_command "$attempts_cmd" 20
        if [[ "$CMD_STATUS" == Success && "$CMD_OUTPUT" == "AXON_ATTEMPTS_RETAINED $attempts_sha" ]]; then
            attempts_status=retained
        fi
    else
        attempts_cmd=
    fi
    say "attempt retention: $attempts_status"
    [[ "$attempts_status" == retained ]] || exit 9
fi
exit 0
