#!/usr/bin/env bash
# The AWS baseline runbook (`--target aws-vm`): start ONE pre-existing, stopped
# `temporary-native-baseline` m7i.2xlarge in us-east-2, run the matched single-node baseline on
# it, and ALWAYS stop it again. Not run in PR 7 (dry run); tests drive it against a stub `aws`.
#
# Mandatory safeties, in this order (the script refuses to go on if one cannot be confirmed):
#   0. The hosted guard: --allow-hosted, a positive spend cap (default $50) that the timer's
#      worst case fits, a named stop owner, AWS_ACCOUNT_ID from the environment, and an explicit
#      instance-id allowlist (AXON_BASELINE_INSTANCE_IDS, pre-existing baseline instances only).
#   1. Before start: the instance's InstanceInitiatedShutdownBehavior is `stop` (never
#      `terminate`), it is `stopped`, of the configured type, with an instance profile (for SSM);
#      the before-state is recorded.
#   4. The stop-on-exit trap is installed before the instance is started: ANY exit (success,
#      error, Ctrl-C, TERM) stops it, waits for `stopped` and prints it.
#   2. Immediately after start: an ON-INSTANCE hard timer, `sudo shutdown -h +N` (N defaults to
#      90 minutes, at most 180) through SSM Run Command, read back from
#      /run/systemd/shutdown/scheduled before any benchmark work.
#   3. An OFF-INSTANCE switch that does not depend on this session: a CloudWatch alarm with the
#      built-in EC2 stop action (arn:aws:automate:us-east-2:ec2:stop) on CPU below a threshold
#      for 3 × 10-minute periods; plus, only when an execution role is configured, an
#      EventBridge Scheduler one-time stop at start + N + 15 minutes. Both are verified.
#   5. After the confirmed stop: the alarm (and schedule) are deleted and a receipt is written
#      (start/stop timestamps, billed-hours estimate at the configured $/h, the stopped state).
#
# The VM reads the fixtures with read-only R2 S3 credentials scoped to axon-dist-bench-fixtures,
# kept on the VM in a root-only env file (`r2_env_file` in the config); this script never sees
# them. It creates no instance, terminates nothing, and changes no security group or IAM.
#
# Usage: baseline-runbook.sh --config aws-vm.json --instance-id i-… --allow-hosted \
#          --stop-owner "NAME" [--spend-cap-usd 50] [--timer-minutes 90] [--receipt PATH]
set -euo pipefail
set +x

allow=0 cap=50 owner= instance= config= timer= receipt=
while [[ $# -gt 0 ]]; do
    case "$1" in
        --allow-hosted) allow=1; shift ;;
        --spend-cap-usd) cap=${2-}; shift 2 || shift ;;
        --stop-owner) owner=${2-}; shift 2 || shift ;;
        --instance-id) instance=${2-}; shift 2 || shift ;;
        --config) config=${2-}; shift 2 || shift ;;
        --timer-minutes) timer=${2-}; shift 2 || shift ;;
        --receipt) receipt=${2-}; shift 2 || shift ;;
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
    printf '%s %s\n' "$(date -u +%H:%M:%SZ)" "$line"
}
cfg() {
    python3 -c 'import json,sys; v=json.load(open(sys.argv[1])).get(sys.argv[2]); print("" if v is None else v)' "$config" "$1"
}

# 0. The hosted guard. Nothing is contacted before it passes.
missing=()
[[ $allow == 1 ]] || missing+=("the explicit --allow-hosted flag")
if ! python3 -c 'import math,sys; v=float(sys.argv[1]); sys.exit(0 if math.isfinite(v) and v > 0 else 1)' "${cap:-x}" 2>/dev/null; then
    missing+=("a positive spend cap in USD (--spend-cap-usd)")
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
    region=$(cfg region)
    [[ "$region" == us-east-2 ]] || missing+=("config region us-east-2 (the approved region), not '$region'")
    timer=${timer:-$(cfg timer_minutes)}
    if [[ ! "$timer" =~ ^[0-9]+$ ]] || (( timer < 1 || timer > MAX_TIMER_MINUTES )); then
        missing+=("--timer-minutes in 1..$MAX_TIMER_MINUTES")
    fi
    rate=$(cfg hourly_usd)
    bench=$(cfg benchmark_command)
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

instance_type=$(cfg instance_type)
r2_env=$(cfg r2_env_file)
role=$(cfg scheduler_role_arn)
period=$(cfg alarm_period_seconds); periods=$(cfg alarm_evaluation_periods); threshold=$(cfg alarm_cpu_threshold)
alarm="axon-baseline-idle-stop-${instance}"
schedule="axon-baseline-stop-${instance}"
receipt=${receipt:-$(cd "$(dirname "$0")/../../../.." && pwd)/docs/qualification/aws-baseline-receipt-$(date -u +%Y%m%dT%H%M%SZ).json}
ec2() { aws --region "$region" --output text ec2 "$@"; }
say "hosted guard passed: account=<AWS_ACCOUNT_ID> instance=$instance spend_cap_usd=$cap stop_owner=$owner_clean timer=${timer}m"

# 1. Before start.
behavior=$(ec2 describe-instance-attribute --instance-id "$instance" --attribute instanceInitiatedShutdownBehavior --query 'InstanceInitiatedShutdownBehavior.Value')
if [[ "$behavior" != stop ]]; then
    say "refusing: InstanceInitiatedShutdownBehavior is '$behavior', not 'stop' (an on-instance shutdown could terminate it)"
    exit 4
fi
read -r before_state before_type before_profile < <(ec2 describe-instances --instance-ids "$instance" \
    --query 'Reservations[0].Instances[0].[State.Name,InstanceType,IamInstanceProfile.Arn]')
say "before: state=$before_state type=$before_type shutdown_behavior=$behavior"
[[ "$before_state" == stopped ]] || { say "refusing: the instance is '$before_state', not 'stopped' (in use?)"; exit 4; }
[[ "$before_type" == "$instance_type" ]] || { say "refusing: the instance is a $before_type, not $instance_type"; exit 4; }
[[ -n "$before_profile" && "$before_profile" != None ]] || { say "refusing: no instance profile (SSM Run Command is needed to arm the timer)"; exit 4; }

# 4. The stop-on-exit path, installed before the start.
started=0 start_ts= stop_ts= final_state=unknown timer_armed=no alarm_created=no schedule_created=no bench_status=not-run
stop_now() {
    local rc=$?
    trap - EXIT INT TERM
    set +e
    [[ $bench_status == running ]] && bench_status=interrupted
    if [[ $started == 1 ]]; then
        say "stopping the instance (exit code $rc)"
        ec2 stop-instances --instance-ids "$instance" >/dev/null
        ec2 wait instance-stopped --instance-ids "$instance"
        final_state=$(ec2 describe-instances --instance-ids "$instance" --query 'Reservations[0].Instances[0].State.Name')
        stop_ts=$(date -u +%s)
        say "instance state: $final_state"
        # 5. Cleanup only after the confirmed stop.
        if [[ "$final_state" == stopped ]]; then
            if [[ $alarm_created == yes ]]; then
                aws --region "$region" cloudwatch delete-alarms --alarm-names "$alarm" && alarm_created=deleted
            fi
            if [[ $schedule_created == yes ]]; then
                aws --region "$region" scheduler delete-schedule --name "$schedule" && schedule_created=deleted
            fi
        else
            say "WARNING: not confirmed stopped; leaving the alarm${role:+ and schedule} in place as the backstop"
            [[ $rc == 0 ]] && rc=6
        fi
        python3 - "$receipt" "$(mask "$instance")" "$region" "$before_type" "$owner_clean" "$cap" \
            "$before_state" "$behavior" "$timer" "$timer_armed" "$alarm_created" "$schedule_created" \
            "$bench_status" "${start_ts:-0}" "${stop_ts:-0}" "$rate" "$final_state" "$rc" <<'PY'
import json, sys
(path, instance, region, itype, owner, cap, before_state, behavior, timer, armed, alarm,
 schedule, bench, start, stop, rate, final, rc) = sys.argv[1:]
start, stop, rate = int(start), int(stop), float(rate)
billed = max(60, max(0, stop - start)) / 3600
json.dump({
    "schema": "axon-aws-baseline-receipt-v1",
    "instance": instance,
    "region": region,
    "instance_type": itype,
    "stop_owner": owner,
    "spend_cap_usd": float(cap),
    "before": {"state": before_state, "shutdown_behavior": behavior},
    "timer_minutes": int(timer),
    "on_instance_timer": armed,
    "off_instance_switch": {"cloudwatch_alarm": alarm, "scheduler": schedule},
    "benchmark": bench,
    "start_unix": start,
    "stop_unix": stop,
    "billed_hours_estimate": round(billed, 4),
    "cost_estimate_usd": round(billed * rate, 4),
    "hourly_usd": rate,
    "final_state": final,
    "exit_code": int(rc),
}, open(path, "w"), indent=2)
print("receipt:", path)
PY
    fi
    exit "$rc"
}
trap stop_now EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# 2. Start, then immediately arm the on-instance timer and read it back.
ec2 start-instances --instance-ids "$instance" >/dev/null
started=1
start_ts=$(date -u +%s)
ec2 wait instance-running --instance-ids "$instance"
say "running; waiting for SSM"
for _ in $(seq 1 60); do
    ping=$(aws --region "$region" --output text ssm describe-instance-information \
        --filters "Key=InstanceIds,Values=$instance" --query 'InstanceInformationList[0].PingStatus' || true)
    [[ "$ping" == Online ]] && break
    sleep 5
done
[[ "$ping" == Online ]] || { say "refusing: SSM is not online on the instance; cannot arm the timer"; exit 5; }
run_on_instance() {
    aws --region "$region" --output text ssm send-command --instance-ids "$instance" \
        --document-name AWS-RunShellScript --parameters "commands=[\"$1\"]" --query 'Command.CommandId'
}
# Waits for an SSM command in THIS shell (never a `$(…)` subshell, so a signal to the script is
# handled within one poll) and sets CMD_STATUS and CMD_OUTPUT.
CMD_STATUS= CMD_OUTPUT=
wait_command() {
    local id=$1 limit=$2
    CMD_STATUS=Pending
    for _ in $(seq 1 "$limit"); do
        CMD_STATUS=$(aws --region "$region" --output text ssm get-command-invocation \
            --command-id "$id" --instance-id "$instance" --query 'Status' || echo Pending)
        case "$CMD_STATUS" in Success|Failed|Cancelled|TimedOut) break ;; esac
        sleep 2
    done
    CMD_OUTPUT=$(aws --region "$region" --output text ssm get-command-invocation --command-id "$id" \
        --instance-id "$instance" --query 'StandardOutputContent' || true)
}
cmd=$(run_on_instance "sudo shutdown -h +$timer && cat /run/systemd/shutdown/scheduled")
wait_command "$cmd" 60
if [[ "$CMD_STATUS" != Success ]] || ! printf '%s\n' "$CMD_OUTPUT" | grep -q '^USEC=' ||
    ! printf '%s\n' "$CMD_OUTPUT" | grep -Eq '^MODE=(poweroff|halt)'; then
    say "refusing: the on-instance timer could not be confirmed (status $CMD_STATUS)"
    exit 5
fi
timer_armed="shutdown -h +$timer (read back)"
say "on-instance timer armed: shutdown -h +$timer"

# 3. The off-instance switch: a CloudWatch alarm with the EC2 stop action (and, with an
#    execution role, a one-time EventBridge Scheduler stop).
stop_arn="arn:aws:automate:$region:ec2:stop"
aws --region "$region" cloudwatch put-metric-alarm --alarm-name "$alarm" \
    --alarm-description "axon baseline: stop the instance when idle (owner: $owner_clean)" \
    --namespace AWS/EC2 --metric-name CPUUtilization --dimensions "Name=InstanceId,Value=$instance" \
    --statistic Average --period "$period" --evaluation-periods "$periods" --threshold "$threshold" \
    --comparison-operator LessThanThreshold --treat-missing-data notBreaching \
    --alarm-actions "$stop_arn"
alarm_created=yes
actions=$(aws --region "$region" --output text cloudwatch describe-alarms --alarm-names "$alarm" \
    --query 'MetricAlarms[0].[ActionsEnabled,AlarmActions[0]]')
[[ "$actions" == "True"*"$stop_arn"* ]] || { say "refusing: the idle-stop alarm could not be confirmed"; exit 5; }
say "off-instance switch: CloudWatch alarm (EC2 stop action, CPU < $threshold% for $periods × ${period}s)"
if [[ -n "$role" && "$role" != *"<"* ]]; then
    at=$(python3 -c 'import datetime,sys; t=datetime.datetime.fromtimestamp(int(sys.argv[1])+60*(int(sys.argv[2])+15), datetime.timezone.utc); print(t.strftime("%Y-%m-%dT%H:%M:%S"))' "$start_ts" "$timer")
    aws --region "$region" scheduler create-schedule --name "$schedule" --schedule-expression "at($at)" \
        --schedule-expression-timezone UTC --flexible-time-window Mode=OFF --action-after-completion DELETE \
        --target "{\"Arn\":\"arn:aws:scheduler:::aws-sdk:ec2:stopInstances\",\"RoleArn\":\"$role\",\"Input\":\"{\\\"InstanceIds\\\":[\\\"$instance\\\"]}\"}" >/dev/null
    schedule_created=yes
    say "off-instance switch: EventBridge Scheduler one-time stop at $at UTC"
else
    say "off-instance switch: no scheduler execution role configured; the CloudWatch alarm is the backstop"
fi

# The benchmark: the VM sources its read-only fixtures credentials itself.
say "benchmark: starting"
bench_cmd=$(run_on_instance "set -a; . $r2_env; set +a; $bench")
bench_status=running
wait_command "$bench_cmd" $(( (timer - 5) * 30 ))
bench_status=$CMD_STATUS
say "benchmark: $bench_status"
[[ "$bench_status" == Success ]] || exit 7
exit 0
