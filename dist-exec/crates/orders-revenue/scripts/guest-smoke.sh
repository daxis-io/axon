#!/usr/bin/env bash
# Bounded, no-push smoke of the assembled receiver image on linux/amd64. It starts the exact image
# built by image-gate.sh with --network none, a read-only root, no published ports and no privileges
# beyond the image user. The entrypoint is the opt-in supervisor, which starts the forwarder and the
# receiver from the image. Inside the guest the smoke:
#   - checks the negative cases first (readiness before a profile, one changed byte, a duplicate,
#     a wrong bearer), each refused by the shipped exec helper with the supervisor's reason;
#   - delivers the exact synthetic profile bytes on the helper's stdin and requires `delivered`;
#   - requires the supervisor's two-probe readiness reply with the exact profile digest and launch;
#   - checks the children are its own (parent is the supervisor, PID 1) and that the guest listens
#     only on loopback and has no interface other than lo;
#   - stops the container with SIGTERM and requires exit 0 and the supervisor's child statuses.
# The harness submits no COUNT query and makes no network call. Its only input is the synthetic
# fixture written by the native suite (`guest_fixture_export`); the STOP record in that fixture was
# written by the operator's set_stop path and is observed here, not fenced or exercised.
#   scripts/guest-smoke.sh --image <tag> --fixture <export dir> --evidence <dir>
set -euo pipefail
# The privileged zero check, which the contract test also runs as a self-test.
# shellcheck source=profile-zero-check.sh
source "$(dirname "${BASH_SOURCE[0]}")/profile-zero-check.sh"
engine=docker image='' fixture='' evidence=''
while [[ $# -gt 0 ]]; do
  case "$1" in
    --image) image=${2:?}; shift 2 ;;
    --fixture) fixture=${2:?}; shift 2 ;;
    --evidence) evidence=${2:?}; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ -n "$image" && -d "$fixture" && -n "$evidence" ]] || { echo "usage: guest-smoke.sh --image TAG --fixture DIR --evidence DIR" >&2; exit 2; }
command -v "$engine" >/dev/null || { echo "refusing: container engine '$engine' not found" >&2; exit 3; }
command -v jq >/dev/null || { echo "refusing: jq not found" >&2; exit 3; }

mkdir -p "$evidence"
work=$(mktemp -d "${TMPDIR:-/tmp}/guest-smoke.XXXXXX")
name="axon-guest-smoke-$$"
ctl="$work/ctl"
cleanup() {
  local status=$?
  if [[ $status -ne 0 ]]; then
    "$engine" logs "$name" >"$evidence/container-logs.txt" 2>&1 || true
  fi
  "$engine" rm -f "$name" >/dev/null 2>&1 || true
  sudo rm -rf "$work" || true
  exit "$status"
}
trap cleanup EXIT

log() { printf '%s\n' "$*" | tee -a "$evidence/steps.log"; }
fail() { log "FAIL: $*"; exit 1; }

# The receiver runs as uid 10003: give it the control directory and the fixture (its control
# store). Only this run's temporary and fixture directories are changed.
# Created as the receiver's own directory in one step (owner and mode set at creation, no window in
# which the runner owns it). Only this run's temporary directory is involved.
sudo install -d -m 0700 -o 10003 -g 10003 "$ctl"
sudo chown -R 10003:10003 "$fixture"

sha=$(tr -d '\n' < "$fixture/profile.sha256")
launch=$(tr -d '\n' < "$fixture/launch.txt")
[[ "$sha" =~ ^[0-9a-f]{64}$ ]] || fail "fixture profile digest is malformed"
[[ "$launch" =~ ^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$ ]] || fail "fixture launch id is malformed"
# The bytes delivered are the admitted file itself: its digest must be the pinned one. The
# profile's own deadline must be bounded and still open: the receiver refuses an expired profile at
# readiness (504), and this admission was made just before the smoke, so it must have time left.
[[ "$(sha256sum "$fixture/profile.json" | cut -d' ' -f1)" == "$sha" ]] || fail "the admitted profile bytes differ from the pinned digest"
profile_bytes=$(wc -c < "$fixture/profile.json")
deadline_ms=$(jq -r '.deadline_at_ms' "$fixture/profile.json")
remaining_s=$(( (deadline_ms - $(date +%s) * 1000) / 1000 ))
(( remaining_s >= 240 && remaining_s <= 600 )) || fail "admitted profile has ${remaining_s}s left; expected 240..600 (bounded expiry)"
log "admission: exact profile sha256=$sha, deadline_at_ms=$deadline_ms, ${remaining_s}s of expiry left"
# The STOP record's path is where the store wrote it, recorded by the export, relative to the fixture.
stop_file="$fixture/$(tr -d '\n' < "$fixture/stop-record.relpath")"
[[ -f "$stop_file" && "$(basename "$(dirname "$stop_file")")" == _ops ]] || fail "synthetic STOP record missing under _ops/ before startup"
stop_before=$(sha256sum "$stop_file" | cut -d' ' -f1)
log "fixture: profile sha256=$sha launch=$launch stop_record=${stop_file#"$fixture"/} stop_record_sha256=$stop_before"

# Observation points: files on the host (control directory and fixture) and processes in the guest.
# One record per process, run inside the guest: `pid ppid state exe`. The parent is the field after
# the last ") " of /proc/<pid>/stat, and the executable is /proc/<pid>/exe. The 15-byte comm is not
# used: it truncates the child names. Each record is one line, so the host parses it as fields.
PROC_TABLE='
for d in /proc/[0-9]*; do
  pid=${d#/proc/}
  stat=$(cat "$d/stat" 2>/dev/null) || continue
  rest=${stat##*) }
  set -- $rest
  exe=$(readlink "$d/exe" 2>/dev/null) || exe=-
  printf "%s %s %s %s\n" "$pid" "$2" "$1" "$exe"
done'
observe() {
  local label=$1
  sudo find "$ctl" "$fixture" -printf '%p %s %m %u:%g\n' | LC_ALL=C sort > "$evidence/files-$label.txt"
  "$engine" exec "$name" sh -c "$PROC_TABLE" > "$evidence/procs-$label.txt" 2>/dev/null || true
}

# verify_processes LABEL: the supervisor is the only process at its exact path and is alive, and the
# forwarder and the receiver are each the only process at their exact path and each is a child of
# that supervisor. Every fact comes from the table's own fields; nothing is matched on comm.
verify_processes() {
  local table=$evidence/procs-$1.txt sup fwd rcv sup_pid sup_state fwd_pid rcv_pid
  sup=$(awk '$4 == "/usr/local/bin/axon-count-receiver-supervisor"' "$table")
  fwd=$(awk '$4 == "/usr/local/bin/axon-count-loopback"' "$table")
  rcv=$(awk '$4 == "/usr/local/bin/axon-orders-revenue"' "$table")
  if [[ "$(grep -c . <<<"$sup")" != 1 || "$(grep -c . <<<"$fwd")" != 1 || "$(grep -c . <<<"$rcv")" != 1 ]]; then
    log "process table ($1): $(tr '\n' ';' < "$table")"
    fail "process table ($1): expected one supervisor, one forwarder and one receiver at their exact paths"
  fi
  sup_pid=$(awk '{ print $1 }' <<<"$sup")
  sup_state=$(awk '{ print $3 }' <<<"$sup")
  fwd_pid=$(awk '{ print $1 }' <<<"$fwd")
  rcv_pid=$(awk '{ print $1 }' <<<"$rcv")
  [[ "$sup_state" =~ ^[RSD]$ ]] || fail "the supervisor (pid $sup_pid) is not alive: state $sup_state"
  [[ "$sup_pid" == 1 ]] || fail "the supervisor is not PID 1 in the container (pid $sup_pid)"
  [[ "$(awk '{ print $2 }' <<<"$fwd")" == "$sup_pid" ]] || fail "the forwarder (pid $fwd_pid) is not the supervisor's child"
  [[ "$(awk '{ print $2 }' <<<"$rcv")" == "$sup_pid" ]] || fail "the receiver (pid $rcv_pid) is not the supervisor's child"
  log "processes ($1): supervisor pid $sup_pid state $sup_state; forwarder pid $fwd_pid and receiver pid $rcv_pid are its children at their exact paths"
}

# The readiness wait is bounded from here: the supervisor's own startup deadline starts after this.
started_at=$(date +%s)
"$engine" run -d --name "$name" --platform linux/amd64 \
  --network none --read-only --cap-drop ALL --security-opt no-new-privileges \
  --pids-limit 128 --memory 1g --tmpfs /tmp:rw,nosuid,nodev,mode=1777 \
  --env-file "$fixture/receiver.env" \
  -v "$ctl:/run/axon-count-receiver" -v "$fixture:/var/lib/axon-guest" \
  --entrypoint /usr/local/bin/axon-count-receiver-supervisor \
  "$image" "$sha" "$launch" 127.0.0.1:18080 >/dev/null
log "started $name from $image (network none, read-only root, no published ports)"

for _ in $(seq 1 150); do
  # The control directory belongs to the receiver's uid (0700), so the runner reads it through sudo.
  sudo test -S "$ctl/control.sock" && break
  sleep 0.2
done
if ! sudo test -S "$ctl/control.sock"; then
  log "container state: $("$engine" inspect -f 'status={{.State.Status}} exit={{.State.ExitCode}} oom={{.State.OOMKilled}}' "$name" 2>&1 || true)"
  fail "the supervisor never bound its control socket"
fi
[[ "$("$engine" inspect -f '{{.State.Running}}' "$name")" == true ]] || fail "the container is not running after startup"
observe startup
log "startup: control socket bound; container running"

# run_exec KIND BODY-FILE LABEL: runs the shipped exec helper in the guest once and keeps its
# one-line reply (which carries no secret) as evidence. It sets LAST_CODE and LAST_REPLY and never
# judges the outcome; each caller decides what an exit status means.
run_exec() {
  local kind=$1 body=$2 label=$3 out code=0
  out=$(timeout 90 "$engine" exec -i "$name" /usr/local/bin/axon-count-receiver-exec "$kind" < "$body" 2>"$evidence/$label.stderr") || code=$?
  printf '%s\n' "$out" > "$evidence/$label.json"
  log "$label: exit $code reply $(jq -c . <<<"$out" 2>/dev/null || echo '<none>')"
  LAST_CODE=$code
  LAST_REPLY=$out
}

# deliver KIND BODY-FILE EXPECTED-EXIT LABEL: one exec, which must exit as expected.
deliver() {
  run_exec "$1" "$2" "$4"
  [[ "$LAST_CODE" == "$3" ]] || fail "$4: expected exit $3, got $LAST_CODE"
}

LAST_REPLY=
# 1. Readiness before any profile is refused; the supervisor refuses the bearer itself.
deliver readiness "$fixture/bearer.txt" 1 readiness-before-profile
[[ "$(jq -r .error <<<"$LAST_REPLY")" == NOT_STARTED ]] || fail "readiness before profile: wrong reason"

# 2. One changed byte is a different profile: refused by the exact-bytes digest; nothing is written.
cp "$fixture/profile.json" "$work/changed.json"
printf '!' | dd of="$work/changed.json" bs=1 seek=1 conv=notrunc status=none
deliver profile "$work/changed.json" 1 profile-one-byte-changed
[[ "$(jq -r .error <<<"$LAST_REPLY")" == PROFILE_DIGEST_MISMATCH ]] || fail "changed profile: wrong reason"
sudo test ! -e "$ctl/profile.json" || fail "a refused profile was written"

# 3. The exact bytes are delivered once.
deliver profile "$fixture/profile.json" 0 profile-exact
[[ "$(jq -r .state <<<"$LAST_REPLY")" == delivered ]] || fail "exact profile was not delivered"
sudo test -f "$ctl/profile.json" || fail "the accepted profile is not in the control directory"

# 4. A second delivery of the same profile is refused.
deliver profile "$fixture/profile.json" 1 profile-duplicate
[[ "$(jq -r .error <<<"$LAST_REPLY")" == DUPLICATE_DELIVERY ]] || fail "duplicate profile: wrong reason"

# 5. A bearer that does not match the profile digest is refused.
printf '%064d' 0 | tr 0 e > "$work/wrong-bearer.txt"
deliver readiness "$work/wrong-bearer.txt" 1 readiness-wrong-bearer
[[ "$(jq -r .error <<<"$LAST_REPLY")" == READINESS_BEARER_MISMATCH ]] || fail "wrong bearer: wrong reason"

# 6. The exact bearer. Readiness is asynchronous: the receiver may answer a moment after its bound
#    address is printed, so the supervisor replies NOT_READY until its two in-guest probes agree.
#    Retry only that explicit NOT_READY, for at most the startup bound measured from container
#    start. Anything else (another reply, a malformed reply, an exit, a missed bound) fails now.
ready_by=$((started_at + 60))
attempt=0
while :; do
  attempt=$((attempt + 1))
  run_exec readiness "$fixture/bearer.txt" "readiness-exact-$attempt"
  [[ "$LAST_CODE" == 0 ]] && break
  error=$(jq -r '.error // empty' <<<"$LAST_REPLY" 2>/dev/null || true)
  [[ "$LAST_CODE" == 1 && "$error" == NOT_READY ]] \
    || fail "readiness attempt $attempt: not an explicit NOT_READY (exit $LAST_CODE, reply $LAST_REPLY)"
  [[ "$("$engine" inspect -f '{{.State.Running}}' "$name")" == true ]] \
    || fail "the container exited while readiness was pending (attempt $attempt)"
  (( $(date +%s) < ready_by )) \
    || fail "readiness was not reached by the startup bound after $attempt attempts (last reply $LAST_REPLY)"
  sleep 0.5
done
# A success counts only if it arrived inside the bound: a late ready is refused, never accepted.
(( $(date +%s) < ready_by )) || fail "a ready reply arrived after the startup bound"
log "readiness: exact bearer ready after $attempt attempt(s), $(( $(date +%s) - started_at ))s after container start"
ready=$LAST_REPLY
[[ "$(jq -r .state <<<"$ready")" == ready ]] || fail "readiness did not report ready"
[[ "$(jq -r .profile_sha256 <<<"$ready")" == "$sha" ]] || fail "ready reply has the wrong profile digest"
[[ "$(jq -r .launch_id <<<"$ready")" == "$launch" ]] || fail "ready reply has the wrong launch"
receiver_address=$(jq -r .receiver <<<"$ready")
[[ "$receiver_address" =~ ^127\.0\.0\.1:[0-9]+$ ]] || fail "receiver is not bound to loopback: $receiver_address"
boot_id=$(jq -r .boot_id <<<"$ready")
log "ready: receiver $receiver_address boot $boot_id"

# 7. Once ready, a further readiness request is refused: the boot is steady.
deliver readiness "$fixture/bearer.txt" 1 readiness-after-ready
[[ "$(jq -r .error <<<"$LAST_REPLY")" == ALREADY_READY ]] || fail "readiness after ready: wrong reason"

# 8. Steady state: both children are the supervisor's own (parent PID 1), alive, and no guest
#    socket listens anywhere but loopback; the only interface is lo.
sleep 3
observe ready
verify_processes ready
"$engine" exec "$name" cat /proc/net/dev > "$evidence/net-dev.txt"
awk -F: 'NR > 2 { gsub(/ /, "", $1); if ($1 != "lo") bad = 1 } END { exit bad ? 1 : 0 }' "$evidence/net-dev.txt" \
  || fail "the guest has an interface other than lo"
"$engine" exec "$name" cat /proc/net/tcp > "$evidence/net-tcp.txt"
awk 'NR > 1 && $4 == "0A" { split($2, a, ":"); if (a[1] != "0100007F") bad = 1; n++ } END { exit (bad || n < 1) ? 1 : 0 }' \
  "$evidence/net-tcp.txt" || fail "a guest listener is not on 127.0.0.1 only"
"$engine" exec "$name" cat /proc/net/tcp6 > "$evidence/net-tcp6.txt"
awk 'NR > 1 && $4 == "0A" { n++ } END { exit n > 0 ? 1 : 0 }' "$evidence/net-tcp6.txt" \
  || fail "the guest has an IPv6 listener"
log "guest network: interfaces lo only; TCP listeners all on 127.0.0.1"
[[ "$("$engine" inspect -f '{{.HostConfig.NetworkMode}}' "$name")" == none ]] || fail "network mode is not none"
ports=$("$engine" inspect -f '{{json .HostConfig.PortBindings}}' "$name")
[[ "$ports" == "{}" || "$ports" == null ]] || fail "ports are published: $ports"

# 9. Normal shutdown: SIGTERM to PID 1, the supervisor stops both children and exits 0.
timeout 90 "$engine" stop -t 60 "$name" >/dev/null
exit_code=$("$engine" inspect -f '{{.State.ExitCode}}' "$name")
oom=$("$engine" inspect -f '{{.State.OOMKilled}}' "$name")
"$engine" logs "$name" > "$evidence/container-logs.txt" 2>&1 || true
[[ "$exit_code" == 0 && "$oom" == false ]] || fail "shutdown: exit $exit_code oom $oom (expected a clean 0)"
grep -Eq 'children stopped: forwarder signal: 15.*; receiver signal: 15' "$evidence/container-logs.txt" \
  || fail "shutdown log lacks both children's TERM status"
observe shutdown
[[ "$(sudo sha256sum "$stop_file" | cut -d' ' -f1)" == "$stop_before" ]] || fail "the STOP record changed during the run"
# Nothing is deleted at stop. The profile name is left as found, at its original length, and this
# launch's bytes were zeroed through the descriptor the supervisor held. The socket name is inert.
# The check runs in a privileged process that opens the file itself, and its own status decides: a
# failed read or comparison fails the smoke. No byte of the profile is printed.
PRIV=sudo profile_zeroed "$ctl/profile.json" "$profile_bytes" \
  || fail "the profile was not verified as zeroed on shutdown (its size or its bytes did not match)"
# The bearer and the profile bytes never reach the logs.
if grep -Fq "$(cat "$fixture/bearer.txt")" "$evidence/container-logs.txt" || grep -Fq '"bearer_sha256"' "$evidence/container-logs.txt"; then
  fail "container logs contain a bearer or profile key"
fi
log "shutdown: exit 0, not OOM-killed, children TERM'd and reaped, profile zeroed in place (no name removed), STOP record unchanged"
log "PASS: guest smoke on $image (no query submitted, no outbound traffic, not published)"
