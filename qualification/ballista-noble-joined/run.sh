#!/bin/bash
set -euo pipefail
umask 077
export LC_ALL=C
scratch=$1 head=$2
width=${3:-1}
[[ "$width" == 1 || "$width" == 2 ]]
tasks_max=$((128 * width))
repo=$(git rev-parse --show-toplevel)
test "$(git rev-parse HEAD)" = "$head"
test -z "${PREP_ACTIONS_TOKEN+x}"
test "$(node -v)" = v25.4.0
test -f /sys/fs/cgroup/cgroup.controllers
test "$(df -Pk /var/tmp | awk 'END {print $4}')" -ge 4194304
stage=$(sudo -n /usr/bin/mktemp -d /var/tmp/axon-noble.XXXXXXXX)
[[ "$stage" =~ ^/var/tmp/axon-noble\.[A-Za-z0-9]{8}$ ]]
unit="axon-noble-${stage##*.}.service"
owned=false
entered=false
safe=false
# shellcheck disable=SC2329
finish() {
    rc=$?
    trap - EXIT
    if [[ "$owned" == true ]]; then
        if sudo -n /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/bin             PYTHONPATH="$stage/src/qualification/ballista-noble-loader"             /usr/bin/python3 -B -c 'import sys; from supervise import clear; sys.exit(not clear(sys.argv[1]))' "$unit"; then
            safe=true
        else
            rc=1
        fi
    else
        safe=true
    fi
    for f in native-root.json joined.json resources.json; do
        if sudo -n /usr/bin/test -f "$stage/report/$f"; then
            # The runner intentionally owns the exported receipt.
            # shellcheck disable=SC2024
            sudo -n /usr/bin/cat "$stage/report/$f" > "$scratch/report/$f" || rc=1
        else
            rc=1
        fi
    done
    if [[ "$safe" == true ]] && sudo -n /usr/bin/rm -rf --one-file-system -- "$stage" &&
        sudo -n /usr/bin/test ! -e "$stage"; then
        printf '{"unit":"%s","unit_teardown_verified":%s,"root_scratch_removed":true}\n' "$unit" "$owned" > "$scratch/report/cleanup.json" || rc=1
    else
        printf '{"unit":"%s","unit_teardown_verified":false,"root_scratch_removed":false}\n' "$unit" > "$scratch/report/cleanup.json"
        rc=1
    fi
    if [[ "$entered" != true ]]; then rc=1; fi
    exit "$rc"
}
trap finish EXIT
sudo -n /usr/bin/install -d -m 0755 "$stage/src" "$stage/prep" "$stage/input"
sudo -n /usr/bin/install -d -m 0700 "$stage/report"
sudo -n /usr/bin/install -d -m 0755 "$stage/work"
# Copy reviewed bytes from Git, never a mutable checkout, into the root-owned stage.
git -C "$repo" archive "$head" qualification/ballista-noble-joined qualification/ballista-noble-loader     qualification/ballista-width-one-bridge qualification/offline-width-one-worker-bridge     qualification/ballista-axon-wasm-linux/{leaf-artifact.json,read-gate.mjs,observe-settlement.mjs} |
    sudo -n /usr/bin/tar -xf - -C "$stage/src" --no-same-owner
# A non-root peer needs to traverse the stage, but cannot mutate any of its inputs.
sudo -n /usr/bin/chmod 0755 "$stage"
for f in manifest.json config.json layer.tar.gz; do
    sudo -n /usr/bin/install -m 0444 "$scratch/work/$f" "$stage/prep/$f"
done
sudo -n /usr/bin/cp -R "$scratch/oci" "$stage/oci"
sudo -n /usr/bin/install -m 0444 "$stage/src/qualification/ballista-width-one-bridge/setup/bindings.json" "$stage/input/bindings.json"
sudo -n /usr/bin/install -m 0444 "$stage/src/qualification/ballista-noble-joined/ca.pem" "$stage/input/ca.pem"
sudo -n /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/bin LC_ALL=C     /usr/bin/python3 -B "$stage/src/qualification/ballista-noble-joined/image.py" "$stage"
test "$(sudo -n /usr/bin/systemctl show "$unit" -p LoadState --value)" = not-found
test ! -e "/sys/fs/cgroup/system.slice/$unit"
owned=true
rc=0
# shellcheck disable=SC2024
sudo -n /usr/bin/timeout --kill-after=5s 120s /usr/bin/systemd-run --quiet --wait --pipe --unit="$unit"     -p RuntimeMaxSec=90s -p TimeoutStopSec=10s -p KillMode=control-group     -p MemoryMax=3G -p TasksMax="$tasks_max" -p CPUQuota=200% -p NoNewPrivileges=yes     -- /usr/bin/env -i PATH="$(dirname "$(command -v node)"):/usr/sbin:/usr/bin:/bin"     LC_ALL=C TZ=UTC HOME=/nonexistent TMPDIR="$stage/work"     /usr/bin/unshare --mount --net --pid --fork --kill-child --mount-proc     /bin/bash "$stage/src/qualification/ballista-noble-joined/namespace.sh"     "$stage" "$scratch/work" "$stage/report" "$head" "$(id -u)" "$(id -g)" "$unit" "$width"     2>&1 | awk '
        /^(loopback_only_no_default_routes|immutable_native_root|resources_collected|no_remaining_tcp_or_udp_listeners|listener_probe_failed|listeners_remain)$/ {
            if (!seen[$0]++) print
            else unexpected = 1
            next
        }
        { unexpected = 1 }
        END { if (unexpected) print "unexpected_namespace_output" }
    ' > "$scratch/report/namespace.txt" || rc=$?
if cmp -s "$scratch/report/namespace.txt" <(printf '%s\n' loopback_only_no_default_routes immutable_native_root resources_collected no_remaining_tcp_or_udp_listeners); then
    entered=true
fi
exit "$rc"
