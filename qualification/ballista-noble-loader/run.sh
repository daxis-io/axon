#!/bin/bash
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd)
scratch=$1
head=$2
profile=( "${@:3}" )
if [[ ${#profile[@]} -ne 0 ]]; then
    [[ ${#profile[@]} -eq 1 && ${profile[0]} == image ]]
fi
report=$scratch/report
test "$(/usr/bin/uname -sm)" = 'Linux x86_64'
sudo -n /usr/bin/true
test -f /sys/fs/cgroup/cgroup.controllers
/usr/bin/systemctl show --property=Version --value >/dev/null
test "$(/usr/bin/df -Pk /var/tmp | /usr/bin/awk 'END {print $4}')" -ge 4194304
test "$(git -C "$here" rev-parse HEAD)" = "$head"
python3 -B - "$report/runner.json" "$head" <<'PY'
import json, os, pathlib, re, shutil, sys
def component(key):
    value = os.environ.get(key, "")
    return value if re.fullmatch(r"[A-Za-z0-9._-]{1,80}", value) else "unknown"
pathlib.Path(sys.argv[1]).write_text(json.dumps({
    "head": sys.argv[2], "run": component("GITHUB_RUN_ID"), "attempt": component("GITHUB_RUN_ATTEMPT"),
    "image_os": component("ImageOS"), "image_version": component("ImageVersion"),
    "prep_step_token_in_environment": "PREP_ACTIONS_TOKEN" in os.environ,
    "kernel": os.uname().release, "free_bytes_var_tmp": shutil.disk_usage("/var/tmp").free
}, sort_keys=True) + "\n")
PY
test -z "${PREP_ACTIONS_TOKEN+x}"
stage=$(sudo -n /usr/bin/mktemp -d /var/tmp/axon-noble.XXXXXXXX)
[[ "$stage" =~ ^/var/tmp/axon-noble\.[A-Za-z0-9]{8}$ ]]
owned=false
# Invoked by the EXIT trap below.
# shellcheck disable=SC2329
finish() {
    rc=$?
    trap - EXIT
    if [[ $owned == true ]]; then
        if sudo -n /usr/bin/rm -rf --one-file-system -- "$stage" &&
            sudo -n /usr/bin/test ! -e "$stage"; then
            printf '%s\n' '{"root_scratch":"removed"}' > "$report/cleanup.json"
        else
            printf '%s\n' '{"root_scratch":"unverified"}' > "$report/cleanup.json"
            rc=1
        fi
    else
        printf '%s\n' '{"root_scratch":"retained_for_runner_disposal"}' > "$report/cleanup.json"
        rc=1
    fi
    exit "$rc"
}
trap finish EXIT
owned=true
sudo -n /usr/bin/install -d -m 0755 "$stage/elf"
for file in pins.py prepare.py rootfs.py supervise.py unit.py namespace.sh smoke-guest.sh self-check.json noble-library-lock.json package_image.py; do
    # Copy only this checked-out byte stream. Inspect the root-owned copy before use.
    expected=$(git -C "$here" show "HEAD:qualification/ballista-noble-loader/$file" | /usr/bin/sha256sum)
    sudo -n /usr/bin/install -m 0400 -- "$here/$file" "$stage/$file"
    actual=$(sudo -n /usr/bin/sha256sum "$stage/$file")
    test "${actual%% *}" = "${expected%% *}"
done
for file in manifest.json config.json layer.tar.gz; do
    sudo -n /usr/bin/install -m 0400 -- "$scratch/prep/$file" "$stage/$file"
done
if [[ ${#profile[@]} -eq 1 ]]; then
    sudo -n /usr/bin/install -d -m 0700 "$stage/oci/blobs/sha256"
    for file in index.json oci-layout \
        blobs/sha256/2140be0697550cece940bb3679675ceee34f44b5d750a6caee35f8ef904d31d1 \
        blobs/sha256/5eac2e738d557840f450c4662b32cfb47ba86eef236b2ddd828af5dc6b06c15e \
        blobs/sha256/868e4218ff63a5a736321218542056f650efd98c2e72e79eddebdd924f0a4b7c \
        blobs/sha256/245c91b0e5fdf53496508e0512203aedfb2d8e88a84e17c78745832cfec9fa71; do
        sudo -n /usr/bin/install -m 0400 -- "$scratch/oci/$file" "$stage/oci/$file"
    done
else
    sudo -n /usr/bin/install -m 0555 -- "$scratch/prep/axon-ballista-spike" "$stage/elf/axon-ballista-spike"
fi
unit="axon-noble-${stage##*.}.service"
owned=false
code=0
# Intentionally create the fixed JSON receipt as the runner, not root.
# shellcheck disable=SC2024
sudo -n /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/bin LC_ALL=C HOME=/nonexistent \
    /usr/bin/python3 -B "$stage/supervise.py" "$unit" "$head" "${profile[@]}" > "$report/smoke.json" || code=$?
if python3 -B - "$report/smoke.json" "$unit" "$head" <<'PY'
import json, sys
try:
    with open(sys.argv[1]) as f:
        x = json.load(f)
    assert x["unit"] == sys.argv[2] and x["head"] == sys.argv[3]
    assert x["teardown"] == "verified" or (x["teardown"] == "not_needed" and x["started"] is False)
except (OSError, ValueError, AssertionError, KeyError):
    sys.exit(1)
PY
then
    owned=true
fi
exit "$code"
