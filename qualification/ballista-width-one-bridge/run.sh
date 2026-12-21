#!/bin/bash
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd)
scratch=$1
head=$2
test "$(git -C "$here" rev-parse HEAD)" = "$head"
test -z "${PREP_ACTIONS_TOKEN+x}"
test "$(node -v)" = v25.4.0
test "$(sha256sum "$scratch/work/axon-ballista-spike" | cut -d' ' -f1)" = 881844a108b0148ce42f47b590462a7cd0676d73ea6deec5ff11a925945947fc
mkdir "$scratch/work/empty"
# Root runs only literal namespace setup and the final listener census.
# shellcheck disable=SC2016,SC2024
sudo -n /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C   /usr/bin/unshare --net --pid --fork --kill-child --mount-proc   /bin/bash -euo pipefail -c '
    ip link set lo up
    test "$(ip -o link show | wc -l)" -eq 1
    test -z "$(ip route show default; ip -6 route show default)"
    printf "%s\n" loopback_only_no_default_routes
    rc=0
    setpriv --reuid "$1" --regid "$2" --clear-groups --inh-caps=-all --ambient-caps=-all       --bounding-set=-all --no-new-privs env -i PATH="$3:/usr/bin:/bin" HOME="$4/work/empty"       TMPDIR="$4/work/empty" LANG=C LC_ALL=C TZ=UTC       /usr/bin/timeout --kill-after=12s 65s /usr/bin/python3 -B "$5/join.py" "$4/work" "$4/report" "$6" || rc=$?
    test -z "$(ss -H -lntu)"
    printf "%s\n" no_remaining_tcp_or_udp_listeners
    exit "$rc"
  ' _ "$(id -u)" "$(id -g)" "$(dirname "$(command -v node)")" "$scratch" "$here" "$head"   > "$scratch/report/namespace.txt"
