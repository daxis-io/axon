#!/bin/bash
set -euo pipefail
root=$1
input=$2
guest=$(/usr/bin/cat "$3")
expected=$(/usr/bin/cat "$4")
probe=$5
shift 5
/usr/bin/python3 -B "$probe" --namespace-probe "$1"
/usr/bin/mount --make-rprivate /
/usr/bin/mount --bind "$root" "$root"
profile=image
if [[ $input != - ]]; then
    profile=bare
    /usr/bin/mount --bind "$input" "$root/mnt"
    /usr/bin/mount -o remount,bind,ro,nosuid,nodev "$root/mnt"
fi
/usr/bin/mount -t proc -o ro,nosuid,nodev,noexec proc "$root/proc"
/usr/bin/mount -o remount,bind,ro,nosuid,nodev "$root"
cd "$root"
/usr/sbin/pivot_root . .
/usr/bin/umount -l .
cd /
exec /usr/bin/setpriv --reuid 65532 --regid 65532 --clear-groups --bounding-set=-all \
    --inh-caps=-all --ambient-caps=-all --no-new-privs /usr/bin/env -i \
    PATH=/usr/bin:/bin LC_ALL=C TZ=UTC HOME=/nonexistent /bin/bash -Eeuo pipefail -c "$guest" guest "$expected" "$@" "$profile"
