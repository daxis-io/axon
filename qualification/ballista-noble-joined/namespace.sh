#!/bin/bash
set -euo pipefail
umask 077
stage=$1 assets=$2 report=$3 head=$4 uid=$5 gid=$6 unit=$7 width=$8
root=$stage/root
/usr/bin/mount --make-rprivate /
/usr/sbin/ip link set lo up
test "$(/usr/sbin/ip -o link show | wc -l)" -eq 1
test -z "$(/usr/sbin/ip route show default; /usr/sbin/ip -6 route show default)"
printf '%s\n' loopback_only_no_default_routes
/usr/bin/mount --bind "$root" "$root"
/usr/bin/mount -t proc -o ro,nosuid,nodev,noexec proc "$root/proc"
/usr/bin/mount -t tmpfs -o size=64m,mode=1777,nosuid,nodev,noexec tmpfs "$root/tmp"
/usr/bin/mount -t tmpfs -o "size=64m,mode=0750,uid=0,gid=$gid,nosuid,nodev,noexec" tmpfs "$stage/work"
/usr/bin/install -d -m 0700 -o "$uid" -g "$gid" "$stage/work/sidecar-tmp"
export TMPDIR="$stage/work/sidecar-tmp"
/usr/bin/mount --bind "$stage/input" "$root/mnt"
/usr/bin/mount -o remount,bind,ro,nosuid,nodev,noexec "$root/mnt"
/usr/bin/mount -o remount,bind,ro,nosuid,nodev "$root"
for target in "$root" "$root/mnt" "$root/proc"; do
    [[ ",$(findmnt -n -o VFS-OPTIONS --mountpoint "$target")," == *,ro,* ]]
done
printf '%s\n' immutable_native_root
rc=0
/usr/bin/timeout --kill-after=12s 65s /usr/bin/python3 -B "$stage/src/qualification/ballista-noble-joined/guest.py" "$stage" "$assets" "$report" "$head" "$uid" "$gid" "$unit" "$width" || rc=$?
if ! listeners=$(/usr/bin/ss -H -lntu); then
    printf '%s\n' listener_probe_failed
    exit 1
fi
if [[ -n "$listeners" ]]; then
    printf '%s\n' listeners_remain
    exit 1
fi
printf '%s\n' no_remaining_tcp_or_udp_listeners
exit "$rc"
