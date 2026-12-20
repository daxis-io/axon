#!/bin/bash
# Only runs after pivot and credential drop. Emit fixed markers, never raw loader output.
set -euo pipefail
expected=$1
host_net=$2
host_mnt=$3
host_pid=$4
elf_sha=$5
profile=$6
case "$profile" in
  bare) elf=/mnt/axon-ballista-spike ;;
  image) elf=/opt/axon/bin/axon-ballista-spike ;;
  *) exit 71 ;;
esac
phase=isolation
trap 'printf "failed_%s\n" "$phase"' ERR
test "$(/usr/bin/id -u)" = 65532
test "$(/usr/bin/id -g)" = 65532
test "$(/usr/bin/id -G)" = 65532
# Use a separate observer, not a glob in the process being observed.
# A bash -c target has no file-backed script FD. Extra inherited FDs are never exempt.

# Expand target and descriptor paths only in the independent observer.
# shellcheck disable=SC2016
readonly fd_probe='
target=$1
dir=$2
[[ "$target" =~ ^[1-9][0-9]*$ && "$target" != "$$" && -d "$dir" ]] || exit 72
shopt -s nullglob
fds=("$dir/"*)
[[ -L "$dir/0" && -L "$dir/1" && -L "$dir/2" ]] || exit 72
[[ ${#fds[@]} == 3 ]] || exit 73
'
/bin/bash -c "$fd_probe" fd-observer "$$" "/proc/$$/fd"
# A real target with fd 7 duplicated from stdin must fail for that exact reason.
# Keep the target alive while its observer runs; do not tail-exec the observer.
extra_rc=0
/bin/bash -c '
  exec 7<&0 || exit 74
  [[ -L "/proc/$$/fd/7" ]] || exit 74
  status=0
  /bin/bash -c "$1" fd-observer "$$" "/proc/$$/fd" || status=$?
  exit "$status"
' fd-control "$fd_probe" || extra_rc=$?
test "$extra_rc" = 73
printf '%s\n' fd_controls_pass
test "$(/usr/bin/readlink /proc/self/ns/net)" != "$host_net"
test "$(/usr/bin/readlink /proc/self/ns/mnt)" != "$host_mnt"
test "$(/usr/bin/readlink /proc/self/ns/pid)" != "$host_pid"
/usr/bin/awk '
$1=="CapEff:" || $1=="CapPrm:" || $1=="CapBnd:" || $1=="CapInh:" || $1=="CapAmb:" {
  n++; if ($2 !~ /^0+$/) bad=1
}
$1=="NoNewPrivs:" { np=($2==1) }
$1=="Seccomp:" { sc=($2==2) }
END { exit !(n==5 && np && sc && !bad) }' /proc/self/status
/usr/bin/awk -v profile="$profile" '
$5=="/" { root=($6 ~ /(^|,)ro(,|$)/ && $6 ~ /(^|,)nosuid(,|$)/ && $6 ~ /(^|,)nodev(,|$)/) }
$5=="/mnt" { seen_input=1; input=($6 ~ /(^|,)ro(,|$)/ && $6 ~ /(^|,)nosuid(,|$)/ && $6 ~ /(^|,)nodev(,|$)/) }
$5=="/proc" { proc=($6 ~ /(^|,)ro(,|$)/ && $(NF-2)=="proc") }
$5!="/" && $5!="/mnt" && $5!="/proc" { bad=1 }
END { exit !(root && proc && !bad && (profile=="bare" ? input : !seen_input)) }' /proc/self/mountinfo
network_empty() {
  /usr/bin/awk 'NR>2 { sub(/^[ \t]+/,"",$0); if ($0 !~ /^lo:/) exit 1 }' /proc/net/dev
  /usr/bin/awk 'FNR>1 { exit 1 }' /proc/net/route /proc/net/tcp /proc/net/udp
  for fn in /proc/net/tcp6 /proc/net/udp6; do
    if [[ -e $fn ]]; then /usr/bin/awk 'FNR>1 { exit 1 }' "$fn"; fi
  done
}
network_empty
# Do not depend on /dev/fd or use any host descriptor as an input path.
digest=$(/usr/bin/sha256sum "$elf")
test "${digest%% *}" = "$elf_sha"
printf '%s\n' isolation_pass
phase=loader
loaded=$(/usr/bin/timeout -k 1s 15s /lib64/ld-linux-x86-64.so.2 --list "$elf")
loader_list_ok() {
  /usr/bin/awk '
function address(col) { return col ~ /^[(]0x[0-9a-f]+[)]$/ }
$1=="linux-vdso.so.1" && NF==2 && address($2) { vd++; next }
$2=="=>" && NF==4 && address($4) &&
    ($3=="/lib/x86_64-linux-gnu/" $1 || $3=="/usr/lib/x86_64-linux-gnu/" $1) {
  if ($1=="libc.so.6") c++
  else if ($1=="libm.so.6") m++
  else if ($1=="libgcc_s.so.1") gcc++
  else bad=1
  next
}
$1=="/lib64/ld-linux-x86-64.so.2" {
  if ((NF==2 && address($2)) || (NF==4 && address($4) && $2=="=>" &&
      ($3=="/lib64/ld-linux-x86-64.so.2" || $3=="/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2" ||
       $3=="/usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2"))) ld++
  else bad=1
  next
}
{ bad=1 }
END { exit !(c==1 && m==1 && gcc==1 && ld==1 && vd<=1 && !bad) }'
}
printf '%s\n' "$loaded" | loader_list_ok
printf '%s\n' loader_pass
phase=self_check
result=$(/usr/bin/timeout -k 1s 30s "$elf" self-check)
test "$result" = "$expected"
printf '%s\n' self_check_pass
phase=final_network
network_empty
printf '%s\n' final_network_pass
