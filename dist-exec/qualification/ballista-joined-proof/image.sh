#!/usr/bin/env bash
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
guest=$(realpath "$1")
context=$(mktemp -d "${RUNNER_TEMP}/axon-guest-image.XXXXXXXX")
install -d -m 0777 "$context/root/scratch"
build_id=$(readelf -n "$guest" | awk '/Build ID:/ {print $3; exit}')
[[ "$build_id" =~ ^[[:xdigit:]]{40}$ ]]
install -m 0755 "$guest" "$context/root/axon-ballista-guest"
strip --strip-all "$context/root/axon-ballista-guest"
chmod 0555 "$context/root/axon-ballista-guest"
[[ "$(readelf -n "$context/root/axon-ballista-guest" | awk '/Build ID:/ {print $3; exit}')" == "$build_id" ]]
# An index lets the debugger arm before the guest's own request limits expire.
symbols="$RUNNER_TEMP/axon-guest-symbols"
cp "$guest" "$symbols"
gdb-add-index "$symbols"
readelf -S "$symbols" | grep -q '\.gdb_index'
echo "AXON_GUEST_SYMBOLS=$symbols" >> "$GITHUB_ENV"
ldd "$guest" | tee "$context/ldd"
! grep -q 'not found' "$context/ldd"
awk '/=> \// {print $3} $1 ~ /^\// {print $1}' "$context/ldd" | sort -u | while read -r lib; do
  install -D -m 0555 "$(realpath "$lib")" "$context/root$lib"
done
cp "$(dirname "$0")/Dockerfile" "$context/Dockerfile"
docker build --network none --pull=false --tag axon-ballista-guest:joined-ci "$context"
docker image inspect axon-ballista-guest:joined-ci --format '{"image_bytes":{{.Size}},"user":{{json .Config.User}},"entrypoint":{{json .Config.Entrypoint}}}'
