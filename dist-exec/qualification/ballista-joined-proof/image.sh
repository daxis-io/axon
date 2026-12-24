#!/usr/bin/env bash
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
guest=$(realpath "$1")
context=$(mktemp -d "${RUNNER_TEMP}/axon-guest-image.XXXXXXXX")
install -d -m 0777 "$context/root/scratch"
build_id=$(readelf -n "$guest" | awk '/Build ID:/ {print $3; exit}')
[[ "$build_id" =~ ^[[:xdigit:]]{40}$ ]]
debug_dir="$RUNNER_TEMP/axon-guest-debug"
mkdir -p "$debug_dir/.build-id/${build_id:0:2}"
objcopy --only-keep-debug "$guest" "$debug_dir/.build-id/${build_id:0:2}/${build_id:2}.debug"
install -m 0755 "$guest" "$context/root/axon-ballista-guest"
strip --strip-all "$context/root/axon-ballista-guest"
chmod 0555 "$context/root/axon-ballista-guest"
[[ "$(readelf -n "$context/root/axon-ballista-guest" | awk '/Build ID:/ {print $3; exit}')" == "$build_id" ]]
echo "AXON_GUEST_DEBUG_DIR=$debug_dir" >> "$GITHUB_ENV"
ldd "$guest" | tee "$context/ldd"
! grep -q 'not found' "$context/ldd"
awk '/=> \// {print $3} $1 ~ /^\// {print $1}' "$context/ldd" | sort -u | while read -r lib; do
  install -D -m 0555 "$(realpath "$lib")" "$context/root$lib"
done
cp "$(dirname "$0")/Dockerfile" "$context/Dockerfile"
docker build --network none --pull=false --tag axon-ballista-guest:joined-ci "$context"
docker image inspect axon-ballista-guest:joined-ci --format '{"image_bytes":{{.Size}},"user":{{json .Config.User}},"entrypoint":{{json .Config.Entrypoint}}}'
