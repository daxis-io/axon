#!/usr/bin/env bash
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
guest=$(realpath "$1")
context=$(mktemp -d "${RUNNER_TEMP}/axon-guest-image.XXXXXXXX")
install -d -m 0777 "$context/root/scratch"
install -m 0555 "$guest" "$context/root/axon-ballista-guest"
ldd "$guest" | tee "$context/ldd"
! grep -q 'not found' "$context/ldd"
awk '/=> \// {print $3} $1 ~ /^\// {print $1}' "$context/ldd" | sort -u | while read -r lib; do
  install -D -m 0555 "$(realpath "$lib")" "$context/root$lib"
done
cp "$(dirname "$0")/Dockerfile" "$context/Dockerfile"
docker build --network none --pull=false --tag axon-ballista-guest:joined-ci "$context"
docker image inspect axon-ballista-guest:joined-ci --format '{"image_bytes":{{.Size}},"user":{{json .Config.User}},"entrypoint":{{json .Config.Entrypoint}}}'
