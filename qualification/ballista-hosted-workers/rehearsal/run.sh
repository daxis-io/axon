#!/usr/bin/env bash
set -euo pipefail
umask 077

# Inventory cleanup is scoped to this disposable GitHub runner.
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
if compgen -e | awk '/^(CLOUDFLARE_|AWS_)/ { found=1 } END { exit !found }'; then
  echo "Cloud credential environment variable prefix present"
  exit 1
fi
export DOCKER_HOST=unix:///var/run/docker.sock
unset DOCKER_CONTEXT WRANGLER_DOCKER_HOST
export WRANGLER_SEND_METRICS=false CI=true
export BUILDX_BUILDER=default

work=$RUNNER_TEMP/ballista-rehearsal
mkdir -p "$work" "$work/receipts"
export XDG_CONFIG_HOME="$work/config" XDG_CACHE_HOME="$work/cache" WRANGLER_LOG_PATH="$work/wrangler-logs"
export DOCKER_CONFIG="$work/docker" WRANGLER_CACHE_DIR="$work/wrangler-cache"

inventory() { docker "$1" ls -aq --no-trunc | sort -u; }
volumes() { docker volume ls -q | sort -u; }
listeners() { ss -H -ltn 'sport = :18787'; }
inventory container > "$work/containers.before"
inventory image > "$work/images.before"
volumes > "$work/volumes.before"
[[ -z $(listeners) ]]
pid=
witness=0

cleanup() {
  local status=$? failed=0 id
  trap - EXIT
  set +e
  if [[ -n $pid ]]; then
    kill -TERM -- "-$pid" 2>/dev/null
    for _ in {1..40}; do
      kill -0 -- "-$pid" 2>/dev/null || break
      sleep 0.25
    done
    if kill -0 -- "-$pid" 2>/dev/null; then
      kill -KILL -- "-$pid" 2>/dev/null
      failed=1
    fi
    wait "$pid" 2>/dev/null
  fi
  inventory container > "$work/containers.after" || failed=1
  while read -r id; do
    docker rm -f -v "$id" >> "$work/cleanup.log" 2>&1 || failed=1
  done < <(comm -13 "$work/containers.before" "$work/containers.after")
  volumes > "$work/volumes.after" || failed=1
  while read -r id; do
    docker volume rm "$id" >> "$work/cleanup.log" 2>&1 || failed=1
  done < <(comm -13 "$work/volumes.before" "$work/volumes.after")
  inventory image > "$work/images.after" || failed=1
  while read -r id; do
    docker image rm -f "$id" >> "$work/cleanup.log" 2>&1 || failed=1
  done < <(comm -13 "$work/images.before" "$work/images.after")
  diff -q "$work/containers.before" <(inventory container) || failed=1
  diff -q "$work/volumes.before" <(volumes) || failed=1
  diff -q "$work/images.before" <(inventory image) || failed=1
  [[ -z $(listeners) ]] || failed=1
  if [[ $witness == 1 ]]; then
    sudo ip address del 198.18.0.1/32 dev lo || failed=1
  fi
  # Never publish raw logs. Inspect them, then print only a scrubbed bounded tail on failure.
  python3 rehearsal/scrub.py "$work" "$status" || failed=1
  printf '{"test":"runner_cleanup","result":"%s","suiteExit":%d}\n' \
    "$([[ $failed == 0 ]] && echo pass || echo fail)" "$status" | tee -a "$work/receipts/suite.jsonl"
  if [[ $failed != 0 ]]; then exit 1; fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Keep the local base image and the Wrangler aliases in Docker's default image store.
docker load -i "$RUNNER_TEMP/ballista-image/image.tar"
python3 rehearsal/config.py "$work"
cc -static -O2 -Wall -Wextra -Werror rehearsal/probe.c -o "$work/late/probe"
chmod 755 "$work/late/probe"
# Outside Docker bridge IPAM. The endpoint exists only on this runner.
sudo ip address add 198.18.0.1/32 dev lo
witness=1
setsid node_modules/.bin/wrangler dev --local --ip 127.0.0.1 --port 18787 \
  --config "$work/door/wrangler.json" --config "$work/leaf/wrangler.json" --config "$work/stop/wrangler.json" \
  --persist-to "$work/state" > "$work/dev.log" 2>&1 &
pid=$!
timeout 12m node rehearsal/run.mjs "$work" | tee "$work/receipts/suite.jsonl"
