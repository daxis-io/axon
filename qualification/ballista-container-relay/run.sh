#!/usr/bin/env bash
set -euo pipefail
umask 077

# Inventory-based cleanup is scoped to the dedicated disposable job VM.
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
if compgen -e | awk '/^(CLOUDFLARE_|AWS_)/ { found=1 } END { exit !found }'; then
  echo "Cloud credential environment variable prefix present"
  exit 1
fi
export DOCKER_HOST=unix:///var/run/docker.sock
unset DOCKER_CONTEXT WRANGLER_DOCKER_HOST
export WRANGLER_SEND_METRICS=false CI=true
[[ ! -e .wrangler && ! -e node_modules ]]
work=$(mktemp -d)
receipts=${RUNNER_TEMP:?}/ballista-relay-receipts
mkdir "$receipts"
export XDG_CONFIG_HOME="$work/config" XDG_CACHE_HOME="$work/cache" WRANGLER_LOG_PATH="$work/wrangler-logs"
export DOCKER_CONFIG="$work/docker" WRANGLER_CACHE_DIR="$work/wrangler-cache"
export BUILDX_BUILDER="relay-${GITHUB_RUN_ID:?}-${GITHUB_RUN_ATTEMPT:?}"

containers() { docker ps -aq --no-trunc | sort -u; }
images() { docker image ls -aq --no-trunc | sort -u; }
free_kib() { df -Pk / | awk 'NR == 2 {print $4}'; }
listeners() { ss -H -ltn 'sport = :18787' | cut -c1-200; }

containers > "$work/containers.before"
images > "$work/images.before"
[[ -z $(listeners) ]]
baseline=$(free_kib)
pid=
builder=0
cleanup() {
  local status=$? failed=0 id used
  trap - EXIT
  set +e
  used=$((baseline - $(free_kib)))
  printf '{"test":"disk","netKiB":%d}\n' "$used" | tee "$receipts/disk.json"
  (( used < 3 * 1000 * 1000 * 1000 / 1024 )) || failed=1
  if [[ -n $pid ]]; then
    kill -TERM -- "-$pid" 2>/dev/null
    for _ in {1..30}; do
      kill -0 -- "-$pid" 2>/dev/null || break
      sleep 0.2
    done
    if kill -0 -- "-$pid" 2>/dev/null; then
      kill -KILL -- "-$pid" 2>/dev/null
      sleep 1
    fi
    wait "$pid" 2>/dev/null
    if ps -eo pgid=,stat= | awk -v group="$pid" '$1 == group && $2 !~ /^Z/ {found=1} END {exit !found}'; then
      failed=1
    fi
  fi
  if [[ $builder == 1 ]]; then
    docker buildx rm "$BUILDX_BUILDER" >> "$work/cleanup.log" 2>&1 || failed=1
  fi
  containers > "$work/containers.after" || failed=1
  while read -r id; do
    docker rm -f -v "$id" >> "$work/cleanup.log" 2>&1 || failed=1
  done < <(comm -13 "$work/containers.before" "$work/containers.after")
  images > "$work/images.after" || failed=1
  while read -r id; do
    docker image rm "$id" >> "$work/cleanup.log" 2>&1 || failed=1
  done < <(comm -13 "$work/images.before" "$work/images.after")
  containers > "$work/containers.after" || failed=1
  images > "$work/images.after" || failed=1
  [[ -z $(comm -13 "$work/containers.before" "$work/containers.after") ]] || failed=1
  [[ -z $(comm -13 "$work/images.before" "$work/images.after") ]] || failed=1
  [[ -z $(listeners) ]] || failed=1
  if [[ -f $work/dev.log ]]; then
    LC_ALL=C cut -c1-384 "$work/dev.log" | tail -n 100 > "$receipts/dev-tail.txt"
    LC_ALL=C grep -F 'relay-hop ' "$work/dev.log" | cut -c1-384 | head -n 150 > "$receipts/hops.txt"
  fi
  if [[ $failed == 1 ]]; then
    tail -c 2048 "$work/cleanup.log" 2>/dev/null > "$receipts/cleanup-error.txt"
  fi
  rm -rf -- "$work" .wrangler node_modules || failed=1
  [[ ! -e $work && ! -e .wrangler && ! -e node_modules ]] || failed=1
  printf '{"test":"cleanup","status":%d,"suiteExit":%d}\n' "$failed" "$status" | tee "$receipts/cleanup.json"
  if [[ $failed != 0 ]]; then exit 1; fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

npm ci --cache "$work/npm" --no-audit --no-fund
npm run check
npm test
npm run format:check
docker buildx create --name "$BUILDX_BUILDER" --driver docker-container \
  --driver-opt image=moby/buildkit:v0.20.2 >/dev/null
builder=1

node --input-type=commonjs <<'EOF' | tee "$receipts/versions.json"
const { execFileSync } = require("node:child_process");
const version = (file, ...args) => execFileSync(file, args, { encoding: "utf8" }).trim();
const packages = ["wrangler", "miniflare", "workerd", "@grpc/grpc-js", "@grpc/proto-loader"];
console.log(JSON.stringify({
  test: "versions",
  node: process.version,
  npm: version("npm", "--version"),
  docker: version("docker", "version", "--format", "{{.Server.Version}}"),
  buildx: version("docker", "buildx", "version"),
  ...Object.fromEntries(packages.map((name) => [
    name, require(`./node_modules/${name}/package.json`).version,
  ])),
}));
EOF

setsid node_modules/.bin/wrangler dev --local --ip 127.0.0.1 --port 18787 \
  --persist-to "$work/state" > "$work/dev.log" 2>&1 &
pid=$!
timeout 19m node run.mjs "$work/dev.log" 2>&1 | tee "$receipts/suite.jsonl"
