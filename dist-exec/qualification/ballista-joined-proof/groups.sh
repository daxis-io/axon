#!/usr/bin/env bash
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
here=$(cd "$(dirname "$0")" && pwd)
groups=(normal network measure deadline launch scan publish compute retry)
pids=()
failed=0
for group in "${groups[@]}"; do
  node "$here/run.mjs" "$group" > "$RUNNER_TEMP/axon-joined-$group.log" 2>&1 &
  pids+=("$!")
done
for i in "${!groups[@]}"; do
  group=${groups[i]}
  if ! wait "${pids[i]}"; then failed=1; fi
  cat "$RUNNER_TEMP/axon-joined-$group.log"
  if ! grep -Fxq "group complete: $group" "$RUNNER_TEMP/axon-joined-$group.log"; then failed=1; fi
done
exit "$failed"
