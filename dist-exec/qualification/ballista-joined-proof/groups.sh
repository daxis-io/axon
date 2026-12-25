#!/usr/bin/env bash
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
export here
here=$(cd "$(dirname "$0")" && pwd)

run_group() {
  local log="$RUNNER_TEMP/axon-joined-$1.log" status=0
  timeout --kill-after=30s 30m node "$here/run.mjs" "$1" > "$log" 2>&1 || status=1
  grep -Fxq "group complete: $1" "$log" || status=1
  (
    flock 9
    echo "::group::$1, status $status"
    cat "$log"
    echo "::endgroup::"
    echo "group result: $1 $([[ $status == 0 ]] && echo pass || echo FAIL)"
  ) 9> "$RUNNER_TEMP/axon-joined-print.lock"
  return "$status"
}
export -f run_group

# Three groups at a time leave the guests enough CPU to bind within five seconds.
if (($#)); then
  run_group "$1"
  exit
fi
status=0
node "$here/inventory.mjs" list | xargs -P 3 -I '{}' bash -c 'run_group "$1" || exit 1' _ '{}' || status=1
node "$here/inventory.mjs" compare || status=1
exit "$status"
