#!/usr/bin/env bash
set -euo pipefail
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]]
export here
here=$(cd "$(dirname "$0")" && pwd)

run_group() {
  local log="$RUNNER_TEMP/axon-joined-$1-$2.log" status=0
  timeout --kill-after=30s 30m node "$here/run.mjs" "$1" "$2" > "$log" 2>&1 || status=1
  grep -Fxq "group complete: $1-$2" "$log" || status=1
  (
    flock 9
    echo "::group::$1 ($2), status $status"
    cat "$log"
    echo "::endgroup::"
    echo "group result: $1 $2 $([[ $status == 0 ]] && echo pass || echo FAIL)"
  ) 9> "$RUNNER_TEMP/axon-joined-print.lock"
  return "$status"
}
export -f run_group

# The no-restart mode is a control. It changes only Docker's restart policy,
# and cannot replace a failing run that keeps the policy workerd sets.
mode=$1
[[ $mode == workerd-policy || $mode == no-restart ]]
# Three groups at a time leave the guests enough CPU to bind within five seconds.
printf '%s\n' measure retry publish compute scan launch deadline refused normal network contact \
  | xargs -P 3 -I '{}' bash -c 'run_group "$1" "$2" || exit 1' _ '{}' "$mode"
