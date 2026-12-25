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

# The proof runs without arguments. The restart demonstration runs separately, by name.
if (($# == 0)); then
  set -- measure retry publish compute scan launch deadline refused normal network contact
fi
# Three groups at a time leave the guests enough CPU to bind within five seconds.
printf '%s\n' "$@" | xargs -P 3 -I '{}' bash -c 'run_group "$1" || exit 1' _ '{}'
