#!/usr/bin/env bash
# profile_zeroed FILE LEN: succeeds only when FILE exists, is a regular file of exactly LEN bytes, and
# every one of those bytes is zero. Each step is a separate command with its own status, and every
# step opens the file itself: a caller's shell redirection (which runs as the caller) is never used to
# read a file the caller may not be able to open. PRIV, when set, is a command prefix such as `sudo`
# applied to each step. Any failing step returns nonzero, so a failed read or comparison never passes.
# No byte of the file is printed.
profile_zeroed() {
  local file=$1 len=$2 size
  local -a prefix=()
  if [[ -n ${PRIV:-} ]]; then
    read -r -a prefix <<<"$PRIV"
  fi
  ${prefix[@]+"${prefix[@]}"} test -f "$file" || return 1
  # `wc -c` reads the size in the privileged process too; its first field is the byte count on both
  # GNU and BSD userlands, and a failing count fails the check.
  local listing
  listing=$(${prefix[@]+"${prefix[@]}"} wc -c "$file") || return 1
  read -r size _ <<<"$listing"
  [[ "$size" == "$len" ]] || return 1
  # cmp exits 0 only when the first LEN bytes equal LEN bytes of /dev/zero; it exits 1 on a difference
  # and 2 on any error, so only a true match passes.
  ${prefix[@]+"${prefix[@]}"} cmp -s -n "$len" "$file" /dev/zero
}

# The self-test exercises every failure path on ordinary files, without privilege: a zeroed file of the
# right length passes; a nonzero byte, a short or long file, a missing or non-regular path, and a failing
# privileged step each fail.
if [[ "${BASH_SOURCE[0]}" == "$0" && "${1:-}" == --self-test ]]; then
  set -uo pipefail
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  failures=0
  expect() { # NAME pass|fail COMMAND...
    local name=$1 want=$2 status=0
    shift 2
    "$@" || status=$?
    if { [[ $want == pass ]] && [[ $status -eq 0 ]]; } || { [[ $want == fail ]] && [[ $status -ne 0 ]]; }; then
      echo "ok: $name"
    else
      echo "FAIL: $name (wanted $want, status $status)"
      failures=$((failures + 1))
    fi
  }
  head -c 12 /dev/zero >"$work/zero12"
  head -c 11 /dev/zero >"$work/zero11"
  head -c 13 /dev/zero >"$work/zero13"
  { head -c 11 /dev/zero; printf 'x'; } >"$work/nonzero12"
  mkdir "$work/dir"
  expect "a zeroed file of the exact length passes" pass profile_zeroed "$work/zero12" 12
  expect "a single nonzero byte fails" fail profile_zeroed "$work/nonzero12" 12
  expect "a file shorter than the length fails" fail profile_zeroed "$work/zero11" 12
  expect "a file longer than the length fails" fail profile_zeroed "$work/zero13" 12
  expect "a missing file fails" fail profile_zeroed "$work/missing" 12
  expect "a directory is not the profile and fails" fail profile_zeroed "$work/dir" 12
  # Per-step failures through a wrapper prefix: the wrapper runs every step but the named one, which it
  # fails. Each must make the whole check fail, not pass on the steps that did succeed.
  for step in test wc cmp; do
    printf '%s\n' '#!/usr/bin/env bash' "if [[ \$1 == $step ]]; then exit 2; fi" 'exec "$@"' >"$work/fail-$step"
    chmod 0755 "$work/fail-$step"
    expect "a failing $step step never passes" fail env PRIV="$work/fail-$step" bash -c 'source "$1"; profile_zeroed "$2" 12' _ "${BASH_SOURCE[0]}" "$work/zero12"
  done
  if [[ $failures -ne 0 ]]; then
    echo "profile-zero-check self-test: $failures failure(s)"
    exit 1
  fi
  echo "profile-zero-check self-test: all cases behaved"
fi
