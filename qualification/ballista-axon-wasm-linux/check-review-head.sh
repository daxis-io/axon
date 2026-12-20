#!/bin/bash
set -euo pipefail
expected=$1
label=$2
here=$(cd -- "$(dirname -- "$0")" && pwd)
# Actions string equality is case-insensitive; check literal bytes as well.
if [[ ! $expected =~ ^[a-f0-9]{40}$ ]] || [[ $label != "baw-$expected" ]]; then
    printf '%s\n' 'Label does not match the full proposed review head' >&2
    exit 1
fi
actual=$(git -C "$here" rev-parse HEAD)
if [[ $actual != "$expected" ]]; then
    printf '%s\n' 'Checkout does not match the reviewed head' >&2
    exit 1
fi
printf '%s\n' "$actual"
