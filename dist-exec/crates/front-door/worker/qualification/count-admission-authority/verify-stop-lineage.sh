#!/usr/bin/env bash
set -euo pipefail

receipts=$1
event_base=$2
reviewed_305=$3
reviewed_307_source=$4
reviewed_302=c4129a9d1baa15ce9716592e4a5ad3de6139f36d
live_upstream=a7f4315035af330a4e9a038928b326dd13f9854b
live_305=e4a866b7ddf85e98bc65bb019294f3437424d2f4
base=${event_base:-$live_305}

cd "$(git rev-parse --show-toplevel)"
if [[ "$base" != "$live_305" ]]; then
  printf 'STOP base moved: expected %s, got %s\n' "$live_305" "$base" >&2
  exit 1
fi

# The archived proofs retain their original identities after the restack.
for reviewed in "$reviewed_305" "$reviewed_307_source"; do
  if ! git cat-file -e "$reviewed^{commit}" 2>/dev/null; then
    git fetch --no-tags origin "$reviewed" >&2
  fi
done
git merge-base --is-ancestor "$reviewed_302" "$reviewed_305"
git merge-base --is-ancestor "$reviewed_305" "$reviewed_307_source"
git merge-base --is-ancestor "$reviewed_302" "$live_upstream"
git merge-base --is-ancestor "$live_upstream" "$base"
git merge-base --is-ancestor "$base" HEAD

verify_delta() {
  local name=$1 reviewed_base=$2 reviewed_head=$3 live_base=$4 live_head=$5
  shift 5
  local receipt="$receipts/$name"
  git diff --raw --no-abbrev --no-renames "$reviewed_base" "$reviewed_head" -- . "$@" > "$receipt-reviewed.tsv"
  git diff --raw --no-abbrev --no-renames "$live_base" "$live_head" -- . "$@" > "$receipt-live.tsv"
  diff -u "$receipt-reviewed.tsv" "$receipt-live.tsv" >&2
}

# The workflows and CI verifiers require independent review of their exact diff.
# Compare reviewed product deltas under that gate definition, with inherited main recorded separately.
git diff --raw --no-abbrev --no-renames "$reviewed_302" "$live_upstream" > "$receipts/inherited-context.tsv"
git diff --raw --no-abbrev --no-renames "$live_upstream" "$base" -- .github/workflows > "$receipts/parent-ci.tsv"
admission=':(exclude).github/workflows/count-receiver-admission.yml'
verify_delta pr305 "$reviewed_302" "$reviewed_305" "$live_upstream" "$base" "$admission" \
  ':(exclude).github/workflows/count-exchange-reducer.yml'
verify_delta pr307 "$reviewed_305" "$reviewed_307_source" "$base" HEAD "$admission" \
  ':(exclude).github/workflows/count-stop-settlement.yml' \
  ':(exclude)dist-exec/crates/front-door/worker/qualification/count-admission-authority/verify-stop-lineage.sh' \
  ':(exclude)dist-exec/crates/front-door/worker/qualification/count-admission-authority/verify-stop-coverage.mjs'

printf 'reviewed_302\t%s\nreviewed_305\t%s\nreviewed_307_source\t%s\nlive_upstream\t%s\nlive_base\t%s\nlive_base_tree\t%s\n' \
  "$reviewed_302" "$reviewed_305" "$reviewed_307_source" "$live_upstream" "$base" \
  "$(git rev-parse "$base^{tree}")" > "$receipts/stop-lineage.tsv"
printf '%s\n' "$base"
