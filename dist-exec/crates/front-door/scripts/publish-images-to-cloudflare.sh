#!/usr/bin/env bash
# Copies the two dist-exec images BY DIGEST from GHCR (built by
# .github/workflows/dist-exec-images.yml) to Cloudflare's managed registry, verifies the copied
# digests and writes a receipt the hosted wrangler config is filled from:
#
#   ghcr.io/daxis-io/axon-<name>@<digest>  ──crane copy──▶  registry.cloudflare.com/<account>/axon-<name>:<tag>
#
# `crane copy` is daemonless and streams blobs registry to registry (almost no local disk). GHCR
# pulls authenticate with `gh auth token`; Cloudflare with a short-lived password from
# `wrangler containers registries credentials registry.cloudflare.com --push --pull
# --expiration-minutes 15 --json` (the OAuth login; no long-lived token), passed through stdin:
# push to copy, pull to read the copied digest back. Registry logins live in a private temporary
# DOCKER_CONFIG removed at exit. The account id is masked in everything printed, crane's own
# stderr included, and passwords are never echoed.
#
# HOSTED: refuses unless every guard is present: --allow-hosted, an explicit --spend-cap-usd
# (positive, no default), --stop-owner (free text), --bucket-allowlist (the buckets the images
# will be bound to: recorded in the receipt) and CLOUDFLARE_ACCOUNT_ID in the environment.
# --dry-run checks the guard and prints the plan without touching any registry. Not run in PR 7.
# AXON_WRANGLER overrides the pinned wrangler (tests use a stub).
#
# Usage: publish-images-to-cloudflare.sh --allow-hosted --spend-cap-usd 50 --stop-owner "NAME" \
#          --bucket-allowlist axon-dist-bench-fixtures,axon-dist-bench-exchange,axon-dist-bench-control \
#          --commit <40-hex sha> [--tag TAG] [--receipt PATH] [--dry-run]
set -euo pipefail
set +x

allow=0 cap= owner= commit= tag= receipt= dry=0 buckets=
while [[ $# -gt 0 ]]; do
    case "$1" in
        --allow-hosted) allow=1; shift ;;
        --spend-cap-usd) cap=${2-}; shift 2 || shift ;;
        --stop-owner) owner=${2-}; shift 2 || shift ;;
        --commit) commit=${2-}; shift 2 || shift ;;
        --tag) tag=${2-}; shift 2 || shift ;;
        --receipt) receipt=${2-}; shift 2 || shift ;;
        --bucket-allowlist) buckets=${2-}; shift 2 || shift ;;
        --dry-run) dry=1; shift ;;
        *) echo "refusing: unknown argument $1" >&2; exit 2 ;;
    esac
done

mask() {
    local v=$1
    if [[ ${#v} -le 8 ]]; then printf '<%s chars>' "${#v}"; else printf '%s…<%s chars>' "${v:0:4}" "${#v}"; fi
}

# The hosted guard: every missing piece is listed, nothing is contacted before it passes.
missing=()
[[ $allow == 1 ]] || missing+=("the explicit --allow-hosted flag")
if ! python3 -c 'import math,sys; v=float(sys.argv[1]); sys.exit(0 if math.isfinite(v) and v > 0 else 1)' "${cap:-x}" 2>/dev/null; then
    missing+=("an explicit positive spend cap in USD (--spend-cap-usd; no default)")
fi
trimmed_owner=$(printf '%s' "$owner" | tr -d '[:cntrl:]' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
if [[ -z "$trimmed_owner" || ${#trimmed_owner} -gt 128 ]]; then
    missing+=("a named stop owner (--stop-owner)")
fi
account=${CLOUDFLARE_ACCOUNT_ID:-}
if [[ ! "$account" =~ ^[0-9a-f]{32}$ ]]; then
    missing+=("the account id in CLOUDFLARE_ACCOUNT_ID (from the environment, 32 hex)")
fi
if [[ ! "$buckets" =~ ^[a-z0-9][a-z0-9-]{1,62}(,[a-z0-9][a-z0-9-]{1,62})*$ ]]; then
    missing+=("a bucket allowlist (--bucket-allowlist a,b: the buckets the images are bound to)")
fi
if [[ ! "$commit" =~ ^[0-9a-f]{40}$ ]]; then
    missing+=("the image commit (--commit, the 40-hex SHA the workflow built)")
fi
if [[ ${#missing[@]} -gt 0 ]]; then
    echo "refusing: publishing images to Cloudflare is a hosted operation; missing:" >&2
    for m in "${missing[@]}"; do echo "  - $m" >&2; done
    exit 2
fi

tag=${tag:-q-${commit:0:12}-$(date -u +%Y%m%dT%H%M%SZ)}
if [[ ! "$tag" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]]; then
    echo "refusing: --tag must be a valid image tag" >&2
    exit 2
fi
root=$(cd "$(dirname "$0")/../../.." && pwd)
receipt=${receipt:-$root/docs/qualification/image-receipt-$tag.json}
images=(axon-native-executor axon-front-door)
masked=$(mask "$account")
echo "hosted guard passed: account=$masked spend_cap_usd=$cap stop_owner=$trimmed_owner buckets=$buckets commit=$commit tag=$tag"
for name in "${images[@]}"; do
    echo "plan: ghcr.io/daxis-io/$name:$commit (by digest) -> registry.cloudflare.com/<ACCOUNT_ID>/$name:$tag"
done
if [[ $dry == 1 ]]; then
    echo "dry run: no registry contacted"
    exit 0
fi

for tool in crane gh python3; do
    command -v "$tool" >/dev/null || { echo "refusing: $tool is required on PATH" >&2; exit 3; }
done
wrangler=${AXON_WRANGLER:-$root/crates/scan-leaf-worker/node_modules/.bin/wrangler}
[[ -x "$wrangler" ]] || { echo "refusing: run npm ci in crates/scan-leaf-worker (pinned wrangler)" >&2; exit 3; }

# Every crane call: its stderr (errors name the destination) with the account id masked.
mcrane() {
    local rc=0
    crane "$@" 2> >(sed "s/$account/<ACCOUNT_ID>/g" >&2) || rc=$?
    return $rc
}

DOCKER_CONFIG=$(mktemp -d)
export DOCKER_CONFIG
chmod 700 "$DOCKER_CONFIG"
cleanup() { rm -rf "$DOCKER_CONFIG"; }
trap cleanup EXIT

# GHCR pull: the gh login's token, through stdin.
gh_user=$(gh api user --jq .login)
gh auth token | mcrane auth login ghcr.io -u "$gh_user" --password-stdin >/dev/null
# Cloudflare: a 15-minute push AND pull credential from the OAuth login (push to copy, pull to
# verify the copied digest), through stdin.
creds=$("$wrangler" containers registries credentials registry.cloudflare.com --push --pull --expiration-minutes 15 --json 2> >(sed "s/$account/<ACCOUNT_ID>/g" >&2))
cf_user=$(printf '%s' "$creds" | python3 -c 'import json,sys; print(json.load(sys.stdin)["username"])')
printf '%s' "$creds" | python3 -c 'import json,sys; sys.stdout.write(json.load(sys.stdin)["password"])' |
    mcrane auth login registry.cloudflare.com -u "$cf_user" --password-stdin >/dev/null
unset creds

entries=()
for name in "${images[@]}"; do
    source_ref="ghcr.io/daxis-io/$name:$commit"
    digest=$(mcrane digest "$source_ref")
    [[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "error: $source_ref has no digest" >&2; exit 1; }
    platform=$(mcrane config "$source_ref@$digest" | python3 -c 'import json,sys; c=json.load(sys.stdin); print(c["os"] + "/" + c["architecture"])')
    [[ "$platform" == linux/amd64 ]] || { echo "error: $name is $platform, not linux/amd64" >&2; exit 1; }
    destination="registry.cloudflare.com/$account/$name:$tag"
    mcrane copy "ghcr.io/daxis-io/$name@$digest" "$destination" 2>&1 | sed "s/$account/<ACCOUNT_ID>/g"
    copied=$(mcrane digest "$destination")
    if [[ "$copied" != "$digest" ]]; then
        echo "error: $name copied as $copied, expected $digest" >&2
        exit 1
    fi
    echo "verified: $name $digest -> registry.cloudflare.com/<ACCOUNT_ID>/$name:$tag"
    entries+=("{\"name\":\"$name\",\"source\":\"ghcr.io/daxis-io/$name@$digest\",\"image\":\"registry.cloudflare.com/<ACCOUNT_ID>/$name:$tag\",\"digest\":\"$digest\",\"platform\":\"$platform\"}")
done
mkdir -p "$(dirname "$receipt")"
python3 - "$receipt" "$commit" "$tag" "$masked" "$cap" "$trimmed_owner" "$buckets" "${entries[@]}" <<'PY'
import datetime, json, sys
path, commit, tag, account, cap, owner, buckets, *entries = sys.argv[1:]
receipt = {
    "schema": "axon-image-receipt-v1",
    "created_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "commit": commit,
    "tag": tag,
    "account": account,
    "spend_cap_usd": float(cap),
    "stop_owner": owner,
    "bucket_allowlist": buckets.split(","),
    "images": [json.loads(e) for e in entries],
    "wrangler_config": "replace each [[containers]].image with its `image`; <ACCOUNT_ID> is CLOUDFLARE_ACCOUNT_ID",
}
with open(path, "w") as f:
    json.dump(receipt, f, indent=2)
    f.write("\n")
print(f"receipt: {path}")
PY
