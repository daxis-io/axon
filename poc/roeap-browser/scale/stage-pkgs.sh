#!/usr/bin/env bash
# Stage the three retained browser modules the campaign pins and verify their SHA-256.
#   $1  #165 head module dir: .proof/pkg-semantic from `poc/roeap-browser/build.sh --semantic`
#   $2  #165 c16c13b module dir: .proof/pkg-fixed from `poc/roeap-browser/build.sh --fixed`
#   $3  #148 module dir: apps/axon-web/src/wasm of an 8d52f15 checkout after `npm run build:wasm`
set -euo pipefail
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
dest="$root/.proof/scale/pkgs"
if [[ $# != 3 ]]; then
    echo "Usage: $0 PKG_SEMANTIC PKG_FIXED AXON_148_WASM_DIR" >&2
    exit 2
fi
mkdir -p "$dest"
stage() {
    local src=$1 name=$2 wasm=$3 sha=$4
    rm -rf "${dest:?}/$name"
    cp -cRp "$src" "$dest/$name" 2>/dev/null || cp -Rp "$src" "$dest/$name"
    echo "$sha  $dest/$name/$wasm" | shasum -a 256 -c -
}
stage "$1" r165-semantic proof_bg.wasm a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf
stage "$2" r165-nullmask proof_bg.wasm bdef7dd78e401e9feb99266d6b17ecf3539e29093b7138c8ebea6537e7ae7f29
stage "$3" p148 axon_web_wasm_bg.wasm eb40765c8373d5088515f913a3d9e7299cc3878c4fcf0d02a9e69c6f3106c4e5
