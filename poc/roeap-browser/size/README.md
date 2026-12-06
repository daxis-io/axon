# Shipping size of the registered Delta facade

The selected #165 registered facade transfers **5,196,403 bytes** at Brotli quality 11. The original speed-optimized proof measured 10,345,021 compressed bytes at the same quality. The #171 proof worker at `e27767fa` ran both packages. The deployed editor uses a separate runtime. [Original proof measurement](../qualification/README.md#identity-and-size)

**The 1,095,053 bytes of headroom apply only to this artifact and dependency graph.** The 6,291,456-byte gate passed for Kernel `ce6b798ab6de5e508a219f44e4a9a26b59a61f94`, delta-rs `fb524abf2c71227186560ea022fff78cc297c618`, DataFusion 54.0.0, semantic consumer Cargo.lock SHA-256 `66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3`, and decoded WASM SHA-256 `3999516180e56df7266ab00bf5664bf6d302357da923e229d63718ccd61141b3`. Any change to Kernel, delta-rs, DataFusion, the resolved graph or the toolchain requires a fresh Brotli q11 measurement and fresh registered-corpus and worker/S3 checks in all three browsers.

The proof matched the app's release `opt-level = "z"` and bindgen flags `--target web --typescript --remove-name-section`. It used rustc **1.91.1** and wasm-bindgen CLI **0.2.126**. Axon's app CI at the stack base pins rustc **1.95.0** and wasm-bindgen CLI **0.2.114**. [Release profile](../../../Cargo.toml) · [Bindgen invocation](../../../apps/axon-web/package.json) · [App CI toolchain](../../../.github/workflows/ci.yml)

| Same semantic facade | Raw WASM bytes | Brotli q11 bytes | Against 6,291,456 |
| --- | ---: | ---: | ---: |
| Retained #165 release | 123,235,921 | 10,345,021 | 4,053,565 over |
| Same cdylib, remove bindgen name section | 108,371,529 | 8,615,874 | 2,324,418 over |
| Same cdylib, remove names + Binaryen 129 `-Oz` | 85,102,126 | 8,757,654 | 2,466,198 over |
| **Rust `z`, remove names (production settings)** | **38,732,076** | **5,196,403** | **1,095,053 under** |
| Rust `z`, remove names + Binaryen 129 `-Oz` | 31,459,493 | 5,158,312 | 1,133,144 under |

Binaryen saved another 38,091 wire bytes on the size build and added 141,780 on the speed build. The selected package clears the gate before the Binaryen pass.

The selected package’s Brotli SHA-256 is `345022594a60fbd4e3d0b10705225589825f15981a591da6c9331969a0963411`. The changed closure export names require the matching JS glue in the archive. WASM and glue digests for every row are in the [size receipt](sizes.json).

## Browser results

Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 each reported 5,196,403 encoded and 38,732,076 decoded WASM body bytes on loopback during the 162 registered-corpus cases. The separate 57-observation worker/S3 run served the same decoded WASM uncompressed. In both runs each browser hashed and compiled the response and passed the module to the #171 worker. The registered facade opened the requested Delta version and returned core's `DeltaScan` provider. [Facade entry](../src/browser.rs) · [Wire and Arrow receipts](receipts.tar.gz)

| Gate on the production-profile artifact | Observed in each browser |
| --- | --- |
| #165 registered corpus | All 54 cases passed. The 31 positive reads matched the independent row and schema oracles and the #165 IPC digests. The 22 missing/corrupt controls and malformed V2 open rejection passed. |
| Checkpoint-tail version 6 | Rows `(1,value_1)` through `(4,value_4)`, IPC SHA-256 `30c48459e4ff0ba521b3648edc14b533d91299ed6c3fbb0d1f30279069e470fd`. The 1,596 data GETs across the positive corpus in all three browsers matched #165's HTTP 206 subranges, including offsets and lengths. |
| #171 fault handling and Arrow transfer | Six failed or cancelled reads returned zero IPC. Each reopened the partitioned table on the same worker and returned the four expected rows. Each of three wide reads transferred 5,627,208 bytes across four detached buffers with identical IPC. |
| Public S3 range-backed lookup | The pinned inventory and fetched log checksums matched. Four 206 responses read 56,238 bytes of a 10,242,424-byte Parquet file. PyArrow decoded `event_id = 20000000001`. The 520-byte IPC stream matched SHA-256 `04528381e14528c4b975002d843c311a105d70f7eceb82972e9572cc271ccf6a`. |

Both the retained release input and the semantic package kept their original digests after qualification. The proof used Axon base `e27767fafe4aeae92750d3351ab277a0aff54c5a` and fixture revision `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2`. The worker SHA-256 stayed `8a402f0edb38c30435b27b63eaa5040b0b76641592e9db48988189b9eb82551d`. The inherited #171 runner still rejects a replacement module when invoked with its default #165 digest. [Worker and expected rows](../qualification/runtime.py)

## Repeat the browser and size checks

Run from the Axon worktree root with Git (including fixture commit `8d52f15`), tar, jq, Python 3.11+, uv, Brotli CLI 1.2.0 and the three Playwright 1.57.0 browser binaries. uv resolves Playwright 1.57.0 and PyArrow 22.0.0 from the runner scripts. The candidate archive contains the exact compressed module and its matching bindgen JavaScript. Use a new scratch directory for each run. The public S3 case requires network access.

```sh
set -eu
S=poc/roeap-browser/size
P=poc/roeap-browser
mkdir -p .proof
OUT=$(mktemp -d "$PWD/.proof/size-replay.XXXXXX")
tar -xf "$S/candidate.tar.gz" -C "$OUT"
brotli -d "$OUT/pkg/proof_bg.wasm.br"
brotli -q 11 -c "$OUT/pkg/proof_bg.wasm" | cmp - "$OUT/pkg/proof_bg.wasm.br"
wc -c "$OUT/pkg/proof_bg.wasm" "$OUT/pkg/proof_bg.wasm.br"

if [ ! -d .proof/apps/axon-web/tests/fixtures ]; then
  git archive 8d52f15dfd303e1dec500afc5fd4d3cc29d414e2 apps/axon-web/tests/fixtures | tar -x -C .proof
fi
# Once per host if needed
uv run --python 3.11 --with playwright==1.57.0 playwright install chromium firefox webkit

uv run --python 3.11 "$P/qualify.py" --mode registered --pkg "$OUT/pkg" \
  --brotli "$OUT/pkg/proof_bg.wasm.br" --out "$OUT/corpus"
PIN=$(jq -r '.z.sha256' "$S/sizes.json")
uv run --python 3.11 "$P/qualification/runtime.py" --pkg "$OUT/pkg" \
  --expected-wasm-sha256 "$PIN" --hosted --out "$OUT/worker.jsonl"
python3 "$S/check.py" z "$OUT/corpus" --worker "$OUT/worker.jsonl" --pkg "$OUT/pkg"
```

All four transformed packages passed the same 162 registered cases and 57 worker/S3 observations per package. The receipt archive SHA-256 is `4e7a1a2743c228862801ecce75206147adf3724bc42d862278555b3b482a8535`. It can be checked offline with tar and Python 3.11+. The checker enforces the 6,291,456-byte cap for the selected `z` receipt and compares it with the observed encoded size. With `--pkg` it also checks the actual file size and hashes. The checker compares every successful selection's Arrow stream to the #165 receipt, checks the raw rows, versions, schemas and data GETs, and matches the #171 worker and S3 observations by browser and case.

```sh
S=poc/roeap-browser/size
OUT=$(mktemp -d)
tar -xf "$S/receipts.tar.gz" -C "$OUT"
for variant in stripped postlink z z-oz; do
  python3 "$S/check.py" "$variant" "$OUT/$variant-wire" --worker "$OUT/$variant-worker.jsonl"
done
```

## Reproduce the transformations

The paths below are local to the qualification host. Set `R` to a prepared #165 proof directory and `WASM_BINDGEN` to the 0.2.126 executable for your platform. The parent semantic build prepares the pinned consumer and dependency cache. The rebuild also needs Bash, Git, shasum, jq, Python 3.11+, Rust/Cargo 1.91.1 with the `wasm32-unknown-unknown` target, Binaryen 129, Brotli 1.2.0 and 20 GiB free at startup. Rust and its dependencies can embed checkout and cache paths. A build at different paths can produce different bytes with the same pins and flags. Use the archived package for exact-byte verification on another host, and qualify a rebuilt package under its own digest. [Semantic build](../README.md)

```sh
set -eu
S="$PWD/poc/roeap-browser/size"
R=${R:-$(cd ../roeap-core-browser-proof/.proof && pwd)}
export WASM_BINDGEN="${WASM_BINDGEN:-$R/wasm-bindgen-0.2.126-aarch64-apple-darwin/wasm-bindgen}"
mkdir -p .proof
OUT=$(mktemp -d "$PWD/.proof/size-build.XXXXXX")
RAW="$R/target/wasm32-unknown-unknown/release/roeap_browser_semantic.wasm"
(cd "$R" && shasum -a 256 -c - <<'SUMS'
a6143d2f00e8c6c99e67df1b22bba0bc010c2ff81c0d01cb6b9f79c3a37ab869  target/wasm32-unknown-unknown/release/roeap_browser_semantic.wasm
a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf  pkg-semantic/proof_bg.wasm
84a86d07f5f749153a19cddf5311508c6128b89267891c99611e2177afd783c0  pkg-semantic/proof.js
SUMS
)
cp "$R/pkg-semantic/proof_bg.wasm" "$OUT/baseline.wasm"
brotli -q 11 "$OUT/baseline.wasm"
wc -c "$OUT/baseline.wasm" "$OUT/baseline.wasm.br"
bash "$S/package.sh" "$RAW" "$OUT/retained"

# One additional Rust release build, same inputs and features.
df -h "$OUT"
diff -r poc/roeap-browser/src "$R/semantic-trial/src"
diff poc/roeap-browser/.cargo/config.toml "$R/semantic-trial/.cargo/config.toml"
test "$(git -C "$R/daxis-delta-rs" rev-parse HEAD)" = fb524abf2c71227186560ea022fff78cc297c618
test "$(git -C "$R/daxis-kernel" rev-parse HEAD)" = ce6b798ab6de5e508a219f44e4a9a26b59a61f94
test -z "$(git -C "$R/daxis-delta-rs" status --porcelain)"
test -z "$(git -C "$R/daxis-kernel" status --porcelain)"
python3 "$S/build_z.py" "$R/semantic-trial" "$OUT/z-target"
TARGET=$(cd "$R/semantic-trial" && CARGO_TARGET_DIR="$OUT/z-target" cargo +1.91.1 metadata \
  --frozen --no-deps --format-version 1 | jq -r .target_directory)
bash "$S/package.sh" "$TARGET/wasm32-unknown-unknown/release/roeap_browser_semantic.wasm" "$OUT/z"
```

The standalone consumer at #165 has its own workspace and inherits Cargo's default release speed optimization. Axon's app uses release `opt-level = "z"`, then wasm-bindgen with `--target web --typescript --remove-name-section`. Its size-report script runs Binaryen `-Oz` as a separate reference measurement. Both profiles here link the same stock bindings and registered facade. The compressed budget applies to the WASM body. [App release profile](../../../Cargo.toml) · [App package command](../../../apps/axon-web/package.json) · [Release measurement](../../../tests/perf/report_datafusion_wasm_size.sh)

The size-profile release cdylib SHA-256 was `1da055b4e92e89ab3851888c9708b6a8fa7cd656a4cdefd662be9e0dd7b867a4`. The build took 7m02s on macOS 26.6 arm64 and its proof target used 1.0 GiB. The bounded Rust run uses Rust 1.91.1 with the #165 semantic consumer lock, `--frozen --release --features facade --lib --target wasm32-unknown-unknown -j 3`, and a fresh proof target. It checks space every 15 seconds and stops at 5 GiB of target output, less than 15 GiB of free space, or 40 minutes. All outputs, including partial trials, stay in the new directory.

## Where the bytes went

Removing the name section from the retained bindgen package saved 1,729,147 compressed bytes. Applying the production Rust profile saved a further 3,419,471. With names already removed, the code section fell from 102,381,691 to 34,491,517 raw bytes. LLVM's function sizes attribute 31,506,163 raw bytes to symbols beginning with `sqlparser::` or `<sqlparser::` in the speed build, and 3,041,025 in the size build. Each symbol counts once under its prefix, including generic instantiations. Measuring a crate's transfer impact requires recompressing the whole module. [Symbol measurements](symbols.json)

On the selected package the isolated code payload compresses to 4,418,832 bytes. The 3,970,034-byte data payload compresses to 647,155. Whole-module Brotli shares a dictionary across section boundaries. The remaining custom sections are `producers` and `target_features`, at 114 and 132 bytes of content respectively, excluding their names and section headers.

To repeat the attribution, continue from the build snippet. Use LLVM 23.1.0's `llvm-nm`, `llvm-objcopy` and `llvm-objdump` on PATH.

```sh
"$WASM_BINDGEN" --target web --out-name proof --out-dir "$OUT/named" "$OUT/z/input.wasm"
llvm-nm -S "$OUT/baseline.wasm" | python3 "$S/symbols.py"
llvm-nm -S "$OUT/named/proof_bg.wasm" | python3 "$S/symbols.py"
llvm-objdump -h "$OUT/z/stripped/proof_bg.wasm"
llvm-objcopy --dump-section=CODE="$OUT/code" --dump-section=DATA="$OUT/data" \
  "$OUT/z/stripped/proof_bg.wasm" /dev/null
brotli -q 11 "$OUT/code" "$OUT/data"
wc -c "$OUT/code.br" "$OUT/data.br"
```
