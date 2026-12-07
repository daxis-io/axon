# Kernel #6 and #7 in the registered browser facade

**Four of seven Spark differences closed in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0.** Each browser ran all 38 #170 selections, plus the reduced missing-genesis layout. Kernel rejected both truncated layouts during open and recovered the expected rows on all three contradictory checkpoint hints. Three Spark interpretations remain red in each browser. Both DAT commands return 1.

| Gate | Old Kernel | Kernel `19267ad` |
| --- | ---: | ---: |
| Shipped Spark parity, per browser | 18/25 | 22/25 |
| Trino multipart V2, active-DV capability and 11 #170 controls, per browser | 13/13 | 13/13 |
| Additional reduced-log control, per browser | Returned 10 partial rows | Rejected before data access |
| Original registered #165 corpus, three browsers | 162/162 archived | 162/162 fresh |
| Brotli q11 WASM body | 5,196,403 bytes | 5,198,389 bytes |

The comparison uses the old #172 Rust-`z` package with Kernel `ce6b798` and the same bindgen flags. Its 114 verdicts and IPC digests reproduced #170's original speed-build receipts. The candidate matched every previously passing DAT IPC digest. Chromium, Firefox and WebKit each measured 5,198,389 bytes encoded and 38,730,156 decoded via loopback HTTP. The compressed module grew by 1,986 bytes and clears the 6,291,456-byte budget by **1,093,067 bytes**. The budget measures WASM alone. [#170 selections and oracles](../conformance/README.md) · [#172 selected profile](https://github.com/daxis-io/axon/blob/b82eb202270280558f122d06aa2b3a5f7b31cb21/poc/roeap-browser/size/README.md)

## Snapshot and operation traces

| Input | Old read | Candidate read in each browser |
| --- | --- | --- |
| Shipped DAT missing commit 0, commits 1–2 and CRCs 0–2 | Opened v2, IDs 0–19 | Open rejected, first commit at version 1. Zero data requests and IPC callbacks. |
| Same table, only `1.crc` and `2.json` in the log, all 20 data files available | Opened v2, IDs 10–19 | Open rejected, first commit at version 2. Zero data requests and IPC callbacks. |
| Full history with the same synthesized commit 0 as #170 | IDs 0–19 | IDs 0–19, independently checked against the 20 Parquet files referenced by commits 1 and 2. |
| `corruption_wrong_last_checkpoint` (v999 hint) | Open rejected | 10 rows at v1 |
| `checkpoints_missing_checkpoint_file` (hint names absent checkpoint) | Open rejected | 5 rows at v2 |
| `checkpoints_incomplete_multipart` (hint names 3 parts, only 2 present) | Open rejected | 120 rows at v4 |

Both packages used the callback-counting #170 worker for the reduced layout. For each package the HTTP trace shows a 404 for `_last_checkpoint`, a 200 for the 6,650-byte CRC and a 200 for the 5,060-byte commit. The old facade then made 40 data GETs and emitted 3,336 IPC bytes in 11 callbacks, SHA-256 `426928054c134ec3e78f96e6ae095a1890512828f680cd69b71e06b4a0879dd6`. The candidate stopped after the log requests. Restored history produced identical 6,536-byte streams, SHA-256 `96d1f233afc3b4c607c557ee5dcdc831a8d51cdb358f870572bba4a19357329d`. Each recovered hint case matched Spark and emitted byte-identical IPC to its paired hint-removal control. The harness kept the original hint in all three parity selections. Chromium logged respectively 4, 8 and 14 log GETs followed by 40, 8 and 480 data GETs. The HTTP trace covers manifest priming and Parquet ranges. Kernel retries its listing inside the primed store, so the receipt does not count those in-memory listing calls. [Kernel hint fallback](https://github.com/daxis-io/delta-kernel-rs/blob/19267ad648d8b58f3afed256120d8c058a3ec8b3/kernel/src/log_segment_files/mod.rs#L561)

The first candidate run observed the correct truncation rejections but #170's matcher lacked Kernel's diagnostic. Its receipts are retained under `initial-new-dat/`. The matcher now recognizes the explicit requirement for history from version 0 without a checkpoint and a positive first commit version. A wrong version, wrong stage, incomplete priming, data access or partial IPC still fails the focused checks. Both packages reran after this change. [Kernel diagnostic](https://github.com/daxis-io/delta-kernel-rs/blob/19267ad648d8b58f3afed256120d8c058a3ec8b3/kernel/src/log_segment/mod.rs#L410)

**Open Spark differences.** In `log_replay_log_err_missing_protocol` and `log_replay_log_err_missing_metadata`, the v0 CRC supplies the missing action. The candidate opens v1 and returns `id=1`; Spark expects open rejection. Hiding or removing the CRC rejects before data access. In `checkpoints_checkpoint_only_table`, the candidate opens the v2 checkpoint without its matching commit and returns `(1,a), (2,b), (3,c)`; Spark expects rejection. The preserved results identify reader behavior. Resolution of the protocol interpretations remains open. [Checksum and cleanup discussion](../conformance/README.md#what-the-paired-controls-establish)

## Corpus, worker recovery and remote S3

The fresh release passed all 54 original selections in each browser. All 93 successful results matched #165 in Arrow bytes, rows, schema, provider and version. All 1,596 positive data GETs matched the original ranges and lengths. The 22 missing/corrupt controls and malformed mixed V2 rejection passed per browser. The #172 corpus runner served the compressed candidate to the final #171 worker.

The unmodified #171 lifecycle runner, supplied with the new expected WASM digest, completed 69 observations including three public S3 discoveries and three S3 queries. Each browser exercised sidecar/data cancellation, changed ETag, short reply, ignored range and simulated expired grant. Each fault returned zero IPC and the next query succeeded on the same worker. Synthetic `error` and `unhandledrejection` retired the worker; the replacement returned the expected rows. The three wide reads per browser transferred 5,627,208 bytes each across four detached buffers. The five #171 Node test cases passed.

Each anonymous S3 lookup discovered the pinned log inventory, verified fetched log hashes and returned `event_id=20000000001` from version 10. Four HTTP 206 data ranges transferred 56,238 bytes of the 10,242,424-byte Parquet file. The 520-byte IPC stream matched `04528381e14528c4b975002d843c311a105d70f7eceb82972e9572cc271ccf6a`. Private grants, deployed-editor integration and production network behavior remain unqualified. [#171 worker and controls](https://github.com/daxis-io/axon/tree/f3c45829c5226b747fdc35c9144d3eb69a40a275/poc/roeap-browser/qualification)

## Build and input identities

| Component | Revision or SHA-256 |
| --- | --- |
| Axon parent | `0f96271f6cab1981dfdb41a1013d925fe7465791` |
| Daxis Kernel + in-tree derive | `19267ad648d8b58f3afed256120d8c058a3ec8b3`, direct child of #6 `0fc30a8f6c15550e03599bff249ad63e341a8858` |
| Ordinary Roeap deltalake and deltalake-wasm | `a686c3be5720c036efb80dded5fdaa995ebaab0c` |
| Daxis core + in-tree derive | `fb524abf2c71227186560ea022fff78cc297c618` |
| Roeap Arrow/Parquet | `e76f4cfda8efc00f17d810d854cf6cb72412f1ab`, DataFusion 54.0.0, object_store 0.13.2 |
| Consumer lock (identical to #165 semantic) | `66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3` |
| Raw linked release cdylib, 59,818,817 bytes | `6fe91132e9da39177a09d275713fe1ddabb1eb3f6c21991f6e63b76e02556c26` |
| Candidate WASM / matching JS | `26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a` / `5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651` |
| Candidate Brotli | `28ace3d8e80daa22d52897d9c0c4a94606ac1005039eff704ab3e58c3f4c19a1` |
| #170 DAT callback-counting worker | `d5996ee02dafac9c971a194ab35ed4c9f858d5c69e39ef998aca50dbfb272550` |
| #171 final worker for corpus, recovery and S3 | `f3c45829c5226b747fdc35c9144d3eb69a40a275`, file `5431fb6343c623921aa06d503d5ff5c81705f43d269cb13e82eb293b505322bd` |
| #172 profile, old package and wire runner | `b82eb202270280558f122d06aa2b3a5f7b31cb21` |
| Original #148 fixtures | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |

Rust 1.91.1 used `--release --features facade --lib --target wasm32-unknown-unknown`, `CARGO_PROFILE_RELEASE_OPT_LEVEL=z` and `--cfg getrandom_backend="wasm_js"`. wasm-bindgen 0.2.126 used `--target web --typescript --remove-name-section`. Brotli 1.2.0 used quality 11. The APFS clone of the #172 cache had its own target directory. The candidate cdylib received a distinct filename. Cargo freshly compiled Kernel, its derive, core, its derive, deltalake, deltalake-wasm and the consumer. All 347 compiler-artifact feature records matched the semantic reference after normalizing the root library name. The release profile fingerprint and Rust flags matched #172. The lock uses path packages, so `build.sh` also checks the Git identities and the manifests in Cargo's link receipt.

The harnesses check the supplied package against independent WASM and JS pins before serving it. Each browser hashes the bytes it compiles. The comparator checks all views against the #170 inventory, compares #165 corpus receipts on the new digest, and checks #171 worker/S3 observations on the new digest and glue. Supplying the old package or old glue with the candidate pins exited 2 before a browser run.

## Reproduce

Use an Axon checkout containing this PR, uv, Python 3.11+, Node, Git, Brotli 1.2.0 and Playwright 1.57.0 browsers. Run from the worktree root in Bash. Staging fetches immutable Axon revisions as needed. The commands were exercised in a separate directory with a newly downloaded DAT archive, a new Trino cache, and the two archived packages. The full comparison reproduced the results above, including the three public S3 reads.

```sh
set -eu
P=poc/roeap-browser/kernel-candidate
mkdir -p .proof
W=$(mktemp -d "$PWD/.proof/kernel-replay.XXXXXX")
"$P/stage.sh" "$W"
uvx --from playwright==1.57.0 playwright install chromium firefox webkit
tar -xzf "$P/package.tar.gz" -C "$W"
brotli -d "$W/pkg/proof_bg.wasm.br"
NW=26909a99f44e0a05630e58dd7d718719251715db779ae87316a46e69fab8f69a
NG=5249bb0160596b07ac57103466f879167b3b96f62e0d3ef6befaf87ecf39a651
OW=3999516180e56df7266ab00bf5664bf6d302357da923e229d63718ccd61141b3
OG=b496366a739e80d59b3bb8c52d59baa4841350b96c966a9b3b2e4ac00a109def
curl -fLsS https://github.com/delta-incubator/dat/releases/download/v0.0.8-preview/v0.0.8_dat_workloads.tar.gz -o "$W/dat.tar.gz"
gate() { uv run --python 3.11 "$P/gate.py" "$@"; }
# DAT reports parity failures. Preserve each exit status while running the remaining gates.
for side in old new; do
    pkg="$W/pkg"; wasm=$NW; glue=$NG
    if [ "$side" = old ]; then pkg="$W/old/pkg"; wasm=$OW; glue=$OG; fi
    rc=0
    gate dat --pkg "$pkg" --wasm "$wasm" --glue "$glue" --dat "$W/dat.tar.gz" --cache "$W/trino" --out "$W/$side-dat" || rc=$?
    echo "$side DAT exit $rc"
    test "$rc" = 1
done
node --experimental-vm-modules --test "$W/worker/poc/roeap-browser/qualification/lifecycle.test.mjs"
gate corpus --worker-root "$W/worker" --pkg "$W/pkg" --wasm "$NW" --glue "$NG" --mode registered --brotli "$W/pkg/proof_bg.wasm.br" --out "$W/corpus"
gate recovery --worker-root "$W/worker" --pkg "$W/pkg" --wasm "$NW" --glue "$NG" --hosted --out "$W/recovery.jsonl"
python3 -B "$P/compare.py" "$W" "$NW" "$NG"
```

**Build from source.** In a fresh `W` under the checkout, run the following in place of extracting the candidate package. Continue with `OW`, `OG` and the browser commands above. This path fetches both Daxis repositories by SHA. For the recorded build, the clean pinned core checkout and a private APFS clone of #172's target supplied the caches. A second build fetched clean core and Kernel checkouts and the matching bindgen CLI into another directory, using a private copy of the compiled dependency cache. Its 38,733,801-byte WASM hashed to `8fe6fee758f7e53462226310c4e4eecf6b2a5f3324b305360b0eba63fd72c5c6` and its JS matched the first build. The modules contain 132 core and 179 Kernel path occurrences under their respective source roots. All 117 candidate DAT/reduction observations, 162 corpus cases and 69 lifecycle/S3 observations reproduced on this second digest. All three browsers measured its Brotli body at 5,197,283 bytes (SHA-256 `a4abfb1e694993876e2bd067e41589f8ead2f66b05f5f06dabaa17b097963b64`). The packaged replay and independent build each logged one loopback client disconnect during the original corpus run. Both passed the complete case, IPC and data-range comparisons. Use the build receipt for that checkout's gate digests or the archived package for exact-byte replay. A build starting with empty Cargo caches remains untested.

```sh
df -h "$W"
rustup target add --toolchain 1.91.1 wasm32-unknown-unknown
# Install only if a matching CLI is unavailable.
cargo +1.91.1 install --locked --root "$W/tools" wasm-bindgen-cli --version 0.2.126
WASM_BINDGEN="$W/tools/bin/wasm-bindgen" "$P/build.sh" "$W"
NW=$(awk '$2=="proof_bg.wasm"{print $1}' "$W/build-package.sha256")
NG=$(awk '$2=="proof.js"{print $1}' "$W/build-package.sha256")
```

The [receipts](receipts.tar.gz) include commands, Cargo artifacts, feature evidence, first and final trial logs, inventories, HTTP operations, Arrow streams and the lifecycle/S3 observations. The [candidate package](package.tar.gz) contains the matching glue and compressed module. Archive SHA-256 values are `caaae10884e0cec0e813dd284221eabdbc088de1c05aaebd441e066276a523a1` and `d881e9442e8b23d8422c697317c01c83cfa547f64c705fa3f4287deb1cfc709b`, respectively.

```sh
tar -xOzf "$P/receipts.tar.gz" commands.txt
tar -xOzf "$P/receipts.tar.gz" new-dat/cases.jsonl | jq 'select(.browser=="chromium" and (.case|contains("missing_version_0"))) | {case,verdict,result,network}'
tar -xOzf "$P/receipts.tar.gz" recovery.jsonl | jq 'select(.browser=="firefox" and (.case=="anonymous-s3-lookup" or .case=="replace-after-error"))'
```
