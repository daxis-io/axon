# Roeap delta-rs browser proof

**Registered ordinary facade: 162/162 with the Daxis Kernel placement check.** Chromium, Firefox, and WebKit each passed 31 valid selections and 23 rejection controls. The sections below retain the original Roeap and null-mask-only baselines. [Semantic build, evidence and rerun](#v2-file-action-placement)

This standalone Cargo workspace exercises two entry points in dedicated browser workers. The stock path calls Roeap's exported `WasmDeltaTable.open` and streams Arrow IPC through `WasmDeltaTable.query`. The registered path calls `deltalake::open_table` or `deltalake::open_table_with_version`, obtains `DeltaTable::table_provider().await`, downcasts that provider to core's `DeltaScanNext`, registers the same instance with DataFusion and executes the oracle SQL.

The ordinary facade discovers stores by URL scheme. Its built-in factories cover `file` and `memory`; its default WASM `LogStore::engine` is a stub. The bare control exercises discovery with the actual HTTP URL. The registered path uses the existing public factory hooks for a logical `delta+http` URL. Its host adapter delegates storage methods to the default delta-rs log store and supplies Roeap's DataFusion kernel engine. The underlying `FetchObjectStore` uses the original HTTP origin. Each worker owns its registry and a single table. Core constructs its registry key by parsing the scheme followed by `://`. The URL parser requires a host for `http://`, while `delta+http://` is a valid key. [Core registry lookup](https://github.com/roeap/delta-rs/blob/a686c3be5720c036efb80dded5fdaa995ebaab0c/crates/core/src/logstore/mod.rs#L209-L215)

Both paths prime the manifest's log objects into Roeap's `PrimedStore`. Requests for the checkpoint, sidecars, and JSON tail transfer whole objects. The HTTP range gate counts only GETs for ordinary data Parquet. Every data GET in a successful #148 selection must return HTTP 206 and a proper subrange of the Parquet object. The server records the request range, response range, status, object length, and bytes sent.

## Inputs and dependency identity

| Source | Pinned identity |
| --- | --- |
| Axon base | `2adfbbf397fd94f65450d1a85c59efe714963872` |
| Daxis Axon #148 fixture manifests, tables, independent oracles | `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |
| Roeap delta-rs facade, WASM crate and core 0.32.4 | `a686c3be5720c036efb80dded5fdaa995ebaab0c` |
| Roeap Kernel 0.25.0 | `2cf015496d437859e836aaffa39cc128507b5f52` |
| Roeap Arrow/Parquet 58.3.0 | `e76f4cfda8efc00f17d810d854cf6cb72412f1ab` |
| DataFusion / object_store / wasm-bindgen | `54.0.0` / `0.13.2` / `0.2.126` |

Roeap's delta-rs revision omits a root lockfile. Resolving that entire workspace fails at `crates/benchmarks/Cargo.toml` because its path requirement for core is `^1` and core is `0.32.4`. This consumer seeds its lock from the Mangrove WASM workspace that used this exact core, then adds the ordinary facade. Comparing package name, version, source and checksum gives 425 identical package identities. The smaller consumer omits 39 Mangrove-only packages. The additions are the proof package, Roeap's `deltalake` meta-crate and its five ctor-family dependencies. The seed lock SHA-256 is `d3605c3e35a22522aeca7814c1af823243508b9c44fc1c1a41563722884f397a`. [Historical WASM lockfile](https://github.com/open-lakehouse/mangrove/blob/94991128c9cb4a917306409656591d75e7ada383/crates/query-wasm/Cargo.lock)

## Rerun

Install the Rust target, wasm-bindgen CLI 0.2.126, Python 3.11 via uv, and the Playwright 1.61.0 browsers. Run these commands from the Axon worktree root. To use an existing matching CLI, set `WASM_BINDGEN` to its executable. The build uses a dedicated release target under `.proof/target`; `ROEAP_RELEASE_TARGET` can point at a compatible retained target.

```sh
rustup target add --toolchain 1.91.1 wasm32-unknown-unknown
# If the matching wasm-bindgen CLI is not installed:
cargo +1.91.1 install --locked --root "$PWD/.proof/tools" wasm-bindgen-cli --version 0.2.126
export WASM_BINDGEN="$PWD/.proof/tools/bin/wasm-bindgen"

uv run --python 3.11 --with playwright==1.61.0 playwright install chromium firefox webkit
poc/roeap-browser/build.sh
for mode in bare stock registered; do
    uv run --python 3.11 poc/roeap-browser/qualify.py --mode "$mode" --out ".proof/run-$mode"
done
```

Use a fresh output directory per run. A failing case returns a nonzero process status after the runner has exercised the corpus. `cases.jsonl` contains the per-case network traces, errors, returned version, schema and rows. Each returned IPC stream has a sibling `.arrow` file. PyArrow reads that stream independently and compares the ordered result to the SHA-verified #148 oracle. The runtime hashes the module bytes fetched by the browser and passes that compiled module to each worker. `--browser chromium --case checkpoint-tail-version-6` selects a single positive case.

The corpus includes exact and latest reads, partition columns, multipart checkpoints, V2 inline and sidecar checkpoints, multi-sidecar replay, on-disk removed files, and the malformed inline action fixture. Missing and corrupt controls change only the in-memory HTTP fixture and manifest for that case. The runner checks the matching pristine fixture before crediting a rejection.

## Browser evidence

The runner exercised 31 positive selections, one malformed checkpoint and 22 missing/corrupt object controls per entry point per browser. The missing cases require rejection during open. The corrupt cases allow open or query to reject after the server has sent the changed object. These are the read and integrity cases applicable to these APIs. Axon SDK cancellation, replacement, manifest-authority and pinned-digest drift contracts require Axon host behavior. This consumer exercises neither those contracts nor hosted cloud credentials.

For the canonical exact-version case the server returned all 20,415 bytes of checkpoint 5 and all 163 bytes of commit 6. Manifest priming also fetched commit 7. The version 6 result contained IDs 1–4, while version 5 contained IDs 1–5. PyArrow decoded `id: int64` and `value: string_view`. The exact-version IPC SHA-256 was `30c48459e4ff0ba521b3648edc14b533d91299ed6c3fbb0d1f30279069e470fd`. Chromium's registered-provider trace contains 16 data GETs, including `Range: bytes=753-760`, answered with `206`, `Content-Range: bytes 753-760/761`, and eight body bytes. [Fixture manifest and oracle](https://github.com/daxis-io/axon/tree/8d52f15dfd303e1dec500afc5fd4d3cc29d414e2/apps/axon-web/tests/fixtures/canonical-checkpoint-tail)

On the original source, checkpoint 2 of the partitioned fixture failed before any data-file GET with `Kernel error: EOF while parsing a value at line 1 column 0`. PyArrow showed five metadata struct rows. Four had null parents but physically valid empty strings in the `id` and `schemaString` children. The fifth row held the valid schema. Roeap’s engine passed the DataFusion batch directly to Kernel row visitors, which read leaf validity. [DataFusion engine](https://github.com/roeap/delta-rs/blob/a686c3be5720c036efb80dded5fdaa995ebaab0c/crates/core/src/delta_datafusion/engine/file_formats.rs#L254-L268) · [Kernel row visitor precondition](https://github.com/roeap/delta-kernel-rs/blob/2cf015496d437859e836aaffa39cc128507b5f52/kernel/src/engine/arrow_data.rs#L28-L34)

The malformed V2 fixture contains a sidecar and a present inline add struct whose children are all null. Both original entry points opened it and returned five rows. The pinned oracle requires rejection. The stock binding also deferred three missing-sidecar errors until query. The registered facade rejected those during open. [Malformed oracle](https://github.com/daxis-io/axon/blob/8d52f15dfd303e1dec500afc5fd4d3cc29d414e2/apps/axon-web/tests/fixtures/canonical-checkpoint-v2-malformed-inline/independent-oracle.json) · [Stock binding](https://github.com/roeap/delta-rs/blob/a686c3be5720c036efb80dded5fdaa995ebaab0c/crates/wasm/src/bindings.rs#L75-L137) · [Unregistered scheme handling](https://github.com/roeap/delta-rs/blob/a686c3be5720c036efb80dded5fdaa995ebaab0c/crates/core/src/table/builder.rs#L380-L395) · [Default WASM engine](https://github.com/roeap/delta-rs/blob/a686c3be5720c036efb80dded5fdaa995ebaab0c/crates/core/src/logstore/mod.rs#L616-L622)

Each column below is the number of passing cases in one browser. Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 agreed on every verdict.

| Pinned Roeap path | Positive selections | Malformed rejection | Missing/corrupt controls |
| --- | ---: | ---: | ---: |
| Stock `WasmDeltaTable` | 28/31 | 0/1 | 17/22 |
| Registered ordinary facade | 28/31 | 0/1 | 20/22 |

Two controls in each row could not be credited because their pristine partitioned fixture already failed. The bare `http://` control returned an unknown-scheme error before issuing any object requests in all three browsers.

| Browser-loaded release module | Size in bytes | SHA-256 |
| --- | ---: | --- |
| Stock binding | 116371707 | `b384a967703670521a3c447c551965dad8662cb95a1131d61fbe2deefc90fd3f` |
| Registered proof | 123149909 | `34aa894d89bb4fb16fee3c88c9229e13db9f317295996ab2640a36412ea23723` |

[Download the original run receipts and Arrow streams](evidence/roeap-browser.tar.gz). To inspect a receipt, run the command below from the worktree root.

```sh
tar -xOzf poc/roeap-browser/evidence/roeap-browser.tar.gz registered-reviewed/cases.jsonl |
  jq 'select(.browser == "chromium" and .case == "checkpoint-tail-version-6")'
```

## Daxis WASM null-mask change

The Daxis fork at `fb524abf2c71227186560ea022fff78cc297c618` applies the pinned Kernel's existing null-mask helper before the WASM DataFusion engine passes a batch to a row visitor. The fork base is the original Roeap SHA. The optional build replaces only `deltalake-core` and its in-tree derive crate. All other lock entries match the original build, including Kernel and Arrow. The fixed lock SHA-256 is `135e19c13c6204a06aa165f739a2945bf5056625d18b546d9b8cb0492ad14a7e`. [Daxis delta-rs PR #3](https://github.com/daxis-io/delta-rs/pull/3)

Run from the Axon worktree root after installing the tools listed above. The two build variants use distinct root library names so the release modules can coexist in the same Cargo target.

```sh
poc/roeap-browser/build.sh --fixed
uv run --python 3.11 poc/roeap-browser/qualify.py --mode registered \
  --pkg .proof/pkg-fixed --out .proof/run-registered-fixed
uv run --python 3.11 poc/roeap-browser/qualify.py --mode stock \
  --pkg .proof/pkg-stock-fixed --out .proof/run-stock-fixed
```

For the malformed V2 case, the pinned Kernel reads just the sidecar column when collecting sidecar references. Its add visitor detects an add action using the path child's validity. The fixture distinguishes a present action with null children from an absent action. Enforcing that protocol distinction remains a separate Kernel validation issue. [Sidecar projection](https://github.com/roeap/delta-kernel-rs/blob/2cf015496d437859e836aaffa39cc128507b5f52/kernel/src/log_segment/mod.rs#L1051-L1077) · [Kernel add visitor](https://github.com/roeap/delta-kernel-rs/blob/2cf015496d437859e836aaffa39cc128507b5f52/kernel/src/actions/visitors.rs#L162-L168)

| With Daxis core change | Positive selections | Malformed rejection | Missing/corrupt controls |
| --- | ---: | ---: | ---: |
| Stock WASM entry point | 31/31 | 0/1 | 19/22 |
| Registered ordinary facade | 31/31 | 0/1 | 22/22 |

For partitioned version 2, PyArrow decoded six rows with non-nullable `id: int32`, dictionary-encoded string `category` and `value: int32`. The IPC SHA-256 was `418bc906fbc78ab65b6cea5f41c4aafa0b9b5e69b7f2c8ca8370139f4c4e4df2`. Exact version 3 and Latest each returned the four rows with IDs 7–10. Across browsers, the registered path passed 159 of 162 cases. Its three failures were the same malformed checkpoint exercised once in each browser. Every positive IPC digest matched across browsers and across all entry points that passed that selection.

| Browser-loaded release module with Daxis core | Size in bytes | SHA-256 |
| --- | ---: | --- |
| Stock binding | 116407911 | `18ab5fc813dc0f0a81bbf32c95742fdbf615c3212c8e4c48d51a89e6c8e077b1` |
| Registered proof | 123208083 | `bdef7dd78e401e9feb99266d6b17ecf3539e29093b7138c8ebea6537e7ae7f29` |

[Download the Daxis-core run receipts and Arrow streams](evidence/daxis-core-browser.tar.gz). The archive directories are `registered-fixed-final/` and `stock-fixed-final/`.

Both builds ran each core feature check through the standalone consumer in the corresponding workspace. To repeat them directly, use `poc/roeap-browser` for original Roeap and `.proof/trial` for the fetched Daxis core after `build.sh --fixed`.

```sh
cargo +1.91.1 shared check --locked --no-default-features --lib --target wasm32-unknown-unknown -j 5
cargo +1.91.1 shared check --locked --features datafusion --lib --target wasm32-unknown-unknown -j 5
cargo +1.91.1 shared clippy --locked --features facade --lib --target wasm32-unknown-unknown -j 4 -- -D warnings
```

The browser tests used a same-origin loopback HTTP object server. Production deployment, authenticated cloud stores, performance and writes were outside this run.

## V2 file-action placement

The Delta V2 specification allows a checkpoint to embed its file actions or to reference sidecars containing them. A checkpoint that mixes the two layouts is invalid. In the #148 malformed Parquet fixture (SHA-256 `6974ea919ff58841bfdfc3f5b7232ce6255be20211f60d406373372fd06ec880`), PyArrow finds both the `add` and `sidecar` structs present at row index 1. Every `add.path` is null. The pristine fixture has the same null paths and sidecar, but every `add` parent is null. [Protocol](https://github.com/delta-io/delta/blob/4245faf6a2643a3212aa9ef5515319676ee2ff5d/PROTOCOL.md#v2-spec) · [Fixture mutation](https://github.com/daxis-io/axon/blob/8d52f15dfd303e1dec500afc5fd4d3cc29d414e2/apps/axon-web/tests/fixtures/canonical-checkpoint-v2-malformed-inline/malformation.json)

The original Daxis browser branch tracked JSON add/remove object presence across lines. Its Parquet probe inspected the Arrow struct’s parent validity, rejected a present action with a null required path, and rejected any combination of inline file actions and sidecar references across batches. Its facade regression expected an error during open. [JSON probe](https://github.com/daxis-io/axon/blob/8d52f15dfd303e1dec500afc5fd4d3cc29d414e2/crates/wasm-datafusion-poc/src/canonical_checkpoint.rs#L543-L580) · [Parquet probe](https://github.com/daxis-io/axon/blob/8d52f15dfd303e1dec500afc5fd4d3cc29d414e2/crates/wasm-datafusion-poc/src/canonical_checkpoint.rs#L671-L735) · [Earlier facade test](https://github.com/daxis-io/axon/blob/8d52f15dfd303e1dec500afc5fd4d3cc29d414e2/crates/wasm-datafusion-poc/src/canonical_checkpoint.rs#L1700-L1737)

The #148 Kernel pin dispatched sidecar probing to Axon’s storage adapter. Its separate ordinary replay reader projected only the sidecar column. This distinction is why switching to the ordinary Roeap reader lost the earlier adapter check. [Daxis task delegation](https://github.com/daxis-io/delta-kernel-rs/blob/f08a97442b4a67c9d9252d776cacc6bce1e50227/datafusion-executor/src/json_host.rs#L305-L319) · [Original Daxis Kernel reader](https://github.com/daxis-io/delta-kernel-rs/blob/f08a97442b4a67c9d9252d776cacc6bce1e50227/kernel/src/log_segment/mod.rs#L1176-L1208)

The new rule lives in Kernel’s existing JSON/Parquet checkpoint sidecar discovery. Its single projection reads the sidecar and one leaf under each of `add` and `remove` to preserve both parent validity masks. Kernel evaluates the parents and remembers the presence of an inline action across batches. Detecting both layouts returns `InvalidCheckpoint` before opening a sidecar footer or evaluating a query. The browser transport still primes the manifest’s log objects, including the sidecar, before calling the ordinary facade; those HTTP transfers appear in the receipt.

The semantic build pins Daxis Kernel `ce6b798ab6de5e508a219f44e4a9a26b59a61f94` on Roeap Kernel `2cf015496d437859e836aaffa39cc128507b5f52`, alongside the same null-mask-only delta-rs commit. Compared with that baseline lock, only the source locations of Kernel and its in-tree derive crate change. The browser consumer lock SHA-256 is `66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3`. [Kernel review diff](https://github.com/daxis-io/delta-kernel-rs/pull/5/files)

From the Axon worktree root, run the following with the matching wasm-bindgen CLI selected as above. Use a fresh browser output directory.

```sh
poc/roeap-browser/build.sh --semantic
uv run --python 3.11 poc/roeap-browser/qualify.py --mode registered \
  --pkg .proof/pkg-semantic --out .proof/run-registered-semantic
(
  cd .proof/daxis-kernel
  cargo +1.91.1 shared test --locked -p delta_kernel --features arrow-58 --lib log_segment::tests -j 5
  cargo +1.91.1 shared test --locked -p delta_kernel --features arrow-58 --test integration log::v2_checkpoints -j 5
  cargo +1.91.1 shared clippy --locked -p delta_kernel --features arrow-58,default-engine-base,internal-api --lib -j 4 -- -D warnings
)
```

The native log-segment run passed 158 cases, including four new mixed-placement cases spanning JSON reader batches. All four new cases failed when applied to the Roeap parent with the same native lock. That filter includes 21 pre-existing ignored cases. The native V2 integration run passed all 22 cases. Native Clippy passed with the internal API feature used by delta-rs, as did Clippy for the WASM consumer. A standalone strict Clippy probe without `internal-api` produced the same 49 diagnostics on the parent and the change. The native lock disambiguates the existing `syn 2.0.117` dependency of `async-stream-impl` for Cargo 1.91.1; all native package versions and checksums are preserved.

| Registered ordinary facade | Chromium 143.0.7499.4 | Firefox 144.0.2 | WebKit 26.0 |
| --- | ---: | ---: | ---: |
| Valid selections, independently decoded | 31/31 | 31/31 | 31/31 |
| Missing/corrupt object controls | 22/22 | 22/22 | 22/22 |
| Malformed V2 rejection during open | 1/1 | 1/1 | 1/1 |

All three malformed receipts returned `Error: open: Kernel error: Invalid Checkpoint: V2 checkpoint contains both inline file actions and sidecar references`. Each server saw exactly three requests: a 404 for the absent hint and two HTTP 200 log transfers (40,563-byte checkpoint and 12,588-byte sidecar). There were zero table-data requests and zero IPC bytes. The earlier null-mask-only build had returned five rows from those same objects.

All 93 valid selections returned core’s `deltalake_core::delta_datafusion::table_provider::next::DeltaScan`. For each selection and browser, both the IPC SHA-256 and the multiset of data GETs matched the null-mask-only baseline, including path, request/response ranges, status, object length and bytes sent. All 1,596 data GETs were strict HTTP 206 subranges. The exact-version-6 result retained IPC SHA-256 `30c48459e4ff0ba521b3648edc14b533d91299ed6c3fbb0d1f30279069e470fd`.

| Artifact | SHA-256 |
| --- | --- |
| Browser-loaded registered module, `.proof/pkg-semantic/proof_bg.wasm`, 123,235,921 bytes | `a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf` |
| Raw release cdylib, `.proof/target/wasm32-unknown-unknown/release/roeap_browser_semantic.wasm` | `a6143d2f00e8c6c99e67df1b22bba0bc010c2ff81c0d01cb6b9f79c3a37ab869` |
| [Semantic receipts, native results and 93 Arrow streams](evidence/kernel-semantic-browser.tar.gz) | `d874033d7b80a0cccdd44f9d3ec96ad4af932bedc6797842dcbb35b5626a053d` |

```sh
tar -xOzf poc/roeap-browser/evidence/kernel-semantic-browser.tar.gz registered-semantic/cases.jsonl |
  jq 'select(.case == "malformed-inline") | {browser, result, network}'
```

The semantic rerun covers the registered ordinary facade. The stock binding's recorded gate at the null-mask-only pin remains 50/54 per browser. The build linked the optional stock binding at the semantic pin, and its behavior at that pin is untested.
