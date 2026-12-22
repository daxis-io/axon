# DAT and Trino reads on the registered WASM facade

**The original #165 release disagreed with Spark on seven of 25 parity selections in each browser.** Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 completed the same 38 selections. The runner returns exit 1 and archives the rows from every unexpected success.

| Gate, per browser | Matched | Failed | Oracle |
| --- | ---: | ---: | --- |
| Spark parity on shipped DAT inputs | 18 | 7 | DAT read/snapshot specifications and independent expected Parquet shards |
| Trino parity on shipped multipart V2 | 1 | 0 | Column names/types and four row tuples from the pinned Java test |
| WASM capability on shipped active DV | 1 | 0 | Open succeeds and scan declines before data access or IPC. Spark's three surviving rows are unsupported. |
| Paired controls on changed inputs | 11 | 0 | Four CRC visibility views, three V2 sidecar views, three hint removals and one reconstructed initial commit |

## Seven Spark differences

| Shipped DAT fixture | Spark expectation | #165 outcome in all three browsers |
| --- | --- | --- |
| `log_replay_log_err_missing_protocol` | Reject at open, `DELTA_STATE_RECOVER_ERROR` | Opened v1 and scanned one row, `id=1`. The v0 CRC supplies the missing protocol. |
| `log_replay_log_err_missing_metadata` | Reject at open, metadata recovery error | Opened v1 and returned the same row. The v0 CRC contains the missing metadata. |
| `corruption_err_missing_version_0` | Reject at open, `DELTA_TRUNCATED_TRANSACTION_LOG` | Opened v2 and returned all 20 IDs, 0–19. |
| `checkpoints_checkpoint_only_table` | Reject because the v2 commit file is missing | Opened the v2 checkpoint and returned (1,a), (2,b), (3,c). The checkpoint alone also opens natively. |
| `corruption_wrong_last_checkpoint` | Ten rows at v1 | The v999 hint caused an open error. Omitting just the hint returned all ten rows. |
| `checkpoints_missing_checkpoint_file` | Five rows at v2 | The hint names an absent checkpoint. Open rejected. Omitting just the hint returned all five rows. |
| `checkpoints_incomplete_multipart` | 120 rows at v4 | The hint names a three-part checkpoint. Only parts 2 and 3 exist. Open rejected. Omitting just the hint returned all 120 rows. |

The three hint failures report `Invalid Checkpoint: Had a _last_checkpoint hint but didn't find any checkpoints` and produce zero IPC callbacks. Sibling fixtures distinguish malformed hints from usable hints naming missing files. The stale v1 hint, absent hint, invalid JSON and size-less v999 hint all returned Spark's rows. DAT's separate `corruption_incomplete_multipart_checkpoint` contains a complete classic v20 checkpoint and returned 200 rows. [Pinned Kernel hint handling](https://github.com/daxis-io/delta-kernel-rs/blob/ce6b798ab6de5e508a219f44e4a9a26b59a61f94/kernel/src/log_segment_files/mod.rs#L572-L589)

## Missing genesis and the native reduction

The shipped fixture has commits 1 and 2, CRCs 0–2, and no checkpoint or commit 0. Both Spark specs require truncation rejection. Its error fixture contains no positive Spark rows. For a full-history control the runner adds one synthetic commit 0 using protocol and metadata from the empty v0 CRC. All other bytes are identical. The control oracle independently decodes the 20 distinct Parquet files named by the two append-only commits. It expects one nullable 64-bit `id` column with one copy each of IDs 0–19. The synthesized commit and its hash are archived.

| Layout of the same table | Native default-engine scan | Registered WASM scan |
| --- | --- | --- |
| Full-history control, synthesized 0.json plus shipped log | IDs 0–19 | IDs 0–19 |
| Shipped DAT, missing 0.json | IDs 0–19 | IDs 0–19, **Spark parity failure** |
| Reviewer reduction, only 1.crc and 2.json in the log, all 20 data files available | IDs 10–19 | Untested |

The two browser layouts emitted identical 6,536-byte IPC streams, SHA-256 `96d1f233afc3b4c607c557ee5dcdc831a8d51cdb358f870572bba4a19357329d`. The native reduction loses the ten rows introduced by commit 1. Extrapolating that partial result to the reduced browser layout would require a separate run. The shipped browser discrepancy is acceptance of truncated history even though its returned rows happen to match the full-history control.

## What the paired controls establish

- **CRC visibility.** For both missing-action tables, leaving the CRC in the HTTP store but dropping it from the manifest, or removing it from both, caused the correct open rejection with zero data requests and IPC callbacks. The shipped listed-CRC cases returned 456 IPC bytes each. On the missing-protocol case the server served both commits (733 and 921 bytes) and the CRC (1,898 bytes). It returned 404 for the hint and four 206 data ranges on the 470-byte file, `462-469`, `72-461`, `39-71`, `4-38`. Priming GETs establish which bytes were made available to Kernel. [Primed store](https://github.com/roeap/delta-rs/blob/a686c3be5720c036efb80dded5fdaa995ebaab0c/crates/wasm/src/primed.rs) · [Snapshot construction](https://github.com/daxis-io/delta-kernel-rs/blob/ce6b798ab6de5e508a219f44e4a9a26b59a61f94/kernel/src/snapshot/mod.rs#L179-L226)
- **V2 sidecar visibility.** The earlier control removed the matching commit and wrongly credited its result against Spark. All three corrected controls retain the original v2 JSON commit, top-level v2 checkpoint and all data files. They omit earlier commits, CRCs and hints. Listing the referenced sidecar returned the same schema and five rows as pristine DAT. Keeping its bytes on the server but omitting it from the manifest rejected at open, as did removing it from both. Both negative controls require the listed case to pass and produce zero data requests and zero IPC callbacks. These observations establish a manifest-visibility dependency for this primed store. The only Spark parity verdict is on the original, untouched table.
- **Other qualified reads.** Exact versions 0, 2 and 4 returned 0, 2 and 3 rows. The partition predicate returned only (2,null). The identity-column projection retained two copies of (1,100) and one of (2,90). A gap without a covering checkpoint rejected during open. A v3 checkpoint covering the gap returned three rows. The V2 selection named `two_sidecars` actually references one sidecar at v2.
- **Trino and DV.** Four physical Trino sidecars produced integer columns `a,b` with (1,2), (3,4), (5,6), (7,8). The Java assertion supplied the oracle and execution used three WASM browsers. The DV-enabled table returned five rows at v1. At v2 scan replay declined the active vector. [Java assertions](https://github.com/trinodb/trino/blob/2cdf8023efb31ad264af6b8ae4dd64928e54da03/plugin/trino-delta-lake/src/test/java/io/trino/plugin/deltalake/TestDeltaLakeBasic.java#L3495-L3506) · [WASM guard](https://github.com/daxis-io/delta-rs/blob/fb524abf2c71227186560ea022fff78cc297c618/crates/core/src/delta_datafusion/table_provider/next/scan/replay.rs#L144-L158)

**Protocol interpretation remains separate from parity.** Delta describes checksums as auxiliary and permits comparison with independently reconstructed state. Whether a reader should accept checksum-provided metadata or protocol after log damage is an interpretation question. Delta's cleanup procedure calls for retaining the commit at the cutoff checkpoint. The checkpoint-only case measures reader behavior on a table missing that commit. Both Spark parity failures remain red. [Version checksums](https://github.com/delta-io/delta/blob/4245faf6a2643a3212aa9ef5515319676ee2ff5d/PROTOCOL.md#version-checksum-file) · [Metadata cleanup](https://github.com/delta-io/delta/blob/4245faf6a2643a3212aa9ef5515319676ee2ff5d/PROTOCOL.md#metadata-cleanup)

## Evidence and exact recheck

The [receipts](receipts.tar.gz) include store hashes, manifest entries, mutations and oracle provenance in `inputs.json`. Each browser-case line in `cases.jsonl` records the gate, actual error or decoded schema/rows, callback sizes, IPC hash and HTTP trace. A rejection requires a facade invocation, successful priming, the expected stage and error family, zero callbacks and no data-object access. Versioned full-column reads without a same-version snapshot use the exact read's expected Parquet schema. Versioned projections without an exact logical schema fail oracle preparation.

| Input | Pin |
| --- | --- |
| [Axon facade and harness](https://github.com/daxis-io/axon/tree/77dedbd3dc46262b7b842535c1c6735cc9542e1d/poc/roeap-browser) | `77dedbd3dc46262b7b842535c1c6735cc9542e1d` |
| Browser-loaded release WASM, 123,235,921 bytes | `a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf` |
| Retained wasm-bindgen JS | `84a86d07f5f749153a19cddf5311508c6128b89267891c99611e2177afd783c0` |
| [DAT v0.0.8-preview workload archive](https://github.com/delta-incubator/dat/releases/tag/v0.0.8-preview), tag commit `481097d71d38d18a3849cb4396eb647b6e1ac2d5` | `f063b2c9e30209d60cd406ae720017c62046f87b1edee34cf31b27278391b418` |
| Trino Java source at `2cdf8023efb31ad264af6b8ae4dd64928e54da03` | `d3f8e5c3060edcca9f02c5f4cd6e04cc8586becc9a2ab40f8cc47c37c9f95a68`. [Fixture Git blob IDs](trino-blobs.tsv) |
| Native Kernel `ce6b798ab6de5e508a219f44e4a9a26b59a61f94`, Cargo.lock | `303fe6e13203f0ec2b4cd4ac76951d73366241a992b6fecb771b357c6452bdd5` |

On the assigned machine run the following from the task worktree root. For a fresh Playwright installation, run `uvx --from playwright==1.61.0 playwright install chromium firefox webkit` first (on supported Linux hosts add `--with-deps`). The original campaign used Playwright 1.57.0 with Chromium 1200, Firefox 1497 and WebKit 2227. For a different checkout, set `proof` to the retained #165 `.proof` directory. The [#165 toolchain and build instructions](../README.md#v2-file-action-placement) and [semantic build script](../build.sh) describe how to produce the package with `poc/roeap-browser/build.sh --semantic`. This campaign requires the release WASM and JS digests above and reused both.

```sh
cd poc/roeap-browser/conformance
proof="$(cd ../../../../roeap-core-browser-proof/.proof && pwd)"
mkdir -p .run
trial="$(mktemp -d "$PWD/.run/recheck.XXXXXX")"
curl -fLsS https://github.com/delta-incubator/dat/releases/download/v0.0.8-preview/v0.0.8_dat_workloads.tar.gz -o "$trial/dat.tar.gz"
echo "f063b2c9e30209d60cd406ae720017c62046f87b1edee34cf31b27278391b418  $trial/dat.tar.gz" | shasum -a 256 -c -
uv run --python 3.11 campaign.py --dat "$trial/dat.tar.gz" --pkg "$proof/pkg-semantic" --browser chromium firefox webkit --out "$trial/browser"
```

The baseline run exits 1 for 21 Spark mismatches across 114 browser-case pairs. The archive SHA-256 is `43454e7c0630d3104d2ce966c4905b5d9924f65e8b0bcacac7369a7725d0c694`. All 81 IPC responses were decoded from the archive. Each selection's IPC digest agreed across browsers. The two native test functions exercised ten snapshot layouts and three row scans. The harness regression tests and induced startup/worker-timeout diagnostics are recorded in `focused.txt`. Inspect the archive with these commands.

```sh
tar -xOzf receipts.tar.gz cases.jsonl | jq -s 'group_by([.browser,.gate])[] | [.[0].browser, .[0].gate, length, map(select(.verdict=="fail")|.case)]'
tar -xOzf receipts.tar.gz inputs.json | jq 'with_entries(select(.key|startswith("checkpoints_v2_basic")))'
tar -xOzf receipts.tar.gz cases.jsonl | jq 'select(.browser=="chromium" and (.case|test("missing_protocol|missing_version_0")))'
tar -xOzf receipts.tar.gz native.txt
```

To repeat the native probes, continue from the same shell. On this APFS host the private copy can reuse the retained compiled dependencies.

```sh
df -h .
mkdir "$trial/dat"
tar -xzf "$trial/dat.tar.gz" -C "$trial/dat" ./log_replay_log_err_missing_protocol ./log_replay_log_err_missing_metadata ./checkpoints_checkpoint_only_table ./corruption_wrong_last_checkpoint ./checkpoints_missing_checkpoint_file ./checkpoints_incomplete_multipart ./corruption_err_missing_version_0
cp -cpR "$proof/daxis-kernel" "$trial/kernel"
test "$(git -C "$trial/kernel" rev-parse HEAD)" = ce6b798ab6de5e508a219f44e4a9a26b59a61f94
cp native.rs "$trial/kernel/kernel/tests/dat_conformance.rs"
(
  cd "$trial/kernel"
  DAT_ROOT="$trial/dat" CONTROL_V0="$trial/browser/control-v0.json" cargo +1.91.1 shared test --locked -p delta_kernel --features arrow-58 --test dat_conformance -j 2 -- --nocapture
  cargo +1.91.1 shared clippy --locked -p delta_kernel --features arrow-58 --test dat_conformance -j 2 -- -D warnings
)
rustfmt +1.91.1 --edition 2021 --check native.rs
uv run --python 3.11 --with playwright==1.61.0 --with pyarrow==22.0.0 python -B -m unittest -v test_campaign
uvx --from ruff==0.14.8 ruff check campaign.py test_campaign.py
uvx --from ruff==0.14.8 ruff format --check --line-length 108 campaign.py test_campaign.py
node --input-type=module --check < worker.js
```
