# DAT and Trino reads on the registered WASM facade

**Three DAT cases disagree with Spark in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0.** Each browser completed all 23 selections with the same 20 passes and three failures. Native Kernel reproduced each divergence during snapshot construction. The runner exits 1 and retains the successful IPC streams from cases that required rejection.

| Per browser | Result |
| --- | --- |
| 17 selections on unmodified DAT tables | 13 match Spark, 3 diverge, 1 hits the documented WASM deletion-vector limit |
| 5 paired fixture controls | 5 pass |
| Trino multipart V2 | Java schema and row assertions match |
| Native snapshot reproduction | 1 test function, 5 log-object combinations pass |

## Missing protocol

DAT's `log_replay_log_err_missing_protocol` snapshot and read specs both require `DELTA_STATE_RECOVER_ERROR` at version 1. Commit 0 has metadata, commit 1 adds one file, and neither commit has a protocol action. The auxiliary version-0 CRC contains a 1/2 reader/writer protocol. Each trial used a fresh worker and the same two JSON commits and Parquet file.

| CRC in HTTP store | CRC in log manifest | CRC GET | Open | Scan and IPC | DAT outcome |
| --- | --- | --- | --- | --- | --- |
| Yes | Yes | 200, 1,898 bytes | Version 1 | Ordinary `DeltaScan`, nullable `id: int32`, one row `(1)`, 456 bytes | Fail |
| Yes | No | None | No protocol found | Scan unreached, zero IPC callbacks | Pass |
| No | No | None | No protocol found | Scan unreached, zero IPC callbacks | Pass |

All three views received a 404 for the absent hint and a 200 for each commit (733 and 921 bytes). Only the listed-CRC run touched table data. Its four HTTP 206 ranges on the 470-byte Parquet file were `462-469`, `72-461`, `39-71` and `4-38`. Its IPC SHA-256 was `b7794ae10b0e809977650a05ecc95000471aaba231ba90ba1b5df06fa2dbe606` in every browser. The manifest primes an in-memory listing. A priming GET alone cannot identify which in-memory reads Kernel made. Native Kernel opened with just the two commits and CRC and rejected the same commits alone. [Priming and cache listing](https://github.com/roeap/delta-rs/blob/a686c3be5720c036efb80dded5fdaa995ebaab0c/crates/wasm/src/primed.rs) · [Kernel snapshot construction](https://github.com/daxis-io/delta-kernel-rs/blob/ce6b798ab6de5e508a219f44e4a9a26b59a61f94/kernel/src/snapshot/mod.rs#L179-L226)

The protocol describes the checksum as optional and permits validation against independently reconstructed state. The open question is whether a reader should accept checksum protocol/metadata when the surviving commits cannot establish that state. The DAT compatibility failure stands independently of that interpretation. [Version checksum requirements](https://github.com/delta-io/delta/blob/4245faf6a2643a3212aa9ef5515319676ee2ff5d/PROTOCOL.md#version-checksum-file)

## Other outcomes

| Case | Observed in all three browsers |
| --- | --- |
| Checkpoint only, no JSON commits | **Fail.** Spark rejects missing delta files for v2. WASM returned `(1,a), (2,b), (3,c)`. The v2 Parquet checkpoint alone opened natively. Delta log cleanup calls for retaining the commit at the cutoff checkpoint. Reader behavior on a table missing it is a separate question. [Cleanup procedure](https://github.com/delta-io/delta/blob/4245faf6a2643a3212aa9ef5515319676ee2ff5d/PROTOCOL.md#metadata-cleanup) |
| Incorrect hints | Stale v1 hint returned six rows at v3. **Fail** for a v999 hint with only commits 0 and 1. Spark expects ten rows at v1. WASM rejected at open with zero IPC. Omitting only the hint returned all ten rows. Two native commits reproduced the same switch when the hint was added. [Kernel hint handling](https://github.com/daxis-io/delta-kernel-rs/blob/ce6b798ab6de5e508a219f44e4a9a26b59a61f94/kernel/src/log_segment_files/mod.rs#L572-L589) |
| Classic and V2 checkpoints | Classic with prior commits removed returned one row at v3. DAT V2 returned five rows with only the top-level JSON checkpoint and referenced sidecar available in the log. Removing that sidecar too caused rejection during open with zero data GETs and IPC callbacks. DAT’s exact-v2 selection named `two_sidecars` returned 20 rows. Its actual v2 checkpoint references **one** sidecar. |
| Exact versions and partitions | Versions 0, 2 and 4 returned 0, 2 and 3 rows, including the updated v4 value. The empty result carried a schema. The partitioned table returned three rows, and `part IS NULL` returned only `(2, null)`. |
| Noncontiguous commits | Versions 0, 1 and 3 without a checkpoint rejected during open. DAT’s other gap fixture has a covering v3 checkpoint and returned the three expected rows. |
| Deletion vectors | The v1 selection read five rows. At v2 the table opened and scan replay declined its active DV before a data GET or IPC callback. This passes the WASM capability gate. Spark's three surviving rows remain unsupported. [WASM replay guard](https://github.com/daxis-io/delta-rs/blob/fb524abf2c71227186560ea022fff78cc297c618/crates/core/src/delta_datafusion/table_provider/next/scan/replay.rs#L144-L158) |
| Duplicates | DAT’s identity-column projection returned `(1,100)` twice and `(2,90)` once. The comparison checks row multiplicity. |
| Trino V2 | Four physical sidecars at v4. The runner reads the two `VALUES` assertions inside the pinned Java method. Decoded IPC matched integer columns `a,b` and the multiset `(1,2), (3,4), (5,6), (7,8)`. The Java source supplies the oracle. Execution used WASM in each browser. [Actual Java assertion](https://github.com/trinodb/trino/blob/2cdf8023efb31ad264af6b8ae4dd64928e54da03/plugin/trino-delta-lake/src/test/java/io/trino/plugin/deltalake/TestDeltaLakeBasic.java#L3495-L3506) · [Fixture](https://github.com/trinodb/trino/tree/2cdf8023efb31ad264af6b8ae4dd64928e54da03/plugin/trino-delta-lake/src/test/resources/deltalake/multipart_v2_checkpoint) |

## Evidence and rerun

The [receipts](receipts.tar.gz) contain the log manifests, served-object hashes, independent oracle values and source hashes in `inputs.json`. Each line of `cases.jsonl` records a browser version, module digest, open and scan outcome, callback sizes, decoded result or error, and the server's HTTP trace (method, path, request/response range, status and selected byte count). IPC files are named by SHA-256. Requests are grouped by browser and case after server shutdown. The server may observe a missing-sidecar request before the rejected worker terminates. The raw traces retain that variation.

| Input | Pin |
| --- | --- |
| [Axon facade and harness](https://github.com/daxis-io/axon/tree/77dedbd3dc46262b7b842535c1c6735cc9542e1d/poc/roeap-browser) | `77dedbd3dc46262b7b842535c1c6735cc9542e1d` |
| Browser-loaded release WASM, 123,235,921 bytes | `a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf` |
| Retained wasm-bindgen JS | `84a86d07f5f749153a19cddf5311508c6128b89267891c99611e2177afd783c0` |
| [DAT v0.0.8-preview workload archive](https://github.com/delta-incubator/dat/releases/tag/v0.0.8-preview), tag commit `481097d71d38d18a3849cb4396eb647b6e1ac2d5` | `f063b2c9e30209d60cd406ae720017c62046f87b1edee34cf31b27278391b418` |
| Trino Java source at `2cdf8023efb31ad264af6b8ae4dd64928e54da03` | `d3f8e5c3060edcca9f02c5f4cd6e04cc8586becc9a2ab40f8cc47c37c9f95a68`. [Fixture Git blob IDs](trino-blobs.tsv) |
| Native Kernel `ce6b798ab6de5e508a219f44e4a9a26b59a61f94`, Cargo.lock | `303fe6e13203f0ec2b4cd4ac76951d73366241a992b6fecb771b357c6452bdd5` |

Run from this branch's worktree root with the retained #165 package. The runner verifies the archive, JS, browser-loaded module and Trino inputs. DAT read oracles come from Spark's expected Parquet shards and specs, read independently with PyArrow 22.0.0. The comparison covers schema, selected version and row multisets. The local Playwright 1.57.0 browser revisions are Chromium 1200, Firefox 1497 and WebKit 2227.

```sh
cd poc/roeap-browser/conformance
proof="$(cd ../../../../roeap-core-browser-proof/.proof && pwd)"
mkdir -p .run
trial="$(mktemp -d "$PWD/.run/review.XXXXXX")"
curl -fLsS https://github.com/delta-incubator/dat/releases/download/v0.0.8-preview/v0.0.8_dat_workloads.tar.gz -o "$trial/dat.tar.gz"
echo "f063b2c9e30209d60cd406ae720017c62046f87b1edee34cf31b27278391b418  $trial/dat.tar.gz" | shasum -a 256 -c -
uv run --python 3.11 campaign.py --dat "$trial/dat.tar.gz" --pkg "$proof/pkg-semantic" --out "$trial/browser"
```

The captured run exits 1 for nine DAT mismatches. The receipt archive SHA-256 is `be98dd541c5664cb83b47180ec23e56f16cdf1e412bfd129ff6ed880e3a68b79`. Inspect the committed evidence with these commands.

```sh
tar -xOzf receipts.tar.gz cases.jsonl | jq -s 'group_by(.browser)[] | [.[0].browser, length, (map(select(.verdict=="fail")|.case))]'
tar -xOzf receipts.tar.gz cases.jsonl | jq 'select(.browser=="chromium" and (.case|startswith("log_replay_log_err_missing_protocol")))'
tar -xOzf receipts.tar.gz inputs.json | jq 'with_entries(select(.key|startswith("log_replay_log_err_missing_protocol")))'
tar -xOzf receipts.tar.gz native.txt
```

To repeat the minimized native snapshot test on the same macOS host, continue from the same shell. The copy uses APFS clones of the retained source and compiled dependencies. Only the private copy gets the integration test and Cargo output.

```sh
df -h .
mkdir "$trial/dat"
tar -xzf "$trial/dat.tar.gz" -C "$trial/dat" ./log_replay_log_err_missing_protocol ./checkpoints_checkpoint_only_table ./corruption_wrong_last_checkpoint
cp -cpR "$proof/daxis-kernel" "$trial/kernel"
test "$(git -C "$trial/kernel" rev-parse HEAD)" = ce6b798ab6de5e508a219f44e4a9a26b59a61f94
cp native.rs "$trial/kernel/kernel/tests/dat_conformance.rs"
(
  cd "$trial/kernel"
  DAT_ROOT="$trial/dat" cargo +1.91.1 shared test --locked -p delta_kernel --features arrow-58 --test dat_conformance -j 2 -- --nocapture
  cargo +1.91.1 shared clippy --locked -p delta_kernel --features arrow-58 --test dat_conformance -j 2 -- -D warnings
)
rustfmt +1.91.1 --edition 2021 --check native.rs
uvx --from ruff==0.14.8 ruff check campaign.py
uvx --from ruff==0.14.8 ruff format --check --line-length 108 campaign.py
node --input-type=module --check < worker.js
```
