# Worker range-cap qualification

The paired run on 2026-12-20 UTC passed all five iterations. The landed reader
avoided 10 of the 15 pre-merge budget refusals. Every successful scan matched
the independent DataFusion oracle, including column types, row count, and digest.
The 128 KiB cap still refused every scan. Both 640 KiB and 16 MiB kept the
coalesced request counts and accounted peaks.

## Results

Each cell summarizes five serial attempts per arm. The GET count, byte totals,
and successful peak were constant within each cell. Wall times are medians in
milliseconds from local HTTP submission through response body receipt.

| Cap | Successes pre → post | Started GETs pre → post | Completed bytes pre → post | Accounted peak bytes pre → post | Wall ms pre → post |
| ---: | :---: | :---: | :---: | :---: | :---: |
| 128 KiB | 0 → 0 | 2 → 2 | 65,993 → 65,993 | — → — | 2.125 → 2.130 |
| 320 KiB | 0 → 5 | 2 → 4 | 65,993 → 328,183 | — → 262,634 | 1.831 → 2.852 |
| 448 KiB | 0 → 5 | 2 → 4 | 65,993 → 328,183 | — → 262,634 | 1.827 → 2.768 |
| 640 KiB | 5 → 5 | 3 → 3 | 328,183 → 328,183 | 524,824 → 524,824 | 2.834 → 2.893 |
| 16 MiB | 5 → 5 | 3 → 3 | 328,183 → 328,183 | 524,824 → 524,824 | 2.967 → 2.629 |

All 50 attempts returned HTTP 200 with a valid typed result envelope. All 20
refusals carried `LimitExceeded`. The 30 successes matched the oracle. All
completed body bytes reconciled with the leaf's fetched-byte metric. Peaks
describe leaf accounting for successful scans.

Relative to the successful 16 MiB coalesced control, the tight-cap post-merge
scans started one additional GET, transferred the same bytes, and lowered the
accounted peak by 262,190 bytes, about 50%. The adjacent projected chunks explain
the equal transferred bytes in this fixture. Each arm ran serially in its own
local workerd instance with Miniflare R2 on macOS arm64. The first request per
arm had higher wall time than later requests at the same cap. The paired run
did not measure CPU time, hosted R2 latency, or provider billing. The result
qualifies this fixture and schedule.

## Reproduce

Use the [harness runbook](../../crates/dist-bench/README.md#matched-scan-worker-range-cap-qualification)
with the following inputs. The fixture-only preparation check passed before
the Worker runs. The original harness at
`cb8fd5a883751ac33ba195178d27c7ac2b5f9f8a` stopped at task selection because
the planner emits a canonical absolute file URI. The measured harness at
`3c25b8d8266af5b692fca7d4eb8ad5ccac0a8e6c` fixes that selection and uses the
same pinned fixture and cap schedule.

- Pre Worker source `804f9ebab8ceafe6f5b94897825ee62b167ff881`, tree
  `0488fbe2b64bde6039094d11878b16d6d6f44226`.
- Post Worker source `46de75dd3e1acffb3eba417a72fc6ae277139bfb`, tree
  `a54e4fd55b17ee75a9cda68c9f245660fadd465c`. Git's clean merge reproduced
  that tree from the first parent and reviewed head
  `fdb6d7d669ef0ae4272098ac36ab6a3f69f7ba8c`. The runner checked main ancestry.
- Regenerate the seed-42 fixture with `fixtures --rows 250000 --files 12`.
  Both Delta snapshots are v0. The one Worker task scans row group 0 of
  `fact/part-00000.parquet` and projects `id, bucket` with `id < 1024`.
  Task SHA-256 `69259a5b5c9b342c58d9eb9d9cca811d4d782e54cf2a55bdf072ed5db12c061b`.
  Both arms and all iterations used identical request bytes per cap.
- Native oracle produced 1,013 rows of `Int64, Int64` with digest
  `multiset:e06e95015d504fe3a551e1089301b882bfc0a134c3032a5e`.
- Rust and Cargo 1.95.0, Node 22.17.0, worker-build 0.9.0, wasm-bindgen
  0.2.130, esbuild 0.28.2, Wrangler 4.169.1, Miniflare 5.20261127.1-beta,
  and workerd 1.20261127.1. The Worker builds were serial with
  `CARGO_BUILD_JOBS=2`, `release-worker`, `--locked`, `--no-opt`, and
  feature `local-stop`. They used the same shared Cargo target and separate
  bundles and R2 stores. The target had 31.20 GiB free before pre and 30.44
  GiB before post. Process samples showed the pre workerd running in the
  interval between builds and no competing compiler at the recorded checks.

## Retained evidence

Paths below are relative to the local run directory `.worker-range-cap.vHM7Qr`
under the harness worktree. The two receipts replayed to the saved scorecard.
All 19 fixture object hashes matched the manifest and the retained R2 blob
sets in both arms. The run metadata records tool and build-input identities.

| Path | SHA-256 |
| --- | --- |
| `fixture/bench-dataset.json` | `29f5fa0b90a83bba8e7d78d0126fce549235641cc35a5c9037d7a6241a69430b` |
| `inputs-path-fix.jsonl` | `b91d606ea9fe095a3c277ce0497486e4d1353f559988ebdd3d59bd3e28c70d48` |
| `matched/run.json` | `cb4797b1b5d3ce92851071a2c10381efb40b8e378917b0707f7091dac7d757ce` |
| `matched/scorecard.json` | `2e9cc4db500a94981d4b5865e4d7576b302958ae7dbd41cbf328d9b942a7daa8` |
| `matched/axon-dist-bench` | `b08cacb5f589501ca47ca470cfceb72f5bb7596c6acad152a80bb26823299fb8` |
| `matched/pre/attempts.jsonl` | `2e2378049c41c9b6b4a876a0a1152a997a29af2c8fd87ab7fa15ad0ab71aab7f` |
| `matched/post/attempts.jsonl` | `b1fda9201455650306dc1e65c9ae350de4353caffa473e604f5d82d7b7ea0967` |
| `matched/pre/build-inputs.json` | `cd10d7f257a8f2249521ef45e5e54440cdf04a6a52b5811fc3591d80647ebef0` |
| `matched/post/build-inputs.json` | `4e45a5a9a8e70a99e538202742bec98f27b00debca9edb17aa7f6c85e3b1ca07` |
| `matched/pre/worker.json` | `7bbd2229c0e2b915b232fd13b135d4cd08017bb68ea596437c9830e524f2d822` |
| `matched/post/worker.json` | `8ce8d5db6339809d8c071656ea347d89051a09f60d28cbb022d72960fbe87c9d` |
| `matched/pre/worker/index_bg.wasm` | `c7f0eabdc8119e335b3036ba83b385c5637efa91387e51175ea3290cd9b8cfcc` |
| `matched/post/worker/index_bg.wasm` | `31b5b316b4035b7f68b3b5f2d2f9b7eb0b56998d66675364b4a669e1ca4996aa` |
