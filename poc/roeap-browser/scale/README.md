# Browser read scale and pruning campaign

**#165's ordinary facade read 40 of 41 generated tables in Chromium, Firefox and WebKit, and every decoded result matched an independent pyarrow oracle.** The 41st table has 520 tail commits, which exceeds the facade's 512-file log-priming cap. Selective exact-version scans fetched 0.5–5% of live data bytes. A full scan of 78.7 MiB and 3.67 M rows completed in 304 ms warm in Chromium on a heavily loaded host. Checkpoints with 65,536 actions, 64 sidecars or 200 tail commits opened.

#148 stages every manifest object whole. Its largest passing inputs were 32 checkpoint adds, 2 JSON tail commits after 4 adds, 6 adds with one tail commit, and 16 adds in 4 sidecars. At the next tested size on each axis (48, 4, 8 and 8), its Kernel task admission rejected the open, well inside its 64-object and 7 MiB staging caps. A host-selected log segment cut a 200-commit history read from 210 log requests and 231.5 KiB to 7 requests and 17.8 KiB, with identical results. The Kernel placement change in #165 left every request, byte count and result unchanged.

The campaign reuses the hashed release modules retained by the #165 and #148 qualifications; it builds no Rust. Every table, oracle and expected result comes from `generate.py`, and every rep has a server-side receipt. [Receipts and verification](#evidence-and-verification)

## Inputs

| Label | Source | Module bytes | SHA-256 |
| --- | --- | ---: | --- |
| `r165` | #165 head `77dedbd`: Daxis core null-mask fix plus Kernel V2 placement validation | 123,235,921 | `a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf` |
| `r165-nullmask` | #165 `c16c13b`: the same facade before the Kernel change | 123,208,083 | `bdef7dd78e401e9feb99266d6b17ecf3539e29093b7138c8ebea6537e7ae7f29` |
| `p148` | #148 `8d52f15` shipped `axon_web_wasm_bg.wasm`, qualified 54/54 on 2026-12-06 | 37,061,102 | `eb40765c8373d5088515f913a3d9e7299cc3878c4fcf0d02a9e69c6f3106c4e5` |

The runner refuses a module whose bytes do not match. Each browser also re-hashes the module it fetched before compiling it. Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 ran under Playwright 1.57.0.

`generate.py` writes 41 Delta tables (128 MiB) with pyarrow 22.0.0 and numpy 2.2.6. Row values derive from splitmix64 of the row id; timestamps and UUIDs are constants. `fixtures.lock.json` (SHA-256 `556acf70…e592`) pins each table's manifest SHA-256, object count and bytes per class. `generate.py --check` regenerates the corpus and compares it with that lock. The oracle replays the written log with pyarrow, reads the written Parquet and evaluates each query, independently of both engines.

The page-index table wraps the unchanged historical fixture `apps/axon-web/public/fixtures/prod-like/page-index-ab/event-id.parquet` (SHA-256 `27c03fe1…6a2e`). Its selective oracle must also equal the three totals recorded in that fixture's own manifest.

| Family | Tables | Varies | Notes |
| --- | --- | --- | --- |
| Data scale | `scan-s`, `scan-l` | 4 or 8 files, each with 4 or 8 row groups of 12,288 or 65,536 rows | Checkpoint at v1. File 0 is removed at v2 and a late file is added at v3. Queries read exact version 2. |
| Page index | `pidx-hist` | One row group of 64 pages per column | Historical file unchanged; Delta log and checkpoint added. |
| Matched log | `m-actions-N`, `m-tail-T`, `m-adds-tail-N`, `m-sidecars-S` | Checkpoint adds, JSON tail commits, adds with one tail commit, V2 sidecars | Every add is a real 1,024-row file that #148 can read. |
| #165 log scale | `actions-N`, `sidecars-S`, `tail-T`, `history-200` | Up to 65,536 adds, 64 sidecars, 520 tail commits, or 200 commits with 9 checkpoints | One real target file. Every other add is a phantom with disjoint `id` stats that is never written. A request for one returns 404 and fails the case. |

Tail commits contain only `commitInfo` and `txn` actions and leave the file set unchanged, so tail length varies independently of data. Log families select 1,000 ids inside the target file at the latest version. Pre-checkpoint commits are omitted, as in the #148 corpus manifests. The exception is `history-200`, which needs its full log.

## Method

`campaign.py` serves the corpus and modules from one loopback `ThreadingHTTPServer`. Responses carry `Cache-Control: no-store` and a fixed `Last-Modified`, and the server honors single ranges. For every table request, the server records the path, range, status, bytes sent, and wall-clock start and end. It attributes every data byte to the Parquet footer, the page-index region, column chunks or magic bytes, using offsets from the file's own metadata. Each rep's signature is the SHA-256 of its sorted request multiset.

- `worker165.js` calls the retained module's `facade_query` unchanged, with the same arguments as the #165 qualification. The facade primes every manifest log object, opens the table, then range-reads data.
- `worker148.js` transcribes #148's staging step, `openCanonicalCheckpointTable` in `sandbox-query-child-worker.ts@8d52f15`. That includes the 128 KiB manifest bound, the 64-object and 7 MiB caps, digest and `Last-Modified` checks, and the decimal-array JSON encoding. It then calls the retained module's `open_canonical_checkpoint_table` and `start_sql_stream` with the child worker's browser-safe limits. The Rust side receives an `https://scale.invalid/` table URI that it never fetches. The SDK worker, the child-worker stack and OPFS spill setup are not exercised.

Each case runs each engine in a fresh module worker. Python decodes every returned Arrow IPC stream and compares its columns and rows with the oracle.

| Rep | Meaning |
| --- | --- |
| module-cold | First worker run after the browser compiled the module; one warm-up table per engine and browser |
| cold | Fresh worker and WASM instance on the already compiled module |
| warm | Same worker and instance. #165 has no session API, so it reopens and re-primes. #148 disposes the table and stages again. |
| warm-query | #148 only: a second query on the still-open table |

For #165, open and planning time runs from the call to the server's first data-object request. First result is the first IPC batch callback, and completion is the call's return. For #148, staging, open, first data chunk and completion are separate worker marks.

Each browser block holds an advisory `flock` on `/tmp/axon-browser-timing.lock`, so this campaign's runs never overlapped each other. Before and after every rep, the runner records the load average and the CPU used by every process outside its own process tree. [Host load](#host-load) shows heavy overlap with other work, so the deterministic bytes are the primary evidence. Timings are medians over three Chromium passes: three cold and six warm reps per case and engine. Firefox and WebKit each ran one cold rep per case to cross-check bytes and results.

## Exact-version selective and full scans

Every query reads exact version 2, built from the version 1 checkpoint plus commit 2, which removes file 0. The late file added at version 3 must not appear. In every browser and rep, neither the removed file nor the late file received a request, and the decoded totals matched the oracle.

| Table | Query | Rows out | Live data KiB | Data GETs | Data KiB fetched | % of live | Footer + page index KiB | Row groups read / live | Cold done ms | Warm done ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scan-s | full | 1 | 3,181.6 | 21 | 3,181.6 | 100.00 | 9.4 | 12 / 12 | 43.2 | 35.5 |
| scan-s | rows | 64 | 3,181.6 | 5 | 131.9 | 4.15 | 3.1 | 1 / 12 | 14.2 | 13.0 |
| scan-s | sel | 1 | 3,181.6 | 5 | 132.0 | 4.15 | 3.1 | 1 / 12 | 16.1 | 12.7 |
| scan-l | full | 1 | 78,743.6 | 77 | 78,743.6 | 100.00 | 93.1 | 56 / 56 | 323.5 | 304.2 |
| scan-l | rows | 64 | 78,743.6 | 5 | 401.5 | 0.51 | 13.3 | 1 / 56 | 25.2 | 16.2 |
| scan-l | sel | 1 | 78,743.6 | 5 | 672.4 | 0.85 | 13.3 | 1 / 56 | 19.2 | 14.7 |
| pidx-hist | full | 1 | 638.8 | 4 | 638.8 | 100.00 | 11.9 | 1 / 1 | 22.9 | 13.3 |
| pidx-hist | sel | 1 | 638.8 | 5 | 31.8 | 4.97 | 11.9 | 1 / 1 | 15.0 | 11.8 |

- Delta statistics excluded every file but one, and row-group statistics excluded every row group but one.
- Before any column data, each data file costs three dependent metadata GETs: an 8-byte footer-length suffix, the footer, then one GET for both page indexes. A full scan therefore issues three GETs per file plus one per row group: 21 for `scan-s` and 77 for `scan-l`. Each row group's column chunks arrive in one coalesced GET.
- `scan-l sel` fetched 672.4 KiB for 1,000 rows, for two reasons. The sequential `id` column delta-encodes to 99 bytes per 65,536-row group, a single page, so the page index cannot narrow the selection inside the row group. object_store's default range coalescing then merges the selected `bucket`, `value` and leading `payload` pages into one 674,840-byte GET. pyarrow cannot cap rows per page, so this is a property of the generated fixture. The historical fixture has 1,024-row pages and shows the page-level case.

The historical page-index file has one row group of 64 pages per column. For `event_id >= 63488`, the facade fetched 32,522 of 654,095 bytes (4.97%) in five GETs:

- the 8-byte suffix and the 716-byte footer
- 11,412 bytes of page indexes
- 416 bytes of `event_id` pages 56–63, rows 57,344–65,535, one 8,192-row batch
- the two `payload` pages, 62 and 63 (19,970 bytes), which are exactly the pages the fixture manifest marks `predicate_match`

The full scan read all 638.8 KiB of column data in one GET.

## Checkpoint action, sidecar and tail scaling (#165)

Each table holds one real 4,096-row target file; every other add is a phantom. Every case issued exactly five data GETs, all to the target, so no phantom was requested. The facade primes log objects whole, eight at a time, before opening the table.

| Table | Outcome | Log GETs | Log KiB | Data GETs / KiB | Warm prime ms | Warm open+plan proxy ms | Cold done ms | Warm done ms | Peak WASM MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| actions-4 | pass | 3 | 12.5 | 5 / 20.5 | 3.2 | 10.5 | 18.9 | 16.5 | 19.9 |
| actions-16 | pass | 3 | 12.9 | 5 / 20.5 | 2.1 | 9.2 | 18.6 | 14.8 | 19.9 |
| actions-1024 | pass | 3 | 41.8 | 5 / 20.6 | 2.2 | 11.2 | 26.6 | 17.5 | 19.9 |
| actions-16384 | pass | 3 | 473.5 | 5 / 20.5 | 2.2 | 39.8 | 54.1 | 46.6 | 32.8 |
| actions-65536 | pass | 3 | 1,787.4 | 5 / 20.5 | 2.2 | 127.0 | 139.9 | 135.1 | 63.8 |
| sidecars-0 | pass | 3 | 475.2 | 5 / 20.5 | 1.8 | 38.6 | 47.8 | 43.1 | 32.8 |
| sidecars-1 | pass | 4 | 481.0 | 5 / 20.5 | 2.0 | 36.1 | 44.8 | 40.7 | 32.8 |
| sidecars-4 | pass | 7 | 513.8 | 5 / 20.5 | 2.5 | 36.5 | 45.1 | 40.8 | 28.6 |
| sidecars-16 | pass | 19 | 594.4 | 5 / 20.5 | 6.4 | 43.5 | 49.9 | 48.0 | 29.8 |
| sidecars-64 | pass | 67 | 935.4 | 5 / 20.5 | 16.9 | 64.7 | 74.0 | 69.7 | 30.1 |
| tail-0 | pass | 2 | 12.8 | 5 / 20.5 | 1.8 | 7.2 | 15.0 | 12.1 | 10.6 |
| tail-8 | pass | 10 | 13.9 | 5 / 20.5 | 3.5 | 9.6 | 16.9 | 14.1 | 19.9 |
| tail-48 | pass | 50 | 19.6 | 5 / 20.5 | 14.4 | 24.5 | 31.5 | 29.9 | 19.9 |
| tail-200 | pass | 202 | 41.4 | 5 / 20.5 | 48.0 | 72.8 | 72.9 | 77.0 | 18.1 |
| tail-520 | #165 prime cap: >512 log files | 1 | 0.0 | 0 / 0.0 | – | – | – | – | – |
| history-200 | pass | 210 | 231.5 | 5 / 20.5 | 47.1 | 55.6 | 65.8 | 60.4 | 24.1 |

- Action count scales checkpoint size and open cost, not data access. 65,536 actions produced a 1.75 MiB checkpoint, three log GETs, 127 ms of open and planning, and a 63.8 MiB WASM heap.
- 16,384 actions cost about the same in a classic checkpoint (`actions-16384`), a V2 inline checkpoint (`sidecars-0`) or 1–16 sidecars. 64 sidecars added 64 GETs and about 26 ms over 4 sidecars.
- Each tail commit costs one GET; 200 tail commits took 202 log GETs. 520 tail commits exceed the facade's default `PrimeLimits` of 512 log files. The facade rejected that read before fetching any log object; its only request was the `_last_checkpoint` probe.

## Matched #148 and #165

Every add in these tables is a 1,024-row file. #148 has no Delta-statistics file skipping, so it can read only tables whose adds all exist. #148 fetches its manifest and every listed object whole before Rust opens the table. #165 primes only the log objects and range-reads data. The two engines differ in every layer: transfer model, Kernel fork, DataFusion version, admission budgets and worker stack. These rows compare outcomes and costs; they do not estimate the effect of any single change.

| Table | #148 outcome | #148 GETs / KiB | #165 GETs / KiB | #148 cold stage / open / done ms | #165 cold open+plan / done ms | #148 warm reopen done ms | #148 query-only ms | #165 warm done ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| scan-s full | pass | 9 / 5,316.8 | 25 / 3,194.7 | 140.2 / 349.9 / 382.1 | 9.9 / 43.2 | 374.3 | 10.6 | 35.5 |
| scan-s rows | pass | 9 / 5,316.8 | 9 / 145.0 | 145.2 / 354.8 / 387.1 | 9.4 / 14.2 | 357.7 | 3.7 | 13.0 |
| scan-s sel | pass | 9 / 5,316.8 | 9 / 145.2 | 139.3 / 343.2 / 373.1 | 10.4 / 16.1 | 363.4 | 5.1 | 12.7 |
| scan-l full | #148 staging cap: >7 MiB | 4 / 15.2 | 81 / 78,757.0 | – / – / – | 10.7 / 323.5 | – | – | 304.2 |
| scan-l rows | #148 staging cap: >7 MiB | 4 / 15.2 | 9 / 414.9 | – / – / – | 14.7 / 25.2 | – | – | 16.2 |
| scan-l sel | #148 staging cap: >7 MiB | 4 / 15.2 | 9 / 685.9 | – / – / – | 11.4 / 19.2 | – | – | 14.7 |
| pidx-hist full | pass | 3 / 650.3 | 6 / 649.9 | 21.3 / 89.2 / 124.9 | 12.9 / 22.9 | 111.6 | 8.2 | 13.3 |
| pidx-hist sel | pass | 3 / 650.3 | 7 / 42.9 | 19.2 / 86.2 / 115.9 | 10.0 / 15.0 | 108.4 | 8.0 | 11.8 |
| m-actions-4 | pass | 6 / 109.7 | 7 / 18.3 | 6.8 / 73.5 / 100.3 | 10.5 / 17.0 | 98.3 | 4.4 | 12.1 |
| m-actions-16 | pass | 18 / 402.0 | 7 / 19.3 | 20.8 / 164.6 / 190.6 | 11.6 / 17.5 | 188.2 | 5.1 | 13.9 |
| m-actions-32 | pass | 34 / 791.6 | 7 / 20.6 | 42.8 / 277.4 / 303.2 | 10.4 / 17.2 | 304.5 | 5.7 | 11.8 |
| m-actions-48 | #148 Kernel admission: TaskStateBytes (100,947,353 > 100,662,830) | 50 / 1,181.2 | 7 / 21.9 | – / – / – | 9.6 / 15.3 | – | – | 13.6 |
| m-actions-60 | #148 Kernel admission: TaskStateBytes (113,759,256 > 100,662,830) | 62 / 1,473.4 | 7 / 22.8 | – / – / – | 11.5 / 17.2 | – | – | 12.2 |
| m-actions-64 | #148 staging cap: >64 objects | 1 / 8.9 | 7 / 23.4 | – / – / – | 9.8 / 14.3 | – | – | 19.4 |
| m-tail-1 | pass | 7 / 110.0 | 8 / 18.4 | 11.6 / 86.6 / 112.0 | 11.2 / 17.4 | 105.7 | 3.9 | 11.9 |
| m-tail-2 | pass | 8 / 110.3 | 9 / 18.5 | 10.2 / 86.5 / 111.9 | 11.5 / 16.0 | 105.9 | 3.4 | 13.6 |
| m-tail-4 | #148 Kernel admission: TaskStateBytes (101,208,248 > 100,662,830) | 10 / 110.9 | 11 / 18.8 | – / – / – | 11.3 / 16.0 | – | – | 12.6 |
| m-tail-8 | #148 Kernel admission: TaskStateBytes (148,072,164 > 100,662,830) | 14 / 112.0 | 15 / 19.4 | – / – / – | 11.9 / 16.6 | – | – | 14.9 |
| m-tail-32 | #148 Kernel admission: MetadataAllocatedBytes (243,040,220 > 100,662,830) | 38 / 119.0 | 39 / 22.8 | – / – / – | 23.9 / 29.3 | – | – | 22.7 |
| m-tail-58 | #148 Kernel admission: MetadataAllocatedBytes (561,472,484 > 100,662,830) | 64 / 126.5 | 65 / 26.5 | – / – / – | 29.4 / 34.4 | – | – | 33.8 |
| m-tail-60 | #148 staging cap: >64 objects | 1 / 9.5 | 67 / 26.8 | – / – / – | 33.2 / 37.8 | – | – | 32.2 |
| m-adds-tail-6 | pass | 9 / 158.7 | 8 / 18.6 | 11.2 / 99.1 / 123.9 | 11.1 / 16.9 | 119.7 | 4.0 | 14.9 |
| m-adds-tail-8 | #148 Kernel admission: TaskStateBytes (101,142,350 > 100,662,830) | 11 / 207.4 | 8 / 18.8 | – / – / – | 11.2 / 16.1 | – | – | 13.4 |
| m-adds-tail-12 | #148 Kernel admission: TaskStateBytes (134,259,004 > 100,662,830) | 15 / 304.8 | 8 / 19.1 | – / – / – | 11.9 / 16.9 | – | – | 14.4 |
| m-adds-tail-16 | #148 Kernel admission: TaskStateBytes (176,563,764 > 100,662,830) | 19 / 402.2 | 8 / 19.4 | – / – / – | 10.7 / 15.5 | – | – | 13.6 |
| m-sidecars-0 | pass | 18 / 403.6 | 7 / 20.9 | 21.0 / 167.1 / 192.8 | 11.5 / 16.4 | 189.6 | 5.5 | 13.0 |
| m-sidecars-1 | pass | 19 / 410.0 | 8 / 27.0 | 24.0 / 178.5 / 205.6 | 13.9 / 19.2 | 204.2 | 4.7 | 14.8 |
| m-sidecars-4 | pass | 22 / 431.9 | 11 / 48.3 | 22.5 / 171.4 / 196.9 | 13.3 / 19.1 | 201.4 | 4.4 | 15.1 |
| m-sidecars-8 | #148 Kernel admission: WorkUnits (4,518,761 > 4,000,000) | 26 / 461.0 | 15 / 76.5 | – / – / – | 15.4 / 20.7 | – | – | 17.4 |
| m-sidecars-16 | #148 Kernel admission: WorkUnits (4,518,761 > 4,000,000) | 34 / 519.0 | 23 / 132.6 | – / – / – | 22.0 / 26.9 | – | – | 23.2 |
| actions-4 | #148 reads every live add (no stats skipping) | 4 / 102.6 | 8 / 33.0 | – / – / – | 11.5 / 18.9 | – | – | 16.5 |

The largest input #148 completed on each axis, and the first rejection the corpus reached:

| Axis | Largest #148 pass | First #148 rejection | #165 |
| --- | --- | --- | --- |
| Checkpoint adds, no tail | 32 | 48: `TaskStateBytes` 100,947,353 > 100,662,830 | all 64; 65,536 with phantoms |
| JSON tail commits after 4 adds | 2 | 4: `TaskStateBytes` 101,208,248 > 100,662,830 | all 60; 200 with phantoms; 520 hits the 512-file prime cap |
| Adds with one tail commit | 6 | 8: `TaskStateBytes` 101,142,350 > 100,662,830 | all 16 |
| Sidecars for 16 adds | 4 | 8: `WorkUnits` 4,518,761 > 4,000,000 | all 16; 64 with 16,384 phantom adds |
| Objects | 33 (`m-actions-32`) | 65: staging cap, before any object transfer | 522-object table rejected at 512 log files |
| Bytes | 5.2 MiB (`scan-s`) | `scan-l`: 7 MiB staging cap after 15.2 KiB of manifest and log transfers | 98.9 MiB table; 78.7 MiB of live data scanned |
| Stats-excluded add | none | `actions-4`: opens, then fails fetching a phantom's footer | never requests it |

Apart from the 65-object tables and `scan-l`, Kernel admission rejected every failing #148 case before a staging cap applied. Each admission rejection happened during open, after #148 had staged every manifest object, and the receipts include those transfers.

#148 completed 14 matched reads. On those, it transferred between 1.0× (`pidx-hist full`, where both engines read the whole file) and 38.5× (`m-actions-32`) the bytes #165 transferred. The large ratios come from selective reads over several files: #148 stages every file whole, while #165 range-reads one. Full scans need fewer #148 requests (9 against 25 for `scan-s full`), because #148 fetches each object in one GET while #165 issues three metadata GETs per file.

## Kernel placement change, before and after

`r165-nullmask` (#165 `c16c13b`) and `r165` (#165 head) link the same consumer lock except for Kernel and its derive crate. Unlike the #148 comparison, this one changes a single input. Across all 53 groups and all three browsers, both modules produced identical request multisets, byte attribution, outcomes and IPC SHA-256, including the `tail-520` rejection. The new check reads one leaf under `add` and `remove` from the checkpoint file during sidecar discovery. Checkpoints are primed whole, so the check adds no requests.

No timing difference is resolvable on this host. The pooled geometric mean of head / null-mask warm completion is 1.015 over 10 V2-checkpoint cases (per-case 0.86–1.10) and 1.018 over 42 classic cases (0.86–1.41). Each Chromium pass alone gave 0.98–1.03 (V2) and 1.01–1.05 (classic), while single cases ranged from 0.49 to 2.53 within one pass.

## Measured issue: priming transfers the whole manifest log

`facade_query` primes every log object the host lists before Kernel selects a log segment. For an exact version, it therefore transfers commits and checkpoints that the read never uses. `history-200` has 200 commits and a checkpoint every 20 versions. Reading version 105 needs only checkpoint 100 and commits 101–105.

`segment.py` is a host-side selection. It keeps the newest checkpoint at or below the requested version and the commits after it, up to that version. It keeps every sidecar, because sidecar names need not identify their checkpoint, and passes data objects through. The engines and modules are unchanged; only the manifest passed by the host differs. Every receipt set keeps the original full-manifest baseline next to the segment variant.

| Table | Query | Engine | Manifest objects full → segment | Log GETs | Log KiB | Warm prime (#148: stage) ms | Warm done ms | Same IPC |
|---|---|---|---|---|---|---|---|---|
| history-200 | sel | r165 | 210 → 7 | 210 → 7 | 231.5 → 17.8 | 47.1 → 3.5 | 60.4 → 15.9 | yes |
| scan-l | full | r165 | 12 → 11 | 4 → 3 | 13.5 → 13.0 | 2.0 → 3.1 | 304.2 → 321.8 | yes |
| scan-l | sel | r165 | 12 → 11 | 4 → 3 | 13.5 → 13.0 | 2.5 → 2.4 | 14.7 → 15.1 | yes |
| scan-s | full | r165 | 8 → 7 | 4 → 3 | 13.1 → 12.7 | 2.2 → 1.9 | 35.5 → 31.9 | yes |
| scan-s | sel | r165 | 8 → 7 | 4 → 3 | 13.1 → 12.7 | 2.0 → 2.0 | 12.7 → 13.9 | yes |
| scan-s | full | p148 | 8 → 7 | 3 → 2 | 13.1 → 12.7 | 135.2 → 133.6 | 374.3 → 369.4 | yes |
| scan-s | sel | p148 | 8 → 7 | 3 → 2 | 13.1 → 12.7 | 132.8 → 129.0 | 363.4 → 355.0 | yes |

The segment variant returned the same IPC bytes in every case, in all three browsers. On `scan-s` and `scan-l` it drops only the version 3 commit (473 and 476 bytes), and the timing changes there are noise. #148 cannot run `history-200`: its phantom adds need statistics skipping, and the full manifest exceeds the 64-object cap. The remaining rows are in `evidence/summary.md`.

## Other observations

- In Chromium, the first run after compiling a module (module-cold) took 156 ms for #165 and 214 ms for #148. Later cold #165 runs on the same small table took about 15–17 ms. `WebAssembly.compile` of the 123 MB #165 module took about 70 ms in Chromium, which compiles function bodies lazily, so the first run pays the deferred work. The same call took 1.3–1.7 s in Firefox and about 0.3 s in WebKit.
- #148's query-only reads on an already open table took 3.4–10.6 ms, faster than either engine's open. The #165 proof API has no session to reuse, so its warm reps reopen and re-prime.
- On the staged path, #148 reports zero for every scan metric (`files_touched`, `bytes_fetched`, `row_groups_touched`); those counters instrument its HTTP scan path. The server receipts are the byte evidence for both engines.

## Host load

| Browser | Version | Module compile ms | Reps | Load1 min / median / max | Foreign CPU % median / p90 / max | Reps with >200% foreign CPU |
|---|---|---|---:|---|---|---:|
| chromium | 143.0.7499.4 | r165 68, r165-nullmask 67, p148 41 | 1,215 | 50.1 / 78.3 / 168.7 | 1,106 / 1,277 / 1,427 | 1,215 |
| firefox | 144.0.2 | r165 1,733, r165-nullmask 1,275, p148 392 | 146 | 37.0 / 40.5 / 59.6 | 1,059 / 1,250 / 1,357 | 146 |
| webkit | 26.0 | r165 315, r165-nullmask 322, p148 176 | 146 | 59.6 / 64.7 / 71.3 | 1,137 / 1,266 / 1,401 | 146 |

Every timing slot overlapped heavy work by other sessions. Load averages ranged from 37 to 169 on 16 cores, and in every rep, processes outside the campaign used a median of about 11 cores. Other sessions' browser processes were also among the four busiest foreign processes before or after 268 of 1,215 Chromium reps, 50 of 146 Firefox reps and 45 of 146 WebKit reps: headless Chromium, Firefox content processes and WebKit content processes. macOS launches WebKit content processes outside the runner's process tree, so some WebKit reps may count their own content process as foreign. The advisory lock kept this campaign's browser blocks from overlapping each other; during development, the Firefox pass waited 37 s for the Chromium block. No other workload took the lock. Read the timings as contended upper bounds, good for order-of-magnitude comparison. Bytes, requests and results do not depend on load: all 160 groups matched across reps, passes and browsers.

## Evidence and verification

| File | Contents | SHA-256 |
| --- | --- | --- |
| `evidence/deterministic.json` | 160 groups: outcome, IPC SHA-256, request signature, bytes and requests per class, data byte attribution, row groups touched | `fe38e958120537b7c99774443fc899ed7c6f5c6a224f47523e1600ad31683a37` |
| `evidence/timings.json` | Median timings per group, browser and rep kind, plus host load per browser | `2ad4d9791d076669f0f6d57b6affb484c0917c4503d736bd9b709ff26462280b` |
| `evidence/summary.md` | The tables above, plus one row per group with cold and warm open, first result and completion | `d0fd0e498e8de6f7a555b3c8f9ce2ba6ef1022cd8600b60e4e166646dbacefb7` |
| `evidence/scale-receipts.tar.gz` | All 1,507 rep receipts with full request traces and host samples, run metadata and logs for the four passes, and 24 unique IPC streams named by SHA-256 | `b46834315868f6dc6e1216872d86ec7d59a588961c8457b440fc7376673ac0d6` |

To inspect one rep's request trace:

```sh
tar -xOzf poc/roeap-browser/scale/evidence/scale-receipts.tar.gz ./chromium-1/runs.jsonl |
  jq -c 'select(.engine == "r165" and .table == "pidx-hist" and .query == "sel" and .rep == "cold") | .trace'
```

Run every command from the worktree root. You need uv, Python 3.11, and the Playwright 1.61.0 browsers from the parent README. First stage the three modules. Build the #165 modules with `poc/roeap-browser/build.sh --semantic` and `--fixed`; the #148 module is `apps/axon-web/src/wasm` from an `8d52f15` checkout after `npm run build:wasm`. `stage-pkgs.sh` copies the modules into `.proof/scale/pkgs` and refuses any module whose bytes do not match.

```sh
poc/roeap-browser/scale/stage-pkgs.sh .proof/pkg-semantic .proof/pkg-fixed "$AXON_148/apps/axon-web/src/wasm"
uv run --python 3.11 poc/roeap-browser/scale/generate.py
```

**Deterministic verification.** This regenerates and checks every fixture, then reruns one cold rep of every case in Chromium. It compares outcomes, decoded-result digests, request signatures and byte attribution with the committed record, and exits nonzero on any drift. The output directory must not exist. Add `firefox webkit` after `chromium` to cover all three browsers.

```sh
uv run --python 3.11 poc/roeap-browser/scale/generate.py --check &&
uv run --python 3.11 poc/roeap-browser/scale/campaign.py --browser chromium --cold-only --out .proof/scale/verify &&
uv run --python 3.11 poc/roeap-browser/scale/report.py .proof/scale/verify --check poc/roeap-browser/scale/evidence/deterministic.json
```

Run on 2026-12-06 against the committed record, this printed `41 tables match fixtures.lock.json` and `143 groups checked against poc/roeap-browser/scale/evidence/deterministic.json: 0 drifted, 0 inconsistent, 0 mismatched`, then exited 0. The check covers every group except #148's 17 query-only groups, which `--cold-only` does not run.

To reproduce the full campaign and the reduced records:

```sh
for i in 1 2 3; do
  uv run --python 3.11 poc/roeap-browser/scale/campaign.py --browser chromium --out .proof/scale/final/chromium-$i
done
uv run --python 3.11 poc/roeap-browser/scale/campaign.py --browser firefox webkit --cold-only --out .proof/scale/final/ffwk
uv run --python 3.11 poc/roeap-browser/scale/report.py .proof/scale/final/chromium-{1,2,3} .proof/scale/final/ffwk \
  --write poc/roeap-browser/scale/evidence
```

## Not covered

- The server is loopback HTTP/1.1 with caching disabled, so the timings include no network latency, bandwidth limit or HTTP cache. Request counts and bytes carry over to real networks; elapsed times do not.
- #148 ran through a transcription of its staging step, not through the SDK worker, child worker or production bundle.
- The corpus contains no partitioned, deletion-vector, multi-part checkpoint or column-mapped tables. Cloud credentials, writes and concurrent queries are also out of scope.
- `segment.py` is a host-side selection used by this harness. Neither engine nor any Axon host package changed.
