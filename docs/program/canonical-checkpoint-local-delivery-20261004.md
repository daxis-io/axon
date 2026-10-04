# Canonical checkpoint local review packet — October 4, 2026

**Review candidate; completion blocked. Independent correctness review requests changes.**
The SDK → coordinator → child worker → Kernel/DataFusion path is preserved. Kernel selects
checkpoints; Axon admits browser access and budgets, cancellation, and result delivery.
Brokered discovery remains typed unsupported pending bounded paging, execution-bound cursors,
and strong object-version identity from the grant-service owner.

## Exact source and artifacts

| Item                               | Identity                                                                     |
| ---------------------------------- | ---------------------------------------------------------------------------- |
| Axon candidate DCO commit          | `38e58ddf46fde616cd7797fabac47c278e5a0956`                                   |
| Kernel candidate DCO commit        | `5d0c6e24d9bce775472be95ed1e91ff445e37396`                                   |
| Kernel lock repair DCO commit      | `c95b1e036f35f7c5c7031f06e31cb012a86b67f4`                                   |
| Preserved clean root               | `harness/codex-team-integration`, `b88fbd44b329584b19682bcac5dc0a1a909a3e1e` |
| Refreshed GitHub main              | `a04309bbc447214e618f2344c96c67218c3207a1`                                   |
| Required retained delta-rs overlay | HEAD `b9c16f1e0aa695fe209cd6feb23e570a27dc64e6`; four dirty paths unchanged  |
| Retained browser WASM SHA-256      | `38de36e58941672f0ed3f0c879b7c855a19e49072666a023c4d1fbf67237412b`           |
| Retained browser JS SHA-256        | `9485e050ea9f34dbec225270c81ce1ad91dc2c113bf732de72abe5c29f91849f`           |
| Candidate source manifest SHA-256  | `ee4bad07a09741e652973f292d096cbe50c5066b67659b67f8373a42628d559e`           |

Evidence is in `target/checkpoint-local-delivery-20261004T175319Z/` in this worktree.
`source-manifest-final.json` binds 202 committed candidate paths and the retained dependency
overlay. `wasm-before.json` binds all four generated assets. Those assets predate the malformed
V2 Rust correction; they are not builds of the final source. The retained fix6 manifest
originally matched all 184 source files; current differences are recorded separately.

Fork pins were verified: DataFusion `5791b64dd7ce8e72654f99534d3d8d9dacc41b6b`,
Arrow/Parquet `e95302d431a14e3980fb75f5bdd26eb02e4b7a85`, object_store
`98d8d82931cee1861bd500f2a09058ff31123c8a`. PR #135 remains open and conflicting,
head `aa9286e70bdb8a7ed9a9a44cc70d4f9babb0e41f`; its old green checks do not qualify this source.

## Changes and preservation

Fixed negative exact-version aliasing, fixture URL/ETag authority escape, digest terminal
classification, and raw/encoded request budget mismatch. Added independent partitioned fixture
coverage, cancellation recovery and late-result checks, captured IPC, and a malformed V2
regression. The Rust correction rejects a present inline action with a null path beside sidecars.

Standalone root/executor locks now record 43/15 unused fork patches. There are zero selected
package additions, removals, or changes relative to the pre-repair locks. Their final hashes are
`5d31d6ea0ea57339e9642be0f3dada6753e75fdfeb361c1bfb310538bc3f0fa2` and
`55809dfc595c9bd1a97be89109e26b0aac0bb520dda46706560f27866beeaccd`.

Initial dirty paths, patches, archives, locks, writers, and fixture identities are retained.
All 481 sealed Phase D files and 30,317 inventoried retained receipts/artifacts matched afterward.
The unrelated dirty OPFS test is excluded and unchanged. The four delta-rs overlay paths are
unchanged and archived; this remains a local composition, not a portable upstream pin packet.
The DF55 prerequisite disables browser spill integration; external-memory qualification is open.

## Gates

| Gate                                          | Outcome      | Evidence / limit                                                                                                                           |
| --------------------------------------------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Affected unit checks                          | **passed**   | 116 tests, `unit-complete.log`                                                                                                             |
| TS compile, lint, format, diff hygiene        | **passed**   | `*-complete.json`; both worktree diff checks                                                                                               |
| Configured nightly Kernel/executor formatting | **passed**   | `*-nightly-format-green.json`; prior failures retained                                                                                     |
| Standalone lock resolution                    | **passed**   | Offline `--locked` cargo tree, root and executor                                                                                           |
| Final Chromium/Firefox local positives        | **passed**   | 30 cases; frozen source/artifact hashes in `browser-final-positive-authorized-source.json`                                                 |
| Ordered IPC rows, schema, nullability         | **passed**   | PyArrow 22 decoded 62 queries against pinned literals/metadata, `independent-ipc-final.json`                                               |
| Cancellation and late results                 | **passed**   | One error terminal, no late opened result, same-worker recovery; before-WASM cancellation only                                             |
| Retained three-browser functional matrix      | **passed**   | Earlier October 4 receipt: 39 cases including persistent WebKit; predates new partition/budget/Rust changes                                |
| Final persistent WebKit                       | **blocked**  | Physical capacity below retained 12 GiB floor                                                                                              |
| Malformed V2 rejection on retained WASM       | **failed**   | Incorrect open reproduced in `malformed-inline-red.json`; source fix unbuilt                                                               |
| Fresh native facade, Kernel, executor, WASM   | **blocked**  | Capacity below 23 GiB cold-build floor; no compilation started                                                                             |
| Required Kernel Clippy/doc checks             | **blocked**  | Same capacity constraint; not run                                                                                                          |
| Corrected-source served-browser matrix        | **blocked**  | Requires fresh WASM, malformed green, and all three browsers                                                                               |
| Public S3 functional recheck                  | **passed**   | Chromium/Firefox each one query; ordered rows, fresh success, zero fallback/runtime errors, `public-final-source.json`; retained WASM only |
| Corrected-source public S3 qualification      | **blocked**  | Requires repaired-source artifact; availability was verified read only                                                                     |
| Independent correctness approval              | **failed**   | Changes requested; `independent-review.md`                                                                                                 |
| Brokered discovery exclusion                  | **passed**   | Typed unsupported; unbounded grant list never becomes discovery authority                                                                  |
| Matched performance / baseline K2–K5          | **untested** | Separate program; functionality establishes neither                                                                                        |
| Release / publication / deployment            | **untested** | No push, PR mutation, merge, fixture publication, cloud change, or deployment                                                              |

## Required continuation within this slice

1. Supply build capacity or authorize a specific alternative build host. Preserve all retained
   targets. Exact blocked commands are recorded in `rust-capacity-gates.json`.
2. Decide same-name failed/cancelled replacement behavior: keep the previous table until success,
   or invalidate consistently at replacement start. SDK and worker state must agree at every phase.
3. Fix unbounded per-root staged-store retention with the selected replacement lifecycle. Clear
   owned stores, JSON authority and Parquet factory references on failure/cancel/dispose; prove
   bounded retention across repeated distinct-root attempts and recovery.
4. Compile and test the corrected native/Kernel/executor source, generate fresh WASM into a fresh
   artifact directory using the actual Cargo target path, bind source/artifact hashes, and run the
   full 48-case fixture matrix including malformed rejection in Chromium, Firefox, and persistent
   WebKit. Run required Clippy/docs and repeat the public query if available. Refresh independent
   review before claiming delivery.

## Separate continuation queue — not started

1. Full-stack baseline acceptance, then matched end-to-end performance with request/byte evidence.
2. Upstream fork acceptance/pins and the stale, conflicting PR #135 disposition.
3. Page-index v2 public-fixture qualification under its fixture/provider authority.
4. Daxis/Arco external-engine proof with separately admitted provider/deployment boundaries.
