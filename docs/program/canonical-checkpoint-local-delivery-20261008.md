# Canonical browser checkpoint local delivery — October 8, 2026

**Scoped local review candidate delivered. Independent correctness review approved.**
Kernel owns checkpoint selection and materialization. Axon owns browser access, budgets,
cancellation, registration, and delivery. Failed or precommit cancelled same-name replacement
keeps the previous table usable; successful registration is the commit point. Staged stores are
released on failure, disposal, replacement, and session teardown. Brokered discovery remains
typed unsupported. No `active_files` shortcut or parallel replay engine was added.

## Exact identities

| Item | Identity |
| --- | --- |
| Axon source DCO commit | `0d9501b521752dc0fa8a169333c55d9fd359149b` — six paths |
| Kernel source DCO commit | `7be1497496c013b95de809d5b39d351bdbcfd27f` — four paths |
| Prior Kernel lock repair | `c95b1e036f35f7c5c7031f06e31cb012a86b67f4` |
| Reviewed source manifest, 3,454 files | `cde7eb80f7d03dba14e25506c10abfc8b067a799c216e221fad6c989ed8cac59` |
| Raw WASM SHA-256 | `dc9b93f00dcf2abd5167082b61b0246f0dba8cde70c40325eaa133b0507c4eaa` |
| Served WASM SHA-256, 95,494,607 bytes | `bcfe534b1ac3f4e7c68d434be412e114936351a7af14ce900348b2d85cc6a4d2` |
| Generated JS SHA-256 | `f2773c31d45e7936836e2f746a41a7a027a5bd9c5c620186b08cb1af4fcfde2b` |
| Generated artifact archive SHA-256 | `117a7f8911851545b064fa13b4f28f4c6476a203693e40e699a1eccb73899d23` |
| Fixture receipt SHA-256, 91 objects verified | `aa751b149e3f6ad9d90218320ea90eabdda8e5d8a5d0dc8ec8e139c613bb2743` |

Evidence is retained at `target/checkpoint-lifecycle-20261008T183343Z/` in this worktree:
`source-reviewed-manifest.json`, `reviewed-artifacts.json`, `fixtures-final.json`,
`host-evidence/`, `browser-macos-final-source.json`, `independent-ipc-final.json`,
`public-final-validation.json`, `independent-review-final.md`, and `gates-final.json`.
Source bytes still match the reviewed manifest after the commits; the manifest's recorded heads
are the snapshot parents, with the new commit binding in `commits-source-preservation.json`.

Refreshed GitHub main remains `a04309bbc447214e618f2344c96c67218c3207a1`.
PR #135 remains open/conflicting: head `aa9286e70bdb8a7ed9a9a44cc70d4f9babb0e41f`,
base `f67d6b7c6bbf4799f8df1846ec499b99e1d7e214`. Fork revisions are DataFusion
`5791b64dd7ce8e72654f99534d3d8d9dacc41b6b`, Arrow/Parquet
`e95302d431a14e3980fb75f5bdd26eb02e4b7a85`, and object_store
`98d8d82931cee1861bd500f2a09058ff31123c8a`.

## Verification gates

| Gate | Outcome | Evidence and scope |
| --- | --- | --- |
| Affected unit/type/lint/format | **passed** | 116 tests; TypeScript, ESLint, Prettier and configured nightly Rust formatting |
| Axon native | **passed** | POC 28/28; session 27/27 |
| Standalone Kernel under `--locked` | **passed** | 4,537 passed; 38 ignored |
| Executor under `--locked` | **passed** | 306/306 |
| Scoped Kernel/executor Clippy and docs | **passed** | Both Clippy runs use `-D warnings`; all four commands exit zero |
| Fresh WASM | **passed** | Rust 1.97.0; wasm-bindgen 0.2.118; actual target resolved through Cargo metadata |
| Served local fixtures | **passed** | macOS Chromium, Firefox, persistent WebKit: 51/51; zero skips/flakes; frozen source and assets |
| Ordered IPC/schema/nullability | **passed** | PyArrow 22 independently decoded 93 results against fixture literals and metadata |
| Cancellation/errors/no fallback | **passed** | Missing/corrupt/replaced objects, malformed inline actions, precommit cancellation, late results, previous-table recovery |
| Public S3 functional query | **passed** | Fresh Chromium/Firefox: one query each, rows `[7,B,70]`, `[8,B,80]`, `[9,D,90]`, `[10,D,100]`; no fallback/runtime errors |
| Independent correctness review | **passed** | No material finding in the serialized browser scope |
| Retained Linux browser trial | **failed** | 50/51; persistent WebKit first test readiness poll timed out; preserved without relabeling |
| Brokered discovery product support | **blocked** | Owner contract needs bounded paging, execution-bound cursors, strong object-version identity |
| Immutable public-fixture provenance | **untested** | Query receipts do not export the complete provider ETag/version list |
| Full-stack baseline / matched performance / K2–K5 | **untested** | Separate program |
| Release / publication / deployment / production routing | **untested** | No boundary crossed |

Native/WASM checks used the explicitly authorized retained Linux host and dedicated proof
targets, two Cargo jobs, offline locked graphs, and reduced test/release debug information.
Kernel features were `operation-tasks,declarative-plans,arrow-only,arrow-expression,arrow-59,vendored-protoc`.
The final macOS matrix used a measured 2 GiB output cap and 1 GiB reserve after the previous
matrix measured 1.6 GiB; cold build capacity remained insufficient locally. The host
`i-0686fd90840b8a75d` was requested to stop before its deadline and subsequently verified stopped;
its automatic stop schedule deleted itself. Private build transfer used only the approved bucket
and run prefix. All 104 exported host receipts are hash verified; archive SHA-256 is
`bbf62b2c7eb7344a625cf11647ae86641869813a7f317c40325498c17beabad8`.

## Lock repair, preservation, and limits

The original `checkpoint-public-product-20260930T033926Z/partitioned-final-validation.json`
and failed `--locked` receipt remain intact. The prior lock repair added only 43 root and 15
executor unused-patch records, with zero selected-package changes. Root/executor lock hashes
remain `5d31d6ea0ea57339e9642be0f3dada6753e75fdfeb361c1bfb310538bc3f0fa2` and
`55809dfc595c9bd1a97be89109e26b0aac0bb520dda46706560f27866beeaccd`.
This delivery added the missing test initializer and fixed partition-owner overflow before
element access; no dependency upgrade was made. Failed retention, compile, bounds, lint,
shim, and browser trials are retained.

Root branch/HEAD remain `harness/codex-team-integration` /
`b88fbd44b329584b19682bcac5dc0a1a909a3e1e`; five Finder metadata paths are now dirty and
preserved. The unrelated Axon OPFS test is unchanged and excluded. Kernel is clean.
The required delta-rs overlay stays at `b9c16f1e0aa695fe209cd6feb23e570a27dc64e6` with its
four original dirty paths unchanged. Sealed evidence, 481 Phase D files and 30,317 inventoried
receipts/artifacts were preserved. This graph remains a local composition.

Nonblocking review follow-up: synthetic/nonbrowser feature-list and configuration-map accessors
can iterate before full owner admission; browser reachability has not been demonstrated.
Cancellation proof covers the commit boundary, not responsiveness during synchronous WASM.
Native concurrent clone mutation and ordinary-over-canonical replacement semantics are outside
this serialized checkpoint slice. Browser spill/full external-memory qualification remains open.

## Ordered continuation queue — separate boundaries

1. Full-stack baseline acceptance, then matched end-to-end performance and K2–K5 evidence.
2. Upstream fork acceptance/pins and disposition of stale/conflicting PR #135.
3. Page-index v2 public-fixture qualification with immutable provider identities.
4. Daxis/Arco external-engine proof under separately admitted provider/deployment authority.
