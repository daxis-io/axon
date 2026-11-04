# Portable canonical checkpoint candidate — November 4, 2026 UTC

The integration candidate resolves and builds from a clean checkout using
canonical Git source identities. Exact unpublished objects were bootstrapped
from verified bundles. **Public fetchability remains blocked on publishing the
two candidate refs below.** No remote branch or cloud mutation was performed.

## Source changes

- Axon `844962c1432adf1b66338ffca6e33bd2aa32e96c` replaces the four sibling dependencies with full Git revisions.
- Adapter `8b31fdbb0d876b63d6aa0071ac44a653b2d51f8c` replaces its three external Kernel/executor
  patches with the same Kernel Git revision and records their sources in its lock.
- Kernel remains `f08a97442b4a67c9d9252d776cacc6bce1e50227`.
- Every selected package version and lower-stack patch entry remains unchanged.
  Arrow/Parquet stays `e95302d431a14e3980fb75f5bdd26eb02e4b7a85`, object_store
  `98d8d82931cee1861bd500f2a09058ff31123c8a`, and DataFusion
  `5791b64dd7ce8e72654f99534d3d8d9dacc41b6b`. Their public `axon/native-stack`
  refs were verified. The existing policy was reconciled to these actual pins;
  the verifier itself was not changed. No runtime Rust source changed.

## Functional gates

| Gate                                                                      | Result                                                                 |
| ------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| Clean-checkout metadata and source isolation                              | Passed: all 19 path packages inside clean clone; no source overrides   |
| Kernel/derive/executor/adapter Git source unification                     | Passed: one selected source for each package                           |
| Checkpoint native tests from clean clone                                  | Passed: 11/11                                                          |
| Adapter cancellation/replay tests with Git-pinned Kernel                  | Passed: 3/3                                                            |
| Fresh WASM build from clean clone                                         | Passed: Rust 1.97.0 dev profile                                        |
| Served browser matrix                                                     | Passed: 54/54; Chromium, Firefox, persistent WebKit; zero skips/flakes |
| TypeScript and targeted ESLint after generating bindings                  | Passed                                                                 |
| Existing pin-verifier regression suite                                    | Passed                                                                 |
| Five-repository pin policy using local bundle surrogates                  | Passed; not a public-remote result                                     |
| Unmodified real-remote pin policy                                         | Failed at missing Kernel candidate ref                                 |
| Final adapter public commit lookup                                        | Not found: GitHub API422 for the pinned adapter revision               |
| Public-only resolution with an empty Git cache                            | Pending publication                                                    |
| Optimized latency, process memory, maximum turn and release qualification | Untested                                                               |

The clean clone used cached registry/Node dependencies and exact Git objects
previously fetched from bundles. Its metadata command used neither Git URL
rewrites nor Cargo source overrides. Nested executor discovery and the resulting
Git identities were verified. This proves clean-location graph/build viability,
not dependency availability on the public internet.

All three browsers completed the valid 32-action control in 86 checks, then
cancelled the same-name replacement through the SDK at check 43. Each returned
one cancellation error, retained the old rows and recovered on the next open.
Only output retention was changed for storage: successful-case profiles were
removed by the test runner; failures and JSON attachments remain retained.

## Evidence

Evidence root: `target/portable-pins-20261104T034834Z/`.
`portable-build-and-gates.json` binds source revisions, graph checks, artifacts,
browser outcomes and scope. Logs retain initial resolution failures and the
real-remote rejection. The first TypeScript attempt preceded binding generation;
the ordered rerun after generation passed. Both integration worktrees and the
clean source clone are preserved. Only the explicitly approved shared incremental
cache was removed after a fresh no-open-files check, reclaiming
1,094,971,392 bytes. Source, compiled dependencies,
binaries and retained evidence were preserved.

| Artifact       | Bytes       | SHA-256                                                            |
| -------------- | ----------- | ------------------------------------------------------------------ |
| served_wasm    | 82,502,361  | `b422eecc4bef7a2b7c22440f44f55380b83d251d8f6e7683f88ff19158e5b4c2` |
| glue_js        | 43,380      | `58e468f067bbf9a21975fa384888663584c81fdb03d7d8792dedefbcb178c5c0` |
| browser_report | 522,293     | `627acb9606233bfee41ca4af1e9460aa95ada562f8912dc9708756df2dc23c11` |
| kernel_bundle  | 226,098,193 | `e0f5a08260aebe95e23b18ce1ba18ca4c7414a2fa265f6b92def50fa89f83685` |
| delta_bundle   | 17,513,719  | `d94e31f84a016f89984a7e3be6f4677337863f721783ffdd65a0e325ce0a0448` |

## Publication checkpoint

These are proposed new refs, not published refs. Refuse publication if a target
already exists. No Axon push, PR update or main-branch update is included.

| Repository      | New ref                                                   | Exact commit                               |
| --------------- | --------------------------------------------------------- | ------------------------------------------ |
| delta-kernel-rs | `refs/heads/candidate/canonical-checkpoint-20261104`      | `f08a97442b4a67c9d9252d776cacc6bce1e50227` |
| delta-rs        | `refs/heads/candidate/browser-cancellation-pins-20261104` | `8b31fdbb0d876b63d6aa0071ac44a653b2d51f8c` |

After explicit approval: publish those exact commits, rerun the unmodified real-
remote policy check, then resolve the dependency graph with an empty Git cache
and no bundle rewrites. Keep any existing failed/publication-pending receipts.
The other session's qualification source/artifact pins remain separate.

The new event-loop yields still need matched optimized latency measurement.
Cancellation remains cooperative within each synchronous decoder/staging or
conversion segment; no wall-clock bound or higher admission cap is claimed.
