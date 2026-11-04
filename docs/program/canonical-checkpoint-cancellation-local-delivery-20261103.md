# Canonical checkpoint cancellation local delivery — November 3, 2026

The cancellation and admission follow-up is committed locally and freshly
validated against the repaired Kernel. Failed or cancelled same-name checkpoint
replacement preserves the previous table; cancellation reaches snapshot and scan
task handoffs and releases outstanding driver responses and leases.

## Source identities

| Source             | Local DCO commit                           |
| ------------------ | ------------------------------------------ |
| axon source        | `d5c15c68e23ecd01daaef65c7c5209be4595cc77` |
| delta source       | `e6eca689d5d3700c37053a307eb25145c70972ce` |
| delta prerequisite | `19caa2b67e47aaad9aca9544ae5ce3fba94774b2` |
| kernel             | `f08a97442b4a67c9d9252d776cacc6bce1e50227` |

The delta prerequisite commit records the exact four-file overlay inherited from
`native-stack-ci-delta-rs-20260916` at `b9c16f1e0aa695fe209cd6feb23e570a27dc64e6`.
It is separate from the cancellation API/test commit. Original candidate source
files still match their retained prerequisite hashes. No original candidate or
qualification checkout was modified by this continuation.

## Fresh functional gates

| Gate                                                                 | Result                                                                 |
| -------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| Checkpoint engine native tests                                       | Passed: 11/11                                                          |
| Adapter cancellation and replay parity                               | Passed: 3/3                                                            |
| Locked WASM build                                                    | Passed: Rust 1.97.0, dev profile                                       |
| Checkpoint browser matrix                                            | Passed: 54/54, Chromium, Firefox, persistent WebKit; zero skips/flakes |
| TypeScript, targeted ESLint, Rust formatting and Prettier            | Passed                                                                 |
| Independent lifecycle and commit-boundary reviews                    | No blocking finding                                                    |
| Optimized size, query latency, process memory, maximum turn duration | Untested in this continuation                                          |
| Release, CI, publication and provider admission                      | Untested                                                               |

The browser cancellation regression first completes a valid 32-action control
open. Each browser observed 86 cancellation checks, then sent normal SDK
cancellation at check 43 during a replacement. Each produced one cancellation
error, preserved rows `[1, 2, 3, 5]`, and successfully reopened the previous table.
The native admission test accepts schema depth 64 and rejects 65 before replacing
the previous registration. Public decoder errors retain the existing generic
`ExecutionFailed` classification.

The local crate cache initially lacked several locked packages. Initial offline
failures are retained; the subsequent selected checks fetched the missing crates
without changing either lockfile. Broader Clippy was not rerun: the October 24
receipts retain existing strict-lint and `scan_pushdown.rs` compatibility failures.
This functional run does not audit the complete browser installation directory.

## Retained evidence

Evidence directory: `target/cancellation-resume-20261104T022132Z/`.
`source-artifacts-and-gates.json` binds the commits, source-file and lock hashes,
artifacts, browser outcomes and gate scope. The full browser report and native
logs remain in the same directory. The prior served WASM/glue were copied to
`prior-served-wasm/` before regenerating the consumer files. October 24 passing
and adverse-control receipts remain under `target/cancellation-evidence/` and
`apps/axon-web/target/cancellation-evidence/`.

| Artifact       | Bytes       | SHA-256                                                            |
| -------------- | ----------- | ------------------------------------------------------------------ |
| raw wasm       | 388,231,652 | `bac82aa3ee99591196c43b5b4c8c8479fa7bd6d1cf42fc87df32920e3eef64e9` |
| served wasm    | 82,522,741  | `257d7dc5812e0913b8d4a1c7befc1329374d48b0b14f70fabde4b316338be8d8` |
| glue js        | 43,380      | `377c7b547ca5e89457f925d0fdc9e1f3d3f23b276bcad60da3df60e5eb9dba02` |
| browser report | 521,760     | `eae64222fc286c64e5bdeed96bc829b8cdbd2912a0610f58162f4d783adaec6b` |

The served module is a dev build with debug/producers sections stripped through
wasm-opt; it supplies functional evidence, not optimized performance evidence.
Generated bindings were complete before starting a fresh Vite server on port
5187, avoiding differing module instances in the instrumentation and child Worker.
Cargo metadata resolved the shared target as `/Users/ethanurbanski/axon/target`.

## Integration boundary

These commits retain local sibling-worktree dependencies. The delta prerequisite
uses the retained Kernel/executor paths; Axon points to
`canonical-cancellation-delta-rs`. A normal clone or CI checkout needs an explicit
portable dependency pin or equivalent layout before publication.

Integrate the delta cancellation change onto the matching prerequisite first,
then the Axon source commit. Select the intended adapter dependency location and
keep the Kernel repair. Preserve the current qualification run's source/artifact
pins; qualify an integrated candidate separately after the owner freezes that run.

Cancellation is cooperative between handoffs. One synchronous decoder, staging
operation or final conversion is not preemptible, and the callback alone cannot
interrupt an indefinitely pending host future. Extra browser task yields also
need matched latency measurement. Raising admission caps requires separate
memory and execution evidence; the earlier larger-fixture failures are retained.
