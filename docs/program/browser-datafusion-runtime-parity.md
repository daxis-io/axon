# Browser DataFusion Runtime Parity

- Status: Compatibility-provider release evidence
- Date: 2026-05-22
- Evidence revision: 2026-08-29
- Scope: `apps/axon-web` compatibility DataFusion provider over browser-safe Delta descriptors and HTTPS object URLs.
- Owner: Runtime / engine team

This document records what the current descriptor-backed compatibility provider
proves in-repo and what it rejects. Treat it as compatibility release evidence.
It makes no target-architecture or universal DataFusion, Arrow, Parquet, or
Delta support claim. The
[canonical browser-engine strategy](./browser-lakehouse-engine-strategy.md)
governs migration to bounded Kernel tasks and standard DataFusion Parquet over
an Axon `ObjectStore`; every `AxonParquetScanExec` statement below is scoped to
the compatibility provider.

## Supported SQL Classes

The supported browser SQL envelope is a single read-only `SELECT` scoped to one opened table. Current conformance covers:

- projection, filtering, ordering, and limit
- grouped aggregates such as `COUNT` and `SUM`
- arithmetic, `CAST`, and `CASE` expressions present in the runtime corpus
- Daxis-shaped order exploration queries over `order_id`, `order_date`, `customer_tier`, `status`, amount, discount, and priority fields
- descriptor-backed Delta/Parquet scans through `AxonParquetScanExec`
- Arrow IPC stream output through the worker and SDK boundary

Queries outside the opened table scope are rejected before execution as `InvalidRequest` with `browser DataFusion SQL scope does not allow ...`.

The Daxis query-shape corpus lives in [`../../tests/conformance/daxis-browser-datafusion-query-corpus.json`](../../tests/conformance/daxis-browser-datafusion-query-corpus.json). It is executed by `cargo test -p wasm-datafusion-poc --test daxis_query_corpus` through both an in-memory reference path and the descriptor-backed `AxonParquetScanExec` path.

## Daxis Query Corpus Coverage

Each Daxis corpus case declares `covered_sql_classes` so supported query claims stay tied to runtime evidence and this compatibility statement.

| Case                   | Covered SQL classes                                                                                   |
| ---------------------- | ----------------------------------------------------------------------------------------------------- |
| `recent_open_orders`   | projection, filtering, ordering, limit, descriptor-backed `AxonParquetScanExec`                       |
| `tier_revenue_summary` | projection, filtering, grouped aggregates, ordering, descriptor-backed `AxonParquetScanExec`          |
| `priority_net_amounts` | projection, ordering, arithmetic, `CAST`, `CASE` expressions, descriptor-backed `AxonParquetScanExec` |

## Supported Arrow And Parquet Field Types

The schema adapter admits only field shapes that have browser scan evidence:

- `Boolean`
- signed `Int32` and `Int64`
- `Float32` and `Float64`
- `Date32` from Parquet `DATE`
- UTC `Timestamp(Millisecond)` and `Timestamp(Microsecond)` from Parquet UTC timestamp annotations and legacy `TIMESTAMP_MILLIS`/`TIMESTAMP_MICROS`
- `Utf8` from Parquet UTF8/String and JSON byte-array annotations
- `Binary` from unannotated byte arrays plus raw BSON, ENUM, GEOMETRY, GEOGRAPHY, and unrecognized byte-array annotations
- optional nulls for the primitive/string/binary shapes covered by `parquet_scan_exec`

GEOMETRY and GEOGRAPHY annotations are carried as raw `Binary` payloads only. No geospatial expression semantics are claimed.

## Supported Scan Behavior

Current scan parity covers:

- browser HTTPS range reads over active Parquet file descriptors
- partition pruning for exact predicates, including `OR` and `IN` cases covered by `scan_pushdown`
- file stats and row-group min/max pruning while preserving DataFusion residual correctness
- query budgets for planned and actual scan bytes, output IPC bytes, and returned rows
- cancellation propagated as structured browser DataFusion cancellation errors
- browser-worker proof across Chromium, Firefox, and WebKit

## Daxis Budget Profile

The Daxis M3 browser DataFusion budget profile is checked in at [`../release-gates/daxis-browser-datafusion-budget-profile.json`](../release-gates/daxis-browser-datafusion-budget-profile.json). It records the current interactive query envelope for the Axon Daxis-facing default worker SKU:

- planned and actual scan-admission bytes: 64 MiB (separate from the operator spill watermark and not a claim that spill-capable queries process only 64 MiB of total input)
- Arrow IPC output bytes: 16 MiB
- output batches in flight: 1
- returned rows: 100,000
- Brotli artifact budget: 6.0 MiB

`cargo test -p wasm-datafusion-poc --test daxis_budget_profile` keeps the profile parseable, bounded, and tied to the budget, size, smoke, and Daxis corpus verification commands. The full artifact-size command remains a release evidence command because it requires `wasm-bindgen`, `wasm-opt`, `brotli`, and `twiggy`. For the Daxis-facing default worker, run `AXON_DF_SIZE_PACKAGE=axon-web-wasm AXON_DF_SIZE_WASM_STEM=axon_web_wasm AXON_DF_BROTLI_BUDGET_BYTES=6291456 bash tests/perf/report_datafusion_wasm_size.sh`.

## Browser External Memory

`axon-web-wasm` is one spill-capable browser artifact. There is no standard-versus-external-memory build selector or query-parameter mode gate. Each query child worker generation probes OPFS on its first query and reuses a working or unavailable result; a quota or I/O probe failure, or a spill setup failure that follows a working probe, makes the next query probe again. Every SQL execution whose spill setup succeeds runs in a fresh opaque query-scoped spill namespace. The engine always installs `TrackConsumersPool<FairSpillPool>` with a 128 MiB default working-set watermark. The 64 MiB profile remains only as a bounded conformance setting. These values trigger spill; they do not limit total input bytes, aggregate cardinality, or result size.

The supported spill allowlist is grouped hash aggregate and external sort. Repartition and sort-merge join spill are not claimed, and unsupported operators must continue to fail with a structured operator-memory error rather than changing engines or executing remotely. Spill storage is optional: when OPFS is unavailable, has no usable quota, or fails during setup, the query runs with an unavailable spill backend, so queries that never spill succeed and report `browser_external_memory` as `unsupported`. A query that needs to spill without storage, and spill quota, I/O, and cleanup failures, use `resource_exhausted` with `resource_details.resource = spill_storage`. Failing to delete a query namespace that never received a spill file does not fail the query; the namespace is recorded as abandoned and a later worker generation sweeps it. The worker remains reusable after a terminal storage error.

The public SDK remains atomic during this bridge. The editor requests 501 rows, displays at most 500 final rows, and uses the extra row only as a more-results sentinel. Every SDK query runs under a row limit: a request that names no `result_page` gets the first 501 rows, and a page over 501 rows is rejected rather than shrunk. The result reports that limit as `rowLimit`, and `rowLimit.complete` is true only when the result holds fewer rows than the limit, so a caller that is not the editor can tell a capped result from a whole one. Loading more is an explicit action that reruns the original SQL with the next offset. It does not retain an execution cursor, and output paging does not reduce aggregate working memory. The editor offers the next page only when the rerun is known to continue the loaded rows: unsorted rows keep their scan order, and sorted rows must differ from the next row in a leading top-level `ORDER BY` key that is an output column name or position. A possible tie at the page boundary, or a sort the page cannot check, disables Load more. Rerun pages line up only over an immutable or pinned snapshot.

Spill files contain unencrypted intermediate values in same-origin persistent storage. Opaque namespaces keep paths and values out of public errors and telemetry, terminal cleanup deletes the query scope before publishing success, and later workers scavenge stale unlocked Axon-owned scopes. A same-origin script compromise or shared browser profile remains inside this trust boundary; deployments must treat origin integrity and session teardown as security controls.

## Arrow IPC Cursor Constraints

The shipped worker uses a private Arrow IPC cursor and coordinator while
preserving the public SDK's atomic `sql()` contract:

- each transferable transport chunk is at most 1 MiB
- pending encoded storage for one logical input batch is capped at 8 MiB and
  grows lazily
- the Daxis total Arrow IPC output limit is a separate 16 MiB budget, so a
  valid result may exceed 8 MiB in total without requiring an 8 MiB initial
  allocation
- browser coordinator staging is capped at 8 MiB and rejects before retaining
  an excess chunk
- the public SDK receives no partial result; it reassembles staged chunks only
  after a successful private terminal

Cursor v0 rejects dictionary-encoded schemas before writer construction,
including static, replacement, delta, growing, and nested dictionary modes.
That rejection is a compatibility boundary, not a claim that Arrow cannot
represent those schemas.

The performance metrics report cursor pending-encoded, cursor transport-chunk,
and coordinator staging peaks. They do not measure every DataFusion operator or
total process RSS. `browser_query_performance.sh` runs a cross-origin-isolated
page in full Chromium, executes 20 atomic queries, records
`measureUserAgentSpecificMemory()` across the page and both workers, and
enforces a 16 MiB retained-delta regression gate. That gate is component and
retention evidence, not an operator-peak or whole-process-RSS bound.

## Daxis Runtime Isolation Plan

The Daxis M3 runtime isolation plan is checked in at [`../release-gates/daxis-browser-runtime-isolation-plan.json`](../release-gates/daxis-browser-runtime-isolation-plan.json). It records two separate runtime boundaries:

- the legacy `browser-engine-worker` narrow session as compatibility scaffolding that must not depend on DataFusion
- the `axon-web-wasm` browser DataFusion worker as the Daxis-facing default runtime path that must not depend on the legacy narrow session

`cargo test -p wasm-datafusion-poc --test daxis_runtime_isolation_plan` keeps the plan parseable and tied to the dependency-boundary commands. The plan is a runtime isolation record; Daxis production rollout, dashboards, and oncall readiness remain external M4 proof.

## Unsupported Features

Unsupported feature classes remain explicit:

- nested/list/map fields, variant, unknown logical type, decimals, fixed-size binary, UUID, interval, and other unproven Parquet/Arrow shapes
- local/non-UTC timestamps, nanosecond timestamps, INT96 timestamps, time-only fields, and timestamp fields with conflicting logical/converted annotations
- Delta deletion vectors in `AxonParquetScanExec`
- non-`SELECT` SQL, multi-statement SQL, joins/subqueries that read outside the opened table, and table-function forms outside the one-table scope
- plans that merge unordered partitions, which a set operation inside an expression subquery produces even at one target partition: DataFusion merges them by spawning onto a Tokio runtime, and wasm32 has none
- Delta protocol/table features that the control plane or snapshot reconstruction classifies as native-only or terminal unsupported

Schema capability gaps use `UnsupportedFeature` with `browser DataFusion schema does not yet support ...`. Scan capability gaps use `browser DataFusion scan cannot execute ...`. SQL scope violations use `InvalidRequest`. A plan that would merge unordered partitions is refused before it runs with `FallbackRequired` and the `multi_partition_execution` capability gate; an ordered merge (`SortPreservingMergeExec`) polls its inputs in place and still runs.

## Verification Matrix

The local verification set for this runtime is:

```bash
# From the repository root.
cargo test -p wasm-datafusion-session
cargo test -p wasm-datafusion-poc -- --test-threads=1
cargo test -p wasm-datafusion-poc --test daxis_query_corpus
cargo test -p wasm-datafusion-poc --test daxis_budget_profile
cargo test -p wasm-datafusion-poc --test daxis_runtime_isolation_plan
cargo test -p axon-web-wasm
cargo test -p wasm-parquet-engine --tests
cargo test -p wasm-http-object-store --tests
cargo test -p wasm-query-session --tests
cargo test -p browser-engine-worker --tests
cargo test -p browser-sdk --tests

# From apps/axon-web.
npm run build:wasm
npm exec -- tsc --noEmit
npm run test:sdk
npm exec -- playwright test --config=playwright.config.ts tests/browser-worker-matrix.spec.ts
npm run format:check
npm run lint

# From the repository root.
bash tests/conformance/verify_browser_worker_dependency_boundary.sh
bash tests/conformance/verify_axon_web_datafusion_runtime.sh
cargo fmt --check
git diff --check
```

The browser-worker matrix proves:

- opening a Daxis descriptor-resolver table through the SDK helper reaches the real worker and browser DataFusion query path
- opening a browser-safe descriptor succeeds
- SQL returns Arrow IPC stream bytes, not row-shaped JSON
- binary, string, and integer columns survive through preview metadata
- stale cancels issued through the SDK do not poison later queries
- matching SDK cancels return structured cancellation errors
- unsupported features return structured `unsupported_feature` errors

## Artifact And Size Caveats

`apps/axon-web/src/wasm/` is generated by `npm run build:wasm` and is not the source of truth for this document. The Axon-side DataFusion worker identity is recorded in [`browser-lakehouse-release-handoff-examples/browser-worker-artifact-report.datafusion.json`](./browser-lakehouse-release-handoff-examples/browser-worker-artifact-report.datafusion.json) and checked by `cargo test -p axon-web-wasm`. The full `axon-web-wasm` app-size gate remains release-process evidence because it depends on the optional size toolchain; the exact command is recorded in [`../release-gates/daxis-browser-datafusion-budget-profile.json`](../release-gates/daxis-browser-datafusion-budget-profile.json). Size measurements are release evidence, not a correctness substitute.

This parity record does not remove external blockers for signed URL issuance, proxy reads, audit logging, origin policy, or production oncall readiness.
