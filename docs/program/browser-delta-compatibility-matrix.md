# Browser Delta Compatibility Matrix

- Status: Current repo contract
- Date: 2026-12-17
- Runtime baseline: exact commit `a19a508ed0d3f6b914bd90a62db174fd5a0f9fbb`, shipped SDK in Chromium, 2026-12-17. Rows marked "runtime evidence" cite this baseline. Other rows are source-level only.
- Scope: browser-safe Delta reads through `apps/axon-web`, `query-contract`,
  `wasm-delta-snapshot`, `wasm-datafusion-session`, browser snapshot resolver,
  descriptor materializer, access-broker, and explicit server snapshot resolver
  contracts

This is the browser Delta support boundary for the current repo: what the browser
can read and what it can't. It isn't a production signing service, OAuth service,
Unity Catalog BFF, or object-store proxy. Those stay on the trusted control plane,
outside browser-target packages.

## Supported Browser Paths

| Path                                          | State                        | Notes                                                                                                                                                                                                                |
| --------------------------------------------- | ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Trusted HTTP snapshot descriptor              | Supported                    | Browser receives a `BrowserHttpSnapshotDescriptor` and opens it through the existing worker/session handoff.                                                                                                         |
| Browser table-root snapshot reconstruction    | Supported for tested layouts | Browser reads/lists `_delta_log` through local files, public HTTP table roots, or brokered object grants, then `wasm-delta-snapshot` produces a descriptor.                                                          |
| Browser descriptor materialization            | Supported                    | Browser converts HTTP manifests, brokered manifests, Delta Sharing URL-mode file actions, provider file lists, or trusted descriptors into `BrowserHttpSnapshotDescriptor`.                                          |
| Explicit server snapshot resolver contract    | Supported                    | Browser SDK can ask a trusted server snapshot resolver to return a browser-safe descriptor and metadata when the caller selects that mode.                                                                           |
| Brokered Unity Catalog read plan              | Supported as contract        | Browser consumes `ReadAccessPlan` variants that lead to object-grant reconstruction, descriptor materialization, explicit SQL fallback, or blocked state. The production BFF and access broker remain service-owned. |
| Delta Sharing URL-mode descriptors            | Supported                    | Browser consumes externally governed file actions without browser-owned bearer-token persistence or `_delta_log` listing.                                                                                            |
| Browser DataFusion session in `apps/axon-web` | Supported app path           | The app uses `wasm-datafusion-session` for DataFusion-backed SQL over opened descriptors.                                                                                                                            |
| Legacy narrow query runtime                   | Compatibility scaffold       | `wasm-query-runtime` remains as a constrained planner/executor and test oracle during migration.                                                                                                                     |

## Snapshot Resolution

| Behavior                                                       | State                         | Notes                                                                                                                    |
| -------------------------------------------------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| Latest snapshot from trusted descriptor                        | Supported                     | Descriptor version and active files are treated as authoritative.                                                        |
| Explicit snapshot version from trusted descriptor              | Supported                     | Refresh must preserve the resolved snapshot version unless the caller explicitly reopens latest.                         |
| Browser-side Delta log replay in `wasm-delta-snapshot`         | Supported for tested layouts  | Used for repo-owned fixture and brokered-object paths; unsupported layouts fail closed.                                  |
| Browser descriptor materialization from manifests/file actions | Supported                     | Manifest and Delta Sharing URL-mode inputs produce descriptors directly and are not forced through `_delta_log` listing. |
| Explicit server snapshot resolver                              | Supported as integration mode | Server-side descriptor production is opt-in and still hands the descriptor to `openDeltaTable()`.                        |
| `_last_checkpoint` hints                                       | Supported                     | Hints are used only when consistent with listed log objects.                                                             |
| Classic checkpoints                                            | Supported                     | Covered by `wasm-delta-snapshot` checkpoint tests.                                                                       |
| Multipart checkpoints                                          | Supported when complete       | Missing parts fail closed.                                                                                               |
| V2 / UUID checkpoints and sidecars                             | Supported for tested layouts  | Sidecar paths must stay within the table root.                                                                           |
| Unknown checkpoint layouts                                     | Unsupported                   | Browser fails closed rather than guessing protocol support.                                                              |

## Delta Features

| Feature                         | State                                | Browser behavior                                                                                                                                                                                                                                                                                                                                                                 |
| ------------------------------- | ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Append-only/read-only tables    | Supported                            | Browser paths are read-only.                                                                                                                                                                                                                                                                                                                                                     |
| Partition values                | Supported                            | String, integer, and boolean partition values are represented explicitly when known.                                                                                                                                                                                                                                                                                             |
| File statistics pruning         | Supported for tested numeric stats   | Browser may prune with validated metadata; residual filters remain above scan when needed. Missing, malformed, or incompatible stats fail open to the unpruned file set and are counted in `prebootstrap_fail_open_count`.                                                                                                                                                       |
| Time travel                     | Supported through pinned descriptors | The browser snapshot resolver, descriptor materializer, or explicit server snapshot resolver chooses the stable version.                                                                                                                                                                                                                                                         |
| Change data feed                | Not executed in browser              | Refused before execution with `fallback_required`; the reported state is `native_only`.                                                                                                                                                                                                                                                                                          |
| Column mapping                  | Not executed in browser              | Refused before execution with `fallback_required` when a schema field carries `delta.columnMapping.*` metadata (`native_only`). Execution requires a later compatibility contract.                                                                                                                                                                                               |
| Deletion vectors                | Not executed in browser              | Detection/descriptor facts may exist, but scan application is not a current browser success claim.                                                                                                                                                                                                                                                                               |
| Timestamp NTZ                   | Not executed in browser              | Refused before execution with `fallback_required` when a schema column uses the `timestamp_ntz` type (`native_only`). Parquet local-timestamp shapes are rejected as `unsupported_feature`.                                                                                                                                                                                      |
| DECIMAL                         | Not executed in browser              | Source-level only, as of `a19a508` (2026-12-17): Parquet DECIMAL annotations on INT32, INT64, or BYTE_ARRAY fields are rejected as `unsupported_feature` by the shipped session's schema adapter. The legacy runtime's lowering also yields no value type for them. Not runtime-tested in this matrix. A separate PR changes DECIMAL handling; re-check this row after it lands. |
| Writes, OPTIMIZE, VACUUM, MERGE | Unsupported                          | Browser package is read-only.                                                                                                                                                                                                                                                                                                                                                    |

## Object Access

| Access mode                                | State                              | Notes                                                                                                                        |
| ------------------------------------------ | ---------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- |
| HTTPS signed file URLs                     | Supported as descriptor input      | URLs must be browser-safe, redacted in diagnostics, and expire explicitly.                                                   |
| Server snapshot resolver `auto` mode       | Supported as explicit mode         | A trusted server snapshot resolver decides signed URL versus proxy and reports the actual mode.                              |
| Server snapshot resolver `proxy` mode      | Supported as explicit mode         | Browser fetches narrow proxy URLs; production proxy implementation is outside this repo.                                     |
| Object grants                              | Supported as contract/runtime seam | Browser can use grant-scoped list/head/batch-sign/range operations.                                                          |
| Brokered manifests and provider file lists | Supported as descriptor material   | Browser materializes descriptors from browser-safe active-file material without table-root credentials.                      |
| Raw cloud credentials in browser           | Rejected                           | Access keys, SAS strings, OAuth tokens, service-account JSON, and bearer tokens are not accepted as browser SDK credentials. |
| Already-authenticated table URIs           | Rejected for location open         | Signed HTTPS table roots and credential-bearing URI userinfo/query parameters must not enter `openDeltaLocation`.            |

## SQL Execution

Only the shapes listed here are claimed. Runtime evidence is from the exact `a19a508` commit in the shipped SDK in Chromium (2026-12-17). Nothing in this table says that joins, subqueries, or windows work in general.

| SQL surface                                                                                                                              | State                             | Notes                                                                                                                                                                                                                                                                                                                                                                                        |
| ---------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Projection, filters, grouping, common aggregates                                                                                         | Supported where covered by corpus | SELECT over the opened table only. Covered by the engine UAT corpus in `tests/conformance/axon-engine-query-uat-corpus.json`.                                                                                                                                                                                                                                                                |
| `ORDER BY` / `LIMIT` over supported outputs                                                                                              | Supported where covered by corpus | Unsupported order expressions fail closed.                                                                                                                                                                                                                                                                                                                                                   |
| Same-table scalar subquery and same-table `IN` subquery                                                                                  | Narrow runtime evidence           | Both ran in the shipped Chromium SDK at `a19a508`. Other subquery shapes (correlated, `EXISTS`, deeper nesting) are not asserted here.                                                                                                                                                                                                                                                       |
| Simple `ROW_NUMBER()` window                                                                                                             | Narrow runtime evidence           | A simple `ROW_NUMBER()` query matched DuckDB in the shipped Chromium SDK at `a19a508`. Other window functions, frames, and window shapes are not asserted here.                                                                                                                                                                                                                              |
| Explicit self or cross-table joins, multi-`FROM`, `WITH` (CTE), `UNION ALL` and other set operations, subqueries that read another table | Rejected by shipped session       | Runtime evidence at `a19a508`: returns `invalid_request` with no fallback reason. CTE and set-operation queries return `only read-only SELECT statements are supported`; other-table relations return `query must read only from table '<name>'`. Nothing runs these natively or through a service. Named `WINDOW` and `QUALIFY` are rejected by source validation, not runtime-tested here. |
| DataFusion-backed app execution                                                                                                          | Supported in `apps/axon-web`      | This is the production app path; the shipped worker artifact still has separate size and capability gates.                                                                                                                                                                                                                                                                                   |

## Refusal Diagnostics

Each refusal has one meaning. A SQL-scope refusal is not a fallback.

| Diagnostic                            | Where it comes from                                                                         | Meaning                                                                                                               |
| ------------------------------------- | ------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- |
| `invalid_request`                     | Session SQL validator in `wasm-datafusion-session`                                          | SQL outside the shipped scope. Not a fallback reason, and nothing routes it to native or service execution.           |
| `unsupported_feature`                 | Schema adapter and partition-type checks                                                    | A field or partition shape the browser cannot represent, such as a Parquet DECIMAL annotation.                        |
| `fallback_required` (capability gate) | Browser snapshot gate for required capabilities, and the wasm32 multi-partition merge check | A physical capability the browser cannot apply (`native_only` or `experimental`). Terminal; nothing reruns the query. |
| `remote_required`                     | Host read resolver (`DataAccessResolver`), before execution is accepted                     | The read must run under a remote enforcer. It is not a query-engine error code.                                       |

## Read Resolution Outcomes

Host read resolution (`DataAccessResolver`) decides whether a read may run in the browser, before execution is accepted. Its outcomes are distinct from query-engine refusals.

| Outcome           | Decided by                            | Browser behavior                                                                                                                                                                         |
| ----------------- | ------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `browser_read`    | Host read resolver                    | Browser opens the resolved access envelope.                                                                                                                                              |
| `remote_required` | Host read resolver, before acceptance | A remote enforcer must run the read. The TypeScript SDK rejects it as `unsupported_feature` (`requireBrowserReadResolution` in `apps/axon-web/src/services/browser-read-resolution.ts`). |
| `denied`          | Host read resolver                    | Rejected as `access_denied`.                                                                                                                                                             |

`fallback_required` is a query-engine outcome from a capability gate. It is not a read-resolution outcome. The engine error codes in `query-contract` (`QueryErrorCode`) have no `remote_required` variant.

## Verification Anchors

- `cargo test -p query-contract --locked`
- `cargo test -p wasm-delta-snapshot --locked`
- `cargo test -p wasm-http-object-store --locked`
- `cargo test -p wasm-datafusion-session --locked`
- `cargo test -p wasm-query-runtime --locked`
- `npm run test:sdk` in `apps/axon-web`
- `npm run test:e2e` in `apps/axon-web`
- `bash tests/uat/run_axon_engine_uat.sh` (engine UAT corpus on host and wasm32; see `tests/uat/README.md`)
- `bash tests/security/verify_browser_dependency_guardrails.sh`

If it isn't listed above as supported, treat it as unsupported in the browser
until a focused compatibility update and regression test land.
