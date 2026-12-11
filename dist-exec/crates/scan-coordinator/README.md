# axon-scan-coordinator

Native-only coordinator for Milestone 1 Delta scan fan-out. It resolves one Delta snapshot with
`delta_kernel` 0.30.1 and the default engine, then emits `axon_scan_task::ScanTask` tasks that
every leaf and every retry share. Leaves never read `_delta_log`. A plan is contract version 1
unless the request sets `output_partitions` or uses `AggFuncV2::CountDistinct`; then every task
is `ScanTaskV2` (`plan.contract_version == 2`). Version 1 tasks and task ids are exactly what
they were before version 2 existed; `max_distinct_values` is not part of a version 1 task or its
id, while version 2 ids use their own identity scheme, which includes partitioning and the
distinct limit.

```rust
let plan = axon_scan_coordinator::plan_scan("s3://bucket/table", ScanRequest {
    query_id: "q1".into(),
    snapshot_version: None,              // or Some(v) to pin
    projection: vec!["id".into()],       // logical, top-level; empty = no data columns
    predicate: None,                     // kernel Predicate, logical names
    aggregate: None,                     // PartialAggSpecV2, columns must be projected
    limits,                              // TaskLimitsV2, copied into every task
    output_partitions: None,             // Some(1..=4096): hash-partition groups (version 2)
    target_task_bytes: 128 << 20,        // projected compressed bytes per task
}).await?;
// plan.contract_version, plan.snapshot_version, plan.tasks[i].{task, placement}, plan.stats
```

`ScanCoordinator::new(table_uri, engine, store)` accepts a custom kernel engine and object store
(the store resolves each file's URL path, like the default engine's store).

## Pipeline

1. `Snapshot::builder_for(uri).at_version(v)` resolves the snapshot once; the version is recorded.
2. The reader protocol is checked by kernel first
   (`TableConfiguration::ensure_operation_supported(Operation::Scan)`), then against
   `SUPPORTED_READER_FEATURES` from `axon_scan_task::delta`, the list leaves also apply (fail
   closed, below).
3. The scan is built with the read schema (projection plus predicate columns, table order) and the
   predicate; `scan_metadata()` + `visit_scan_files()` give each file. The exact DV descriptor is
   read from the `deletionVector.*` columns of `ScanMetadata::scan_files`, because
   `DvInfo::deletion_vector` is `pub(crate)` with no accessor in kernel 0.30.1. The descriptor is
   validated by kernel's `DeletionVectorDescriptor::try_new` and `DvInfo::from(descriptor)` must
   equal the kernel's `DvInfo` for the same row, which compares all five descriptor fields
   (`PlanError::InvalidLog` otherwise). The DV's location must also equal what kernel's
   `absolute_path` derives, resolved under the same containment rules.
4. Locations follow the shared contract, `axon_scan_task::location`; the coordinator has no
   rules of its own. The caller's table URI is validated on its **original spelling** with
   `TableRoot::parse` before the kernel or any `Url` parser sees it, so `t/../u`, `.`, empty
   segments, more than one trailing `/` and an encoded `/` (`%2F`) are `InvalidRequest`, never
   normalised. A local path (absolute, or relative to the current directory) becomes
   `file:///` plus its segments, each percent-encoded and otherwise unchanged (see
   `table_root_uri`): no `..` resolution and trailing slashes kept, so `/t` and `/t/` are
   accepted while `/t//` and `/t///` are not. A local root is then canonicalised **once**
   (symlinks resolved), re-validated, and that single root is what the kernel replays, what
   footers are read from and what tasks carry; after log replay the planner checks the kernel
   resolved the same root, so a symlink retargeted mid-plan cannot mix two tables. When the
   caller's spelling of a local root differs from the canonical one (a symlinked root or
   ancestor, e.g. macOS `/tmp` -> `/private/tmp`), absolute data-file and `p` deletion-vector
   locations in the log that are lexically below **either** spelling are rebased onto the
   canonical root and then checked as usual; tasks carry the canonical URL, and a rebased `p`
   vector is re-spelled to its canonical URL (its other fields exact). Any other absolute
   location, including a third symlinked spelling, keeps today's errors. Every `add.path` goes
   through `TableRoot::resolve_file` and every deletion vector through
   `resolve_deletion_vector` before any footer read: another scheme or authority is
   `PlanError::CrossStorePath` and anything outside the root or invalid (dot or empty segments,
   decoded `/`, `\`, NUL, `?` or `#`, a relative `p` vector, an unsafe `u` prefix) is
   `PlanError::PathOutsideTableRoot`; both mean the table is **unsupported in Milestone 1**
   (for example a `SHALLOW CLONE` whose files live in its source table). `FileTaskV1.path` is `ResolvedLocation.url` (canonical,
   percent-encoded); footers are read at its `object_key`.
   **Trust model for local tables.** In Milestone 1 a local filesystem table is a *trusted*
   dev/test target; production tables live in object stores (R2, S3, ...), which have no
   symlinks. As cheap defence in depth, when the root is local the planner resolves symlinks
   in every data file's and `p`/`u` deletion vector's path immediately before that file's
   footer read, and refuses any whose canonical path is not strictly below the canonical root
   (`PathOutsideTableRoot`, reason `local symlink escapes the table root — local tables are
   trusted dev/test targets in M1`); a missing file keeps its usual error. This is checked at
   plan time only: the window between planning and leaf reads (TOCTOU) is accepted for trusted
   local tables, and race-free containment against an adversarial local filesystem is out of
   scope for M1.
5. Each footer is read with a suffix range request sized from `add.size` (no HEAD), using the
   Parquet metadata push decoder. Row groups give `num_rows`, file-relative `first_row_index` and
   projected compressed/uncompressed bytes of the physical columns (all leaves of a projected
   struct, list or map column), matched per column mapping mode: `None` by logical name, `Name`
   by physical name, `Id` by field id only, **never by name**. In `Id` mode **every file** is
   checked whatever the projection (`COUNT(*)` included): every top-level column and every
   nested struct field, struct children inside lists and maps included, must carry a Parquet
   field id (list-element and map entry/key/value wrappers are exempt); otherwise the plan
   fails with `PlanError::MissingFieldId`, as leaves report `Corrupt`. A projected id absent
   from a file (a column added later) is not an error: leaves null-fill it and it is sized as
   0 bytes.
   `stats.numRecords` is read from the logged stats (kernel 0.30.1 turns a count it cannot
   parse as `u64` into "no stats"), and only that field: other statistics are skipped without
   being converted, so an unknown field such as `"futureStat": 1e400` is harmless. Absent stats,
   or stats without a count, become `num_records: null` and sizing comes from the footer, with or
   without a DV: a valid checkpoint written with `delta.checkpoint.writeStatsAsJson=false` and
   `writeStatsAsStruct=false` drops the stats of DV-bearing adds too. Stats that are not a
   well-formed JSON object, or a count that is negative, fractional or not a number, are a
   corrupt log (`PlanError::InvalidLog`). A present `numRecords` must equal the footer's
   rows **with or without a DV** (the Delta protocol counts the records in the data file, deleted rows
   included), and a DV's cardinality may never exceed them (`PlanError::FileMismatch`). Leaves
   apply the same rule, `axon_scan_task::delta::check_file_rows`, to the same footer.
   Transforms and predicates are kernel serde JSON written through `axon_scan_task::kernel_json`:
   a decimal literal whose unscaled value does not fit 64 bits (for example a `decimal(38,18)`
   value of magnitude 9.23 or more) carries its `bits` as a string of digits, because
   `serde_json::Value` cannot hold it. A NaN or infinite partition literal, which kernel's JSON
   writes as `null`, is announced in `FileTaskV1::non_finite_partitions`: the float and double
   partition columns of the read schema whose raw value kernel's `parse_scalar` reads as NaN or
   ±infinity (omitted when empty, so other tasks are unchanged). A residual filter with a NaN or
   infinite literal is `PlanError::UnsupportedFeature`.

   Mixed or unknown worker pools use legacy wire compatibility by default. Plans that require
   wide decimal expression literals or `non_finite_partitions` fail before footer reads and no
   task is dispatched. Enable `ScanCoordinator::with_extended_leaf_json()` only for a pool in
   which every eligible native and Worker leaf has the new decoder. Ordinary payloads keep
   the same wire bytes. The in-process differential tests opt in because their leaf and
   coordinator come from the same build.
6. Files sorted by URL, row groups in file order, are packed until the next row group would push
   a task past `target_task_bytes`. A row group whose projected uncompressed bytes exceed
   `limits.max_buffered_bytes` is isolated in a `Placement::Native` task.
7. Every task is checked with `ScanTask::validate()` for its version; `output_partitions` outside
   1–4096 or without an aggregate, a zero limit and `COUNT(DISTINCT)` without a column are
   `InvalidRequest` before planning. Task ids are `<seq>-<fnv64>`, where the
   fingerprint covers the query id, table root, snapshot version, request (projection,
   predicate, aggregate, limits, target bytes) and the task's files and row groups: ids are
   unique within a `query_id` across scans that differ in any of these, and identical scans
   get identical ids.

## Reader feature allowlist

| Feature | Why it is safe for Milestone 1 leaves |
|---|---|
| `deletionVectors` | Exact DV descriptor per file; positions stay file-relative across splits. |
| `columnMapping` | Physical schema (names, field ids), logical schema, mode and transform are shipped. |
| `timestampNtz` | A column type only; partition values arrive as typed literals in the transform. |
| `v2Checkpoint` | Only the coordinator replays the log (through the kernel); tested on a v2 checkpoint with sidecars. |
| `vacuumProtocolCheck` | VACUUM-only; no read semantics. |

The list and the version rules live in `axon_scan_task::delta` and are shared with leaves.
Kernel's read-support check runs first; the list is only a further restriction. Reader version 1
has no features and version 2 implies `columnMapping`; versions above 3 are rejected. Anything else (for example `typeWidening`, `variantType`, `geospatial`,
`catalogManaged`, unknown names) fails with `PlanError::UnsupportedFeature`. Features the kernel
itself cannot read are rejected while the snapshot is built and are reported the same way with
`feature: "kernel"`.

## Export planning (contract version 3)

`ScanCoordinator::plan_export(request, ExportSpec)` plans a manifest-only Parquet export (workload 4). The request has no aggregate and no output partitions. The plan has the same snapshot, task ids and placement as `plan_scan`. Each task becomes the version 2 scan of a `ScanToObjects` envelope plus a `SinkSpecV3`:
- the spec's output root, partitioning and caps;
- a part target of 4 MiB for leaf tasks and 32 MiB for native tasks, unless the spec fixes one;
- the leaf's schema fingerprint (`axon_scan_leaf::export::export_fingerprint`).

`ExportPlan` also has:
- `plan_digest`: SHA-256 over the table root, stage, snapshot and every task's scan and sink at attempt 0;
- the immutable `stage_plan()`;
- `envelope(index, fence, invocation, deadline_at_ms)` for each dispatched copy (its scan's `attempt` is the fence).

Every envelope and the stage plan are validated at planning: ids, partition columns projected, and an output root sharing no objects with the table. Roots are compared by physical store (`s3://` and `r2://` name the same bucket) and decoded segments.

The output schema and fingerprint come from `ScanPlan::template` (the table, schemas and residual filter every task shares). They are known even when the snapshot selects no files, as for an empty table or a predicate that prunes every file. Such a plan has no scan tasks and one known-empty task, `EmptyExportTask` (`empty`). The coordinator completes it with an empty receipt, so the export still seals and publishes a verified zero-row result.

## Two-stage aggregation planning (contract version 3)

`ScanCoordinator::plan_reduce(request, ReduceSpec)` plans an aggregate request as two stages of one execution under one output root (remote partitioned reducers). The scan is planned exactly as `plan_scan` plans it with `output_partitions = P` (the same snapshot, task ids and placement), and:

- **Stage 1 (`partial`)**: one `ScanToObjects` envelope per task, each with an `AggregateStateExchange` sink: `Hash { axon-key-hash-v1, group_by, P }` (or `Single` for a global aggregate, which always has one partition), the aggregate-state fingerprint (`axon_scan_leaf::export::agg_state_spec` over the plan's template, so it exists even when nothing is read), a 4 MiB part target for Worker tasks and 32 MiB for native ones, and `ReduceSpec::partial_limits`. A snapshot that selects no files plans one known-empty task.
- **Stage 2 (`final`)**: one `RunPartition` `FinalAggregate` task per partition (`reduce-<p>`, native placement, assigned output partition `p`), with a Parquet sink partitioned like stage 1 whose fingerprint is that of the finalized rows (`axon_reduce_task::output_schema`). Reducer caps default to the request's `max_groups` and `max_distinct_values` (the same per-reducer caps as version 2), a 64 MiB part read budget and a 256 MiB buffer.

`ReducePlan::partial_envelope` and `final_envelope` build one invocation's envelope; a stage 2 envelope names stage 1's seal, so it is built once stage 1 is sealed. The plan digest covers both stages (every scan and sink, the spec and the reducer caps), never the seal. `partial_stage_plan` and `final_stage_plan` are the immutable stage plans. Every envelope and both stage plans are validated before the plan is returned.

## Distributed join planning (contract version 3)

`plan_join((&left_coordinator, left_request), (&right_coordinator, right_request), JoinSpec)` plans an inner equijoin of two row scans (no aggregate, no output partitions; both requests name the same `query_id`, the execution id) as three stages of one execution under one output root. Each input is planned by its own coordinator exactly as `plan_scan` plans it (its own pinned snapshot, task ids and placement), and:

- **Stages `left` and `right`**: one `ScanToObjects` envelope per task with a `RowExchange` sink: the exchange spec (`axon_scan_leaf::export::row_exchange_spec` over the plan's template, so it exists even when nothing is read), its fingerprint, `Hash { axon-key-hash-v1, keys, P }`, a 4 MiB part target for Worker tasks and 32 MiB for native ones, and `JoinSpec::exchange_limits`. A side that selects no files plans one known-empty task.
- **Stage `join`**: one `RunPartition` `HashJoin` task per partition (`join-<p>`, native placement, assigned output partition `p`) with a Parquet sink hash-partitioned by the left key columns' output names, whose fingerprint is that of the joined rows. Join caps default to `JoinSpec::default_join_limits()` (64 MiB part budget, 192 MiB build admission, 512 MiB pool, 8,192-row batches, 2^32 output rows, 64 GiB output bytes, 256 MiB output-path buffer).

Both sides must route identically: coerced key types that differ are `PlanError::JoinKeyMismatch`; an unprojected key or one of an unsupported type (only integers, as `bigint`, and strings) is `PlanError::UnsupportedJoinKey`; a column no exchange type describes (nested types) is `InvalidRequest`. Each exchange task's `max_buffered_bytes` is fixed here by placement (at most `leaf_max_buffered_bytes`, 16 MiB, on a Worker; at least `native_max_buffered_bytes`, 128 MiB, natively), so its bytes do not depend on which executor runs it (executors refuse rather than shrink it). `output_names` default to the projected names, which must then be unique across both sides. The build side defaults to the side with fewer planned rows after deletion vectors. `JoinPlan::exchange_envelope` and `join_envelope` build one invocation's envelope (a join envelope names both exchange seals); the plan digest covers all three stages and never a seal. Every envelope and stage plan is validated before the plan is returned.

## Join routes and skew controls (Milestone 3 PR 5)

`plan_equijoin(left, right, JoinSpec)` plans each side once as a scan (`scan_side`), checks key types (typed, before any route), and chooses the route (`RouteChoice`): with `JoinSpec::route = Auto` (the default) the smaller side that fits both caps is broadcast (its planned tasks' projected uncompressed bytes within `BroadcastSpec::max_build_bytes` and, times the other side's planned tasks, within `max_replicated_bytes`; `build_side` steers only the hash route and a forced route); otherwise the hash route (`plan_join`, unchanged). `Hash` and `Broadcast` force a route.

- **`BroadcastJoinPlan`**: stage `broadcast` (`BroadcastSpec::stage_id`), one `ScanToObjects` per dimension task on its planned placement with a `BroadcastExchange` sink (the exchange spec routed into one partition; a known-empty task when nothing is selected); stage `join`, one native `BroadcastJoin` per probe scan task, named by the probe scan's task id (a known-empty task when the probe selects nothing), with a `Single` Parquet sink. `build_envelope`, `join_envelope(index, fence, invocation, deadline, build_seal)`, `build_stage_plan`, `join_stage_plan`. Per-join caps default to the hash route's with `max_build_bytes` as the decoded build cap; the run admits the sealed build against the lower of that and `BroadcastSpec::max_build_bytes`. Its own plan digest covers both stages, every probe scan, the spec, the caps and the admission caps.
- **Skew** (`SkewSpec { max_probe_bytes, max_splits }`, in `JoinPlan::skew` and the plan digest): `JoinPlan::skew_layout(build_loads, probe_loads)` refuses every partition whose build side is over `max_build_bytes` (`HotBuildPartition`s) and splits every partition whose probe side is over `max_probe_bytes` into `min(ceil(bytes / max_probe_bytes), parts, max_splits)` (at most 16, `MAX_PROBE_SPLITS_V3`) `HashJoinProbeSplit` units (`split_task_id`: `join-<p>-s<i>`); `join_stage_plan_for(units)` and `unit_envelope` build the stage and its envelopes.
