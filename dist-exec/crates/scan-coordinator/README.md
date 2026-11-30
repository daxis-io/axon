# axon-scan-coordinator

Native-only coordinator for Milestone 1 Delta scan fan-out. It resolves one Delta snapshot with
`delta_kernel` 0.30.1 and the default engine, then emits `axon_scan_task::ScanTaskV1` tasks that
every leaf and every retry share. Leaves never read `_delta_log`.

```rust
let plan = axon_scan_coordinator::plan_scan("s3://bucket/table", ScanRequest {
    query_id: "q1".into(),
    snapshot_version: None,              // or Some(v) to pin
    projection: vec!["id".into()],       // logical, top-level; empty = no data columns
    predicate: None,                     // kernel Predicate, logical names
    aggregate: None,                     // PartialAggSpecV1, columns must be projected
    limits,                              // TaskLimitsV1, copied into every task
    target_task_bytes: 128 << 20,        // projected compressed bytes per task
}).await?;
// plan.snapshot_version, plan.tasks[i].{task, placement}, plan.stats
```

`ScanCoordinator::new(table_uri, engine, store)` accepts a custom kernel engine and object store
(the store resolves each file's URL path, like the default engine's store).

## Pipeline

1. `Snapshot::builder_for(uri).at_version(v)` resolves the snapshot once; the version is recorded.
2. The reader protocol is checked against `SUPPORTED_READER_FEATURES` (fail closed, below).
3. The scan is built with the read schema (projection plus predicate columns, table order) and the
   predicate; `scan_metadata()` + `visit_scan_files()` give each file. The exact DV descriptor is
   read from the `deletionVector.*` columns of `ScanMetadata::scan_files` and cross-checked
   against the kernel's `DvInfo`, because `DvInfo::deletion_vector` is `pub(crate)`.
4. Every `add.path` and every `p`/`u` deletion vector is checked, before any footer read, with
   the leaves' containment rule: the location must be **strictly below** the table root after
   one strict percent-decode, compared segment by segment. Dot segments (`.`, `..`, `%2e%2e`),
   empty segments, `\`, NUL, `?` and `#` are refused, never normalised away. The scheme is
   compared case-insensitively and the authority exactly as written (userinfo, host case and
   explicit ports all count). Another scheme or authority is `PlanError::CrossStorePath`;
   anything else is `PlanError::PathOutsideTableRoot` (for example a shallow-clone-style
   absolute path to a sibling table). A `u` deletion vector's random prefix is not restricted to alphanumerics
   (the protocol allows any characters): it may not contain `:` anywhere (`s3:`), start with
   `/`, or contain `?`, `#`, `\` or NUL; `/` is allowed (`ab/cd`, `a%2Fb`). The derived
   `<prefix>/deletion_vector_<uuid>.bin` (UUID z85-decoded) must then pass the same check, so
   `..`, `%2e%2e` and empty segments are `PathOutsideTableRoot`. Percent-escapes need exactly
   two ASCII hex digits (`%+2`, `%2`, `%zz` are refused), and a bare root keeps its slash
   (`file:///` + `x` is `file:///x`). The table root itself may end with at most one `/` and
   must have the same segments encoded and decoded: no empty segment (`s3://bucket//`,
   `file:///data/t///`), no encoded `/` (`s3://bucket/t%2F`) and no dot or invalid segment;
   `s3://bucket`, `s3://bucket/`, `file:///` and `file:///data/t/` are valid. `FileTaskV1.path` is the file's absolute, still
   percent-encoded URL; the object key is its percent-decoded URL path, and URL-joining it onto
   `root_uri` is a no-op.
5. Each footer is read with a suffix range request sized from `add.size` (no HEAD), using the
   Parquet metadata push decoder. Row groups give `num_rows`, file-relative `first_row_index` and
   projected compressed/uncompressed bytes of the physical columns (all leaves of a projected
   struct, list or map column), matched per column mapping mode: `None` by logical name, `Name`
   by physical name, `Id` by field id only, **never by name**. In `Id` mode, a file column
   without a Parquet field id at any level the scan reads (the root, and every struct reached
   through a projected column, including list elements and map keys and values) fails the plan
   with `PlanError::MissingFieldId`; leaves report the same file as `Corrupt`. A projected id
   absent from a file (a column added later) is not an error: leaves null-fill it and it is
   sized as 0 bytes.
   `stats.numRecords` is advisory: absent or malformed stats become `num_records: null` and
   sizing comes from the footer. Without a DV a present `numRecords` must equal the footer's
   rows, and a DV's cardinality may never exceed them (`PlanError::FileMismatch`).
6. Files sorted by URL, row groups in file order, are packed until the next row group would push
   a task past `target_task_bytes`. A row group whose projected uncompressed bytes exceed
   `limits.max_buffered_bytes` is isolated in a `Placement::Native` task.
7. Every task is checked with `ScanTaskV1::validate()`. Task ids are `<seq>-<fnv64>`, where the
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

Reader version 1 has no features and version 2 implies `columnMapping`; versions above 3 are
rejected. Anything else (for example `typeWidening`, `variantType`, `geospatial`,
`catalogManaged`, unknown names) fails with `PlanError::UnsupportedFeature`. Features the kernel
itself cannot read are rejected while the snapshot is built and are reported the same way with
`feature: "kernel"`.
