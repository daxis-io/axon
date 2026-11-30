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
4. Each `add.path` is resolved against the table root to an absolute URL. A file (or `p`-type
   DV) whose scheme or authority differs from the table root's is rejected with
   `PlanError::CrossStorePath` before any read: Milestone 1 plans same-store files only.
   `FileTaskV1.path` is that absolute URL (percent-encoded; the object key is its
   percent-decoded URL path). URL-joining it onto `root_uri` is a no-op, so leaves that join
   keep working.
5. Each footer is read with a suffix range request sized from `add.size` (no HEAD), using the
   Parquet metadata push decoder. Row groups give `num_rows`, file-relative `first_row_index` and
   projected compressed/uncompressed bytes of the physical columns, matched per column mapping
   mode: `None` by logical name, `Name` by physical name, `Id` by `parquet.field.id` only (by
   physical name only if the file has no field ids at all). Leaves must use the same rule.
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
