# Distributed Delta execution

This workspace lays the foundation for local Delta scan fan-out. A native coordinator pins one Delta snapshot and emits tasks; native and wasm leaves read Parquet, apply deletion vectors before filtering and partial aggregation, and return bounded partial results. A reducer merges those results. Laplace (alex-holovach/laplace) is an ideas-only reference; no code is copied from it.

`axon-scan-task` defines version 1: query/task/attempt identity, pinned table URI and version, column mapping and reader features, physical and logical Delta schema JSON, kernel predicate JSON, file metadata and partition values, Delta deletion-vector descriptors, kernel expression JSON transforms, row groups, projection, residual predicate, aggregate specifications and resource limits. Each row group's `first_row_index` is its position in the **original file**; deletion-vector positions remain file-relative when tasks split a file. Results carry either Arrow IPC or partial aggregate states, typed errors and scan metrics. Empty Sum/Min/Max/Avg states are `None` only; Min/Max ignore nulls. Float Min/Max use `f64::total_cmp` after canonicalizing NaN to positive NaN (greatest). Count and Int64 Sum use checked arithmetic and report `ArithmeticOverflow` on overflow. Float sums depend on merge order due to rounding. Average sum is `None` exactly when its count is zero. Decimal128 values are canonical unscaled base-10 i128 values, with precision 1–38, scale 0–precision, and digits within precision. Binary scalars and Arrow IPC use standard padded base64.

`axon_scan_task::location` is the contract for all file and deletion-vector locations. Validate the original root spelling before normalization: `scheme://authority/path` or `file:/path`, at most one trailing slash, no empty or dot segments. Decode each path segment strictly once; reject decoded separators, backslash, C0 controls, DEL, `?`, and `#`. File URLs must be strictly below the root with the same scheme (case-insensitive) and exact authority; `file://localhost` and an empty file authority are equivalent. Resolution returns a canonical percent-encoded URL and the once-decoded full object key without a leading slash. Inline (`i`) deletion vectors have no location; absolute (`p`) vectors must supply a contained absolute URL; UUID (`u`) vectors use Delta's Z85 UUID and safe relative prefix. `ScanTaskV1::validate` applies these rules to every file and deletion vector. Coordinators and leaves must use this contract rather than independently normalizing locations. Absolute files and `p` DVs outside the root (such as in shallow clones) are valid Delta but unsupported in M1. Table-root folder names containing encoded `?` or `#` are also unsupported in M1.

Version 1 readers reject other versions and unknown fields, including nested contract fields, and duplicate partition keys. Nullable fields must be present except that a missing deletion-vector offset decodes as null. Opaque kernel JSON is interpreted by its consumer. Use `ScanTaskV1::from_json` / `LeafResultV1::from_json` for typed decode errors and call `validate()` on tasks and results before use. JSON integer values beyond 2^53 cannot be represented exactly by JavaScript Number consumers; preserve them with a lossless JSON parser. A new incompatible contract requires a new version and explicit reader support.

## Contract version 2

Version 2 adds hash-partitioned partial aggregation, exact `COUNT(DISTINCT)` and DataFusion-compatible decimal `AVG` states. It reuses the version 1 component types whose meaning is unchanged (`TableRefV1`, `FileTaskV1`, deletion vectors, row groups, `ScalarV1`, `LeafErrorV1`, `LeafMetricsV1`) and adds `ScanTaskV2`, `PartialAggSpecV2`/`AggFuncV2`, `TaskLimitsV2`, `OutputPartitioningV2`, `LeafResultV2`, `LeafPayloadV2`, `PartitionV2`, `GroupStateV2`, `AggStateV2` and `SumValueV2`.

- `output_partitioning` (nullable, must be present) is `{ num_partitions, hash }`: it requires an aggregate, `num_partitions` is 1–4096 and `hash` is `"axon-key-hash-v1"` (any other name fails to decode). Groups are partitioned by their `group_by` keys.
- `AggFuncV2::CountDistinct` needs a column and counts its distinct non-null values exactly. Its state, `CountDistinct { values }`, is the distinct set itself: non-null `ScalarV1` values of one type (variant, decimal precision/scale, timestamp zone), canonicalized like group keys (`-0.0` is `0.0`; every NaN is the canonical positive NaN), sorted strictly ascending by their key-hash value encoding (a canonical byte order, not numeric order). `COUNT(DISTINCT)` finalizes as non-nullable `Int64`.
- `TaskLimitsV2.max_distinct_values` (positive) bounds the distinct values held across every group and `CountDistinct` aggregate of one task at the leaf (`LimitExceeded`) and of one partition at the reducer. Leaves charge held distinct sets against `max_buffered_bytes` (48 bytes per value plus string or binary bytes).
- `PartitionedAggregates { num_partitions, partitions: [{ partition, groups }] }` lists only non-empty partitions, strictly ascending and below `num_partitions`, and every group's keys must hash to its partition. `validate()` checks all of it.
- Sum and Avg sums are `SumValueV2`: `Int64`, `Float64`, `Decimal128` or `Decimal256` (precision 1–76, canonical base-10 digits within precision). Version 2 decimal states match DataFusion 56: `SUM(decimal(p, s))` is `Decimal128(min(38, p + 10), s)` as in version 1, and the `AVG` sum is DataFusion's `avg` state, `Decimal128(38, s)` when `p + 13 <= 38` and `Decimal256(76, s)` otherwise (verified against `avg_udaf().state_fields` for every `p`). This closes the version 1 gap where `AVG(decimal(p >= 26))` overflowed a 38-digit sum. Arithmetic stays checked: overflow is `ArithmeticOverflow`, never a wrapped value.

`axon-key-hash-v1` (`axon_scan_task::key_hash`, `partition_of(&[ScalarV1], n)`) is `fmix64(fnv1a64(encoding)) % n`. A key tuple encodes as `u32le(count)` followed by type-tagged values (`00` Null, `01` Boolean, `02` Int64 `i64le`, `03` Float64 canonical bits `u64le`, `04` Decimal128 precision, scale and canonical text, `05` Utf8, `06` Binary base64 text, `07` Date32 `i32le`, `08` TimestampMicros `i64le` plus optional zone; text is `u64le` length then bytes). It uses no `std::hash`, seed, pointer width or endianness, so native, wasm32 and non-Rust implementations agree; `key_hash` and `partition_of` stream the encoding into the hash, so they allocate nothing whatever the key's size, and `KeyHasher` streams **borrowed** values (a row's string or binary key is hashed in place, never copied); golden vectors produced by an independent implementation are pinned in `crates/scan-task/tests/key_hash.rs`. The hash is unkeyed: chosen keys can skew partitions, which per-partition caps turn into a limit error, never a wrong result.

### Version policy

1. Version 1 is frozen: its types, JSON, validation and the coordinator's version 1 tasks and ids are unchanged. `crates/dist-harness/tests/v1_golden.rs` pins version 1 task JSON, task ids and leaf results to digests of the pre-v2 output.
2. Each version has its own Rust types. A typed reader (`ScanTaskV1::from_json`, `ScanTaskV2::from_json`, …) accepts exactly its version; `ScanTask::from_json` and `LeafResult::from_json` dispatch on `contract_version`, and any other version is `DecodeError::UnsupportedVersion`. Both versions reject unknown fields and require nullable fields to be present.
3. The coordinator emits the lowest version that expresses a request: version 2 exactly when it sets `output_partitions` or uses `COUNT(DISTINCT)`. Every task of a plan has the plan's version.
4. A leaf answers in its task's version; a reducer accepts only results of its plan's version.
5. An incompatible change to a version needs a new version and explicit reader support; a different partitioning hash needs a new hash name.
6. Version 3 is internal (see [Contract version 3](#contract-version-3)). `POST /scan` and the version-dispatching readers never accept it, so a version 3 document sent there is `UnsupportedVersion(3)`, exactly as before it existed.

## Design note: partitioned final aggregation

Before version 2, every leaf's partial groups converged on one reducer, so the coordinator held every group of the query, and exact `COUNT(DISTINCT)` could not be expressed at all (per-leaf distinct counts cannot be summed: a value seen by two leaves would count twice).

**Partitioning.** A partitioned task routes each finished group to `partition_of(keys, P)` and emits one slice per non-empty partition. Equal keys hash equally on every leaf (the encoding uses the group-key canonicalization), so all partial states of a group meet in one partition, and no group spans two. `P` independent reducers each merge only their partition's slices; their outputs are disjoint by key, so the result is their concatenation, and a partition can be retried or finalized without touching the others.

**Bounded state.** A leaf holds at most `max_groups` groups and `max_distinct_values` distinct values (charged against `max_buffered_bytes`) and returns at most `max_output_bytes`. Each partition reducer enforces the same caps on its own state and fails closed (`GroupLimit`, `DistinctLimit`) rather than spilling or approximating. Because the hash spreads keys uniformly, a reducer holds about `G / P` of the query's `G` groups and about `D / P` of its distinct values, so choosing `P >= G / max_groups` (with headroom) keeps every reducer within one leaf-sized budget however large `G` grows. The harness measures it: 109,911 groups (DV table, 32 tasks) peak at 14,048 groups per reducer with `P = 8` (ideal 13,739) and 1,803 with `P = 64` (ideal 1,717); with a 16,384-group cap the unpartitioned query fails and `P = 8` and `P = 64` succeed. Exact `COUNT(DISTINCT)` is mergeable because a group's distinct set travels with the group: the reducer unions sorted sets exactly, with no cross-reducer step. Limits remain: a global aggregate (no `GROUP BY`) is one group in one partition, so a global `COUNT(DISTINCT)` is bounded by one reducer's `max_distinct_values`; scaling it needs a later two-phase plan that partitions by the distinct value. A hot key is one group and costs one state, but a hot key's distinct set is not split.

**Bounded exchange.** Merged state alone is not enough: slices waiting to be merged are state too. Partition reducers merge each slice as it arrives (no inbox), and the harness's in-memory exchange queues at most `max_queued_slices` slices and `max_queued_bytes` bytes between acceptance and merge, with backpressure on acceptance. So memory is bounded by the leaf results in flight (`max_concurrency`), the queue bounds, and each reducer's caps, independent of the number of tasks: 500 tasks repeating the same groups hold exactly the merged state that 50 do, with the queue at its 4-slice bound.

**Exchange through object storage (later).** The harness models the exchange in memory. Between Workers and Containers, leaves would write each task attempt's slices to attempt-scoped objects, for example `exchange/{query_id}/p={partition}/{task_id}/{attempt}`, and report the payload digest in their result. The coordinator keeps the existing exactly-once ledger (one accepted attempt and digest per task) and hands each reducer the accepted `(task_id, attempt, digest)` list for its partition. Reducer `p`, a Worker for small partitions or a Container for large ones, reads only those objects, verifies digests, merges under its caps, finalizes, and writes `out/{query_id}/p={partition}`, which the coordinator concatenates or streams. Stale or duplicate attempts are never read, a failed reducer reruns alone from the same objects, and no Worker ever connects to another or holds more than its partition.

## Contract version 3

Version 3 is the internal envelope for object-backed execution (Milestone 3). It lives in `axon_scan_task::v3`, is never served on `POST /scan`, and leaves versions 1 and 2 byte-identical (`v1_golden` and the version 2 fixtures are unchanged). Its JSON is pinned by golden fixtures in `crates/scan-task/tests/fixtures/v3/`. `crates/scan-task/tests/contract_v3.rs` round-trips each fixture byte for byte and validates it. Version 3 may still gain fields while Milestone 3 is open; every such change is a deliberate golden update (`BLESS_V3_GOLDENS=1`), and it freezes like version 2 once a release depends on it. Every document has a typed reader (`::from_json`, which rejects other versions, unknown fields and missing nullable fields) and a typed `validate()` returning `ValidationErrorV3`.

**Identity.** `TaskIdentityV3` has six fields:

- `execution_id`;
- `plan_digest` (SHA-256 of the physical plan);
- `stage_id`;
- `task_id`;
- `fence`, the attempt fence (u64, at least 1);
- `invocation_id`, unique per dispatched copy, so concurrent resends never share keys.

Identifiers are 1–128 bytes. They obey the location segment rules (no `/`, `\`, `?`, `#`, control characters or dot segments) and may not start with `_`, which is reserved for protocol records. Consumers name what they read with `SealedInputRefV3`: input port, input root, producing stage, input partition, schema fingerprint and the seal's `ObjectRefV3` (key, size, SHA-256). Every part entry carries its output partition.

**Tasks.** A `TaskEnvelopeV3` carries `identity`, an absolute `deadline_at_ms` and one `TaskKindV3`:

- `ScanToObjects { scan: Box<ScanTaskV2>, sink }`. The scan's `query_id`, `task_id` and `attempt` must equal the identity's execution, task and fence. The output root may not overlap the table root. A Parquet export takes rows, not aggregate states. A partitioned aggregate needs the same hash partitioning in its sink.
- `RunPartition { operator, inputs, output_partition, sink }`. It takes 1–64 sealed inputs, each with its seal at the derived key, none from its own stage, and no duplicate port, stage and partition. `OperatorSpecV3` is `Noop` (the envelope placeholder; its golden is unchanged), `FinalAggregate { spec, partition, limits }` (see [remote partitioned reducers](#workload-3-over-object-storage-remote-partitioned-reducers)), `HashJoin { spec, partition, limits }` (see [the distributed hash join](#workload-5-over-object-storage-distributed-inner-hash-join)), `HashJoinProbeSplit { spec, partition, split, limits }` or `BroadcastJoin { spec, probe, limits }` (see [broadcast joins and skew controls](#join-routes-broadcast-joins-and-skew-controls)), or `SortRun { spec, limits }`, `MergeRuns { spec, limits }` and `RowNumber { spec, partition, limits }` (see [ORDER BY, top-k and ROW_NUMBER](#workload-6-over-object-storage-order-by-top-k-and-row_number)).

`SinkSpecV3` fixes the sink:

- the output (`ParquetExport`, `ArrowIpcExchange` (a placeholder no executor writes), `AggregateStateExchange`, whose parts use the `axon-agg-state-v1` codec, `RowExchange`, whose parts use the `axon-row-exchange-v1` Arrow IPC codec, `BroadcastExchange`, the same codec with single routing: a broadcast join's build, or `SortedRunExchange`, whose parts use the `axon-sorted-run-v1` codec: the row exchange's framing with the run's order declared in the header);
- an output root, parsed with the shared `location` rules. Executors accept it only inside their configured authorized root (`SinkSpecV3::authorize`), so a task can never name another bucket or prefix;
- a versioned partitioning: `{ version: 1, scheme: Single | Columns { columns } | Hash { "axon-key-hash-v1", columns, num_partitions } }`;
- the schema fingerprint;
- the part target bytes;
- caps: `max_parts`, `max_open_partitions` and `max_bytes`.

**Results.** A `TaskResultV3` is `ObjectsWritten { receipt: CompletionReceiptRefV3 }` or a `LeafErrorV1`, and never carries rows. The receipt reference is the receipt's key, size and SHA-256 plus totals (parts, rows, bytes, pages). The receipt records the task's fixed `output_partition`, if it has one, and names a paged manifest. Each `ManifestPageV3` holds 1–1,024 `PartEntryV3 { key, partition, partition_values, sequence, codec, rows, bytes, checksum: { algorithm: "sha256", value } }` and links the previous page by key, size and checksum. The receipt references the last page, so readers walk pages last to first and verify each one before use. Partition values encode to at most 1 KiB per entry, and partitioning has at most 32 columns of at most 256 bytes.

**Records.** These are coordinator-only:

- `StagePlanV3`: the planned tasks (`PlannedTaskV3 { task_id, output_partition }`), the stage's output, schema, partitioning and sink caps.
- `TaskFenceRecordV3`: the fence, a unique `grant_id`, the current and latest lease expiry, the execution's deadline, then a frozen `winner` or a `closed` closure (never both). The closure is `Cancelled`, `DeadlineExceeded` or `ExecutionPublished`.
- `StageSealV3`: one winner per planned task. Its closure tombstone `StageClosedV3` shares the seal's key, so a stage is sealed or closed, never both.
- `ExecutionRecordV3`: the deadline, the registered stages (at most 256) and the state. The state is `Running`, `Published`, or `Cancelled` / `DeadlineExceeded` with `fenced`. `fenced: false` is the observable **closing** phase, `fenced: true` is closed.

Every stored document type has a byte ceiling (`MAX_*_BYTES_V3`). Writers refuse to create a larger document, and readers bound the store read by it.

**Keys.** `v3::keys::OutputRootV3` derives every key from validated identifiers. Each one is percent-encoded with the shared `location::encode_segment`. The key is built as a canonical absolute URL under the root, so an identifier such as `job:1` is never taken for a URL scheme, and resolved with `TableRoot::resolve_file`, so every key is strictly below the root. Coordinator records live under `_control/`, apart from the data executors write. A deployment can therefore deny executors that prefix: an IAM policy on S3, or a separate bucket on R2. Fences and sequences are 20-digit zero-padded decimals, and partitions and pages 10-digit, so listing order is numeric order:

```text
<root>/_control/<execution>/_execution.json                            execution record (CAS)
<root>/_control/<execution>/<stage>/_stage.json                        stage plan (create-only)
<root>/_control/<execution>/<stage>/_seal.json                         stage seal or closure (create-only)
<root>/_control/<execution>/<stage>/<task>/_fence.json                 task fence record (CAS)
<root>/<execution>/<stage>/<task>/<fence>/<invocation>/_receipt.json            completion receipt
<root>/<execution>/<stage>/<task>/<fence>/<invocation>/_manifest/<page>.json    manifest page
<root>/<execution>/<stage>/<task>/<fence>/<invocation>/<partition>/<sequence>.<parquet|arrows|aggstate|rows>
```

**Commit protocol.** [`axon-object-commit`](crates/object-commit/README.md) implements exactly-once acceptance over two conditional writes: create-only and ETag compare-and-swap.

```text
 executor (per invocation)              store                         coordinator
 parts, pages ──create-only──▶ <task>/<fence>/<inv>/...
 receipt ─────create-only──▶ .../_receipt.json   (commit point)
 result { receipt ref } ───────────────────────────────────────────▶ accept: verify receipt,
                                                                       every page and every part
                                 _fence.json ◀──CAS── winner (current fence, open, before deadline)
                                 _seal.json  ◀──create── exactly the planned tasks' frozen winners
                             _execution.json ◀──CAS── Published (verified seal, before deadline)
                             _execution.json ◀──CAS── Cancelled | DeadlineExceeded, then every
                                 unwon _fence.json ◀──CAS── closed, every missing _seal.json ◀── closure,
                             _execution.json ◀──CAS── fenced → return
 consumer ──▶ seal ──▶ receipts ──▶ pages ──▶ parts   (bounded, size + SHA-256 + identity at each step)
```

Each transition commits in one store operation on an object that closing fences before it returns, which gives these guarantees:

- At most one winner per task. A winner is frozen only after its receipt, page chain and every part are verified.
- A seal is exactly the planned tasks' frozen winners. An existing seal is endorsed only if it equals the rebuilt one.
- Closing is two-phase. The terminal decision (publish vs cancel vs deadline) is one atomic CAS. While closing, an in-flight accept or seal may land but can never be published, and later calls return each task's and stage's decided outcome. Once `cancel` or `expire_deadline` returns, nothing commits. Only a `Published` execution's seal is externally visible output, read through the execution record's exact `Published { stage_id, seal }` (`SealedInput::open_published`). An accept or seal that only becomes eligible after the decision never commits.
- Only a verified seal is published.
- Deadlines are checked at each commit with a clock-skew allowance.
- A lost acknowledgement is resolved by reading back, never by overwriting. A fence grant is claimed only if its own unique grant id landed.
- GC deletes only canonical attempt objects of planned tasks that can never be accepted, after the task's latest lease plus a skew allowance. It never deletes records, seals, winners, or another (nested) root's objects.

The crate README's "State machine and invariants" section is the normative description. Local R2 (`wrangler dev --local`) honours create-only, `If-Match` and bounded reads in both `onlyIf` spellings (`crates/object-commit/scripts/r2-conditional-parity.sh`, strict by default). Hosted R2 parity is a later gate.

**Later pull requests** add:

- more `RunPartition` operators (range-partitioned sorts and other window functions; the row exchange and partitioned inner hash joins landed in Milestone 3 PR 4, broadcast joins and skew controls in PR 5, sorts, top-k and `ROW_NUMBER` in PR 6);
- a per-partition index for manifest fan-in (today every reducer walks every receipt and page of its input stage, reading only its own partition's parts);
- execution-level scratch expiry;
- hosted R2 qualification.

## Workload 4: manifest-only Parquet export

The first version 3 workload writes a scan's rows as standalone Parquet parts and returns only manifests. It is Milestone 3 PR 2, built on the commit protocol above.

```text
 harness (coordinator)                                executors (Worker / native)              output root (R2 / S3)
 plan_export ─▶ stage plan, one ScanToObjects per task
 start + register_stage ──────────────────────────────────────────────────────────────────▶ _control/…/_execution.json, _stage.json, _fence.json
 begin_attempt (fence f) ─▶ POST /v3/tasks {identity f/inv, scan, sink} ─▶ scan ▶ DV ▶ logical ▶ filter
                                                                          ▶ route ▶ encode ▶ parts ──▶ <task>/<f>/<inv>/<partition>/<seq>.parquet
                                                                          ▶ pages, receipt ──────────▶ _manifest/…, _receipt.json
 accept(receipt ref) ◀───────────── TaskResultV3 { receipt ref } (≈580 bytes, never rows)
   verifies receipt, pages and every part (size, SHA-256, ParquetPartInspector fingerprint)
 seal + publish ───────────────────────────────────────────────────────────────────────────▶ _control/…/_seal.json, _execution.json = Published
 read_export: execution ▶ seal ▶ receipts ▶ pages ▶ parts (size, SHA-256, schema fingerprint)
```

- **Planning** (`ScanCoordinator::plan_export`): a row `ScanRequest` plus an `ExportSpec` (output root, partitioning, part target, caps) becomes one `ScanToObjects` envelope per planned task, with the same snapshot, task ids and placement as a row scan. The part target defaults to 4 MiB for Worker tasks and 32 MiB for native tasks. The schema fingerprint is the leaf's own output schema (`axon_scan_leaf::export::export_fingerprint`), so a leaf refuses a sink that does not describe what it writes. It is derived from the plan's template, so it exists even when nothing is read. A snapshot that selects no files (an empty table, or a predicate pruning every file) plans one known-empty task (`empty`). The coordinator completes that task itself with an empty receipt through the protocol's writer, then seals and publishes a verified zero-row export. The output root may not share objects with the table: roots are compared by physical store (`s3://` and `r2://` name the same bucket) and decoded segments.
- **Sink** (`axon_scan_leaf::export`): the bounded sink sits after deletion vectors, logical reconstruction and the residual filter. It routes rows by the partitioning. `Single` writes partition 0. `Columns` uses Delta-style partitions: the columns leave the part files, and each part's typed `partition_values` in the manifest are authoritative, with a task-local ordinal. Float columns are refused because their values do not round-trip as keys. `Hash` uses `axon-key-hash-v1` with the group-key coercion, so an export and a partitioned aggregate place every key in the same partition. Each open partition has its own `ArrowWriter` (plain encoding, 64 KiB Snappy pages, one row group per part). A part file always records its rows: when no output column remains in it (only partition columns, or nothing projected), it holds one all-null placeholder column, `_axon_rows`.
  - **Memory guarantee.** `max_buffered_bytes` is a *conservative accounting proxy*, not a byte-exact allocator.
    - **What is reserved.** Every allocation that grows with the input is reserved against it before it is made:
      - decoder fetches;
      - the decoded batch: an export sizes rows per batch from the projected columns' decoded width plus what rebuilding a row adds (about `max_buffered_bytes / 16` per batch);
      - **reconstruction**:
        - dictionary-encoded strings and binaries are decoded as Arrow dictionaries and expanded by the leaf, not inside the Parquet reader;
        - literal columns (partition values, missing columns, the row index) are rebuilt once per row;
        - nested fields added after a file was written (schema evolution) are null-filled; their cost is derived recursively from the decoded arrays against the requested types (structs, list elements and map entries), exactly as `conform` will build them; a sliced list or map (a range of a larger batch) rebuilds only the elements its offsets reference, with its offsets rebased (charged), never its parent's whole child array;
        - each row range is admitted at its exact size (expansion from the keys, literals at their width, evolution nulls) before it is built;
        - a decoded batch whose reconstruction exceeds the per-batch allowance is processed in smaller ranges;
        - **dictionary→plain fallback** (Parquet 60's reader expands a batch's dictionary rows itself when it meets a plain page):
          - before a batch is requested, each hinted chunk that its page-encoding statistics do not prove all-dictionary has its dictionary page read (that page only);
          - the page's declared uncompressed size (its header) is admitted before it is decompressed; if it does not fit, that is `LimitExceeded`. An unparseable header is bounded by the chunk's uncompressed size;
          - the page is then scanned for the longest value;
          - a non-repeated leaf is bounded per row by that length;
          - a repeated leaf (inside a list or map) can hold any number of values in one row, so it is bounded by its whole chunk, `num_values × longest`, whatever the batch's rows;
          - batch rows are capped so the bound fits the per-batch allowance, one row a batch once a repeated leaf's chunk bound alone passes it;
          - one row's bound over what the budget leaves is `LimitExceeded` before decoding;
          - an unreadable dictionary page falls back to the chunk's uncompressed size as the bound;
      - **routing**:
        - lazy slices;
        - the assignment and grouped indices are reserved first;
        - partition groups are materialized **one at a time**, each `take` reserved (the slice's bytes plus 512 bytes per array it builds);
        - fitted pieces are produced lazily;
      - column-partition values: refused at the manifest's 1,024-byte limit **before** they are cloned (their own bytes already exceed it), and otherwise counted exactly without building the JSON;
      - open writers: their reported memory plus 4.5 KiB per leaf column of column-writer state that `memory_size` does not report (measured on parquet 60), reserved before a writer opens; a schema whose single writer exceeds the writers' share is `LimitExceeded` before any row is read;
      - closing a part (its output buffer), and re-encoding a footer-dominated multi-row part: its decoded rows, then **one child at a time**, each child's writer and output reserved and the child handed out (written) before the next is encoded;
      - a written part's retained buffer capacity plus its upload copies (`upload_copies`: 2 on the Worker, 0 natively);
      - the manifest (each entry at its real key length and partition values; a page's JSON and copies when it is written);
      - the last page and the receipt (with copies) before the writer's `finish`.

      A check that fails is `LimitExceeded`, before the allocation, and the accounted peak never exceeds the limit.
    - **The guarantee.** Measured peak heap stays **at most `2 × max_buffered_bytes + 8 MiB`** above what was live before the task:
      - the factor 2 covers what the proxy does not see byte for byte: allocator capacity growth, Arrow buffer padding, and the scan pipeline's transient copies of a decoded batch;
      - the 8 MiB covers fixed state: writer and schema structures, Parquet metadata, the compiled plan and the task.
    - **Evidence.** It is measured with a counting global allocator (`scan-leaf/tests/export_memory.rs`) and in the Worker e2e (WASM linear memory). The allocator scenarios include the input shapes the proxy used to miss:
      - a 4 KiB partition literal and a dictionary-encoded 4 KiB string, each on thousands of rows (8,192 rows of either would be 32 MiB at once);
      - the `LimitExceeded` path of each at 1.5 MiB under a 1 MiB budget;
      - 256 hash partitions of a 128-boolean projection;
      - 512 nullable fields added to a struct of an 8,192-row file;
      - a dictionary→plain fallback after 6,000 references to one 4 KiB string;
      - a footer-dominated part split into 512 one-row children.
  - **Sink budget.** Within that, open writers share half of the sink budget `min(max_buffered_bytes / 2, executor cap)`; the other half covers closing one part. When the writers' half is full, the largest writer closes early. When `max_open_partitions` writers are open, the least recently written one closes.
  - **Part size contract.** `part_target_bytes` is **advisory**: a writer closes once it holds at least the target, capped at the writers' half. The **hard per-part ceiling** is `min(2 × part_target_bytes, max_bytes, 256 MiB)`, where 256 MiB is the protocol's default part read budget. It is checked on the encoded part before upload. A writer closes before a piece would take it past the ceiling. Every piece is split by its **own** rows' widths (not the batch average) until it is at most half the ceiling, so adjacent wide rows land in separate parts. A multi-row part that the footer pushes over the ceiling (each row fits, all of them together do not) is decoded back and re-encoded as parts of half its rows. Only a single row plus the footer over the ceiling is `LimitExceeded`.
  - `max_parts` and `max_bytes` fail typed (`LimitExceeded`). Each part is written create-only before more rows are encoded. The absolute deadline is checked through the scan, before every part and before the receipt.
- **Executors**: `POST /v3/tasks` on the Worker (R2 binding `OUTPUT`) and the native executor (`object_store`).
  - **Output root.** Each executor has a separately configured `OUTPUT_URI_PREFIX`; unset or empty means not configured, on both runtimes. It may not share objects with `TABLE_URI_PREFIX`: roots are compared by physical store and segments, and local `file:///` roots by filesystem identity as well (canonicalized existing ancestor, case-insensitive). The identity check covers the configured prefixes and every actual sink root (`check_sink_root`, natively, before registration and before a write). The resolved sink must lie inside the resolved authorized root, with no reserved segment below it, and must not nest with the resolved table root, so a sink directory that is a symlink into the table, into another directory, or into `_control/` is refused. Every sink root must lie inside it with no reserved (`_`-prefixed) segment below it, so a task can never write the coordinator's `_control/` records.
  - **Error order.** Both runtimes check, in order: credentials (401, an unreadable one included), executor configuration, admission (`busy`), body size, JSON and contract version, identity (`invalid_task_identity`), and then the output (503 `output_not_configured` when absent, `invalid_output_config` when unusable).
  - **Native startup.** An unusable output configuration does not stop the native executor: `/scan` keeps serving.
  - **`/scan` is byte-identical.** It still answers a version 3 body with `unsupported_contract_version`.
  - **Answers.** The answer is the `TaskResultV3`. Sink and memory metrics travel out of band in `x-axon-export-metrics`.
- **Coordinator** (`axon_dist_harness::run_export`): before starting the execution, it checks every sink root, the placement prerequisites (a native pool) and, at planning, the partitioning against the output schema. That check also runs for an empty or fully pruned input, so an invalid spec fails the same way whatever the input.
  - **Ownership.**
    - **Run digest.** Each run commits under its own digest: the plan digest bound to a random per-run owner token (the coordinator instance id), `SHA-256("axon-export-run-v1\n" || plan digest || "\n" || owner)`. `SealedExport::plan_digest` is this run digest.
    - **Proof of creation.** The execution record persists the digest, so a `Running` record carrying it was created by this run; an ambiguous start is reconciled by reading the record back.
    - **Conflicts.** Any other record under the id, an identical concurrent run included, is `ExportError::Conflict`, returned without touching it. Only the creator ever cancels.
    - **Deadlines.** Deadlines are real instants: `deadline_ms` must be in `1..=MAX_EXPORT_DEADLINE_MS` (7 days), never saturated to a value two runs could share.
  - **Publication.** The stage is sealed, and its totals are read back and verified *before* publication. The creator settles a failed or unacknowledged publish:
    - a terminal state that the protocol's publish itself reports settles it at once (this seal published: success; anything else, such as a cancellation that won after the totals were verified: definitive failure), with no re-read and no cancellation;
    - otherwise it reconciles against the record, whose first successful read classifies every terminal state: this seal published is success; any other terminal state (cancelled, deadline exceeded) is a definitive failure, with no cancellation attempt;
    - only when the record reads `Running` (or cannot be read) does it cancel;
    - a cancellation refused because this seal is published (a publish that landed late) is success;
    - if storage prevents establishing either terminal state, the result is `ExportError::OutcomeUnknown`, and a later read of the execution record settles it.

    Nothing runs after a successful publish.
  - **Retries.** Structured 503s retry at a new fence only for `busy` and `lease_expired`; configuration 503s (`invalid_output_config`, `output_not_configured`, ...) do not. It then grants fences, dispatches in process or over HTTP by placement, and accepts receipts. It retries `Io`/`Internal` failures and transient HTTP failures at a new fence; permanent client errors (authentication, an invalid answer) are not retried. Any failure of an execution this run created, before publication, cancels it, so nothing is published. It then seals and publishes. It returns only a `SealedExport` reference and bounded counters, whose winners, parts, rows and bytes come from the published seal, read back and verified. An ambiguous HTTP resend gets a fresh random invocation id. The coordinator's instance id is `native::random_instance_id()`. Fault injection covers concurrent duplicate invocations, duplicate deliveries and lost answers. The commit protocol is reached through one adapter file (`dist-harness/src/export/commit.rs`; `scan-leaf/src/export/commit.rs` on the writer side). Acceptance reads and verifies every part before it freezes a winner, through `axon_scan_leaf::export::ParquetPartInspector`. The inspector decodes only the borrowed footer (no copy, no column data) and recomputes the schema fingerprint from the embedded output schema. Through `PartInspector::inspect_entry` (an additive hook with a default, added to `axon-object-commit` here), it also checks:
  - that the footer's rows are the manifest entry's;
  - that each partition value can rebuild its column: `check_partition_value`, the same check the decoder applies (nullability, integer range, decimal precision and scale, timestamp zone). A value such as `Int64(300)` for an `Int8` column is refused at acceptance, not first at decode.
- **Readback** (`read_export`) verifies everything from contract documents alone:
  - every read is bounded by its declared size and the document ceilings;
  - the execution record is validated (this execution and plan digest, `Published` with this seal);
  - every derived key (seal, receipt, page) is checked before it is read;
  - each verified page's parts are visited as the page is read, so one page is held at a time.

  It works for all three partitionings. The protocol's `SealedInput::open_published` serves numbered partitions only (not column partitions), and a test checks the two agree on hash exports.

**Measured** (review round 4 head, re-checked by its fresh-clone gates; debug builds, Apple silicon, heavily loaded host). Two figures per run, plus a heap figure:
- **Sink peak**: the encoder's accounted peak, about 2× the part size (a closing part's pages and its output buffer coexist).
- **Task peak** (`peak_buffered_bytes`): everything the task held at a passed reservation, upload copies included; never above `max_buffered_bytes`.
- **Heap high-water**: the guarantee's measure, against the bound `2 × max_buffered_bytes + 8 MiB`.

Parts exceed the advisory target (33.99 MB for 32 MiB) but stay under the hard ceiling (64 MiB).

| Executor | Target / ceiling / sink budget / task limit | Largest part | Sink peak | Task peak | Heap high-water (bound) |
|---|---|---|---|---|---|
| native (`qualify --export-memory-rows 250000`) | 32 MiB / 64 MiB / 128 MiB / 256 MiB | 33.99 MB | 67.9 MB | 69.4 MB | n/a |
| native, Worker-sized budget | 4 MiB / 8 MiB / 8 MiB / 16 MiB | 4.09 MB | 8.23 MB | 9.72 MB | n/a |
| Worker, wasm32 (`e2e-fanout.sh`, local Miniflare; 2 upload copies reserved) | 4 MiB / 8 MiB / 8 MiB / 16 MiB | 3.87 MB | 7.75 MB | 13.14 MB | WASM linear memory 15.1 MiB (15,859,712 bytes) after the task (bound 40 MiB; the binding's JavaScript copy is on the JS heap) |
| native, counting allocator: wide projection (rows up to 8 KiB) | 128 KiB / 256 KiB / 2 MiB / 4 MiB | 0.26 MB | n/a | 2.40 MB | 3.5 MB (16 MiB) |
| native, counting allocator: 64 hash partitions, variable widths | 256 KiB / 512 KiB / 4 MiB / 8 MiB | 64 KB | n/a | 3.74 MB | 5.5 MB (24 MiB) |
| native, counting allocator: 3,000 tiny parts, 128-byte ids, 400-byte root path | 64 KiB / 128 KiB / 2 MiB / 4 MiB | 867 B | n/a | 3.62 MB | 8.5 MB, stored manifest pages included (16 MiB) |
| native, counting allocator: 4 KiB partition literal, 20,000 rows | 256 KiB / 512 KiB / 2 MiB / 4 MiB | 0.22 MB | n/a | 1.00 MB | 1.4 MB (16 MiB) |
| native, counting allocator: 1.5 MiB partition literal | 256 KiB / 512 KiB / 512 KiB / 1 MiB | `LimitExceeded` before reconstruction | n/a | 527 B | 3.1 MB (10 MiB) |
| native, counting allocator: dictionary-encoded 4 KiB string, 10,000 rows | 256 KiB / 512 KiB / 2 MiB / 4 MiB | 0.21 MB | n/a | 0.94 MB | 1.4 MB (16 MiB) |
| native, counting allocator: dictionary-encoded 1.5 MiB string | 256 KiB / 512 KiB / 512 KiB / 1 MiB | `LimitExceeded` before expansion | n/a | 148 KB | 3.2 MB (10 MiB) |
| native, counting allocator: 256 hash partitions, 128 booleans | 64 KiB / 128 KiB / 2 MiB / 4 MiB | 33 KB | n/a | 1.23 MB | 2.2 MB (16 MiB) |
| native, counting allocator: 512 nullable fields added to a struct, 8,192 rows | 256 KiB / 512 KiB / 2 MiB / 4 MiB | `LimitExceeded` before any row is read (one writer of 514 leaf columns: 2.3 MiB of column state) | n/a | 0 | 0.55 MB (16 MiB) |
| native, counting allocator: the same at a 16 MiB budget | 1 MiB / 2 MiB / 8 MiB / 16 MiB | 0.21 MB | n/a | 4.34 MB | 4.7 MB (40 MiB); 35.1 MB with the evolution cost removed |
| native, counting allocator: dictionary→plain fallback after 6,000 refs to a 4 KiB string | 256 KiB / 512 KiB / 2 MiB / 4 MiB | 0.24 MB | n/a | 1.01 MB | 1.6 MB (16 MiB); 59.2 MB with the batch cap removed |
| native, counting allocator: fallback with a 1.5 MiB dictionary string | 256 KiB / 512 KiB / 512 KiB / 1 MiB | `LimitExceeded` before its dictionary page is decompressed | n/a | 0.60 MB | 9 KB (10 MiB) |
| native, counting allocator: 1,024 lists of 32 structs that gained 128 nullable fields, in sliced ranges | 256 KiB / 512 KiB / 2 MiB / 4 MiB | 0.21 MB | n/a | 1.21 MB | 2.9 MB (16 MiB); 27.6 MB rebuilding whole child arrays |
| native, counting allocator: one list row of 6,000 refs to a 4 KiB dictionary string, then plain pages | 256 KiB / 512 KiB / 2 MiB / 4 MiB | `LimitExceeded` before decoding | n/a | 0.13 MB | 78 KB (16 MiB); 59.4 MB bounding the repeated leaf per row |
| native, counting allocator: a ~13 MiB dictionary page stored in ~0.6 MB, 2 MiB budget | 256 KiB / 512 KiB / 1 MiB / 2 MiB | `LimitExceeded` before decompressing | n/a | 0.64 MB | 9 KB (12 MiB); 28.0 MB decompressing it unadmitted |
| encoder, counting allocator: footer-dominated split into 512 one-row children (40 columns, 1,000-byte names) | ceiling = a one-row file (197.5 KB) + 256 B; task limit 4 MiB | 197.8 KB | n/a | 0.83 MB | 1.4 MB (16 MiB) |

Routing a column-partition value of 4 MiB, or 600 quotes that JSON escapes to 1,200 bytes, is refused after 328 bytes of heap (the value is never cloned).

Dictionary encoding is off. On parquet 60 a dictionary writer held 9.9 MB for 3.2 MB of encoded pages at 100k rows, with a 148 KB floor for three columns. Plain pages keep a writer's memory near its part's size, so the target bounds memory.

The coordinator holds one receipt reference per task. In `coordinator_payload_stays_flat_as_output_grows`, 32× the rows and over 8× the bytes leave the largest result within 16 bytes (the digits of its totals). The qualify run's largest result is 579 bytes.

## Workload 3 over object storage: remote partitioned reducers

Milestone 3 PR 3 moves the version 2 partitioned final aggregation out of the harness process. Partial aggregate states travel through object storage (R2, S3) and one native reducer task per hash partition merges them. The coordinator never holds a group, a state or a row.

```text
 harness (coordinator)            stage 1 `partial` (Workers or native)              stage 2 `final` (native only)           output root
 plan_reduce ─▶ two stage plans, one plan digest
 start + register both stages ───────────────────────────────────────────────────────────────────────────────────────▶ _control/<exec>/…
 per scan task: fence ─▶ ScanToObjects{scan, AggregateStateExchange sink}
                          scan ▶ DV ▶ filter ▶ partial aggregate ▶ route by axon-key-hash-v1
                          ▶ per partition: groups sorted ▶ axon-agg-state-v1 parts ────────────────────────────────▶ partial/<task>/<f>/<inv>/<p>/<seq>.aggstate
 accept (ExchangePartInspector) ◀── receipt ref
 seal `partial` (not published) ──────────────────────────────────────────────────────────────────────────────────────▶ _control/<exec>/partial/_seal.json
 per partition p: fence ─▶ RunPartition{FinalAggregate{spec, p, limits}, input = partial seal / partition p}
                                                     consumer: seal ▶ receipts ▶ pages ▶ parts of p only
                                                     decode ▶ PartitionReducer merge (caps) ▶ finalize
                                                     ▶ Parquet parts in output partition p ──────────────────────▶ final/reduce-p/<f>/<inv>/<p>/<seq>.parquet
 accept ◀── receipt ref
 seal + publish `final` ───────────────────────────────────────────────────────────────────────────────────────────────▶ _control/<exec>/final/_seal.json, Published
 read_reduce: execution ▶ seal ▶ receipts ▶ pages ▶ parts (verified) ▶ rows
```

**Contract.** Additive to version 3; no version 1, version 2 or earlier version 3 bytes change, and new goldens pin the additions (`tests/contract_v3_reduce.rs`: `task-scan-to-objects-agg-state`, `task-run-partition-final-aggregate`, `agg-state-part.aggstate` and the spec fingerprint).

- `OutputKindV3::AggregateStateExchange` writes `PartCodecV3::AggStateV1` parts (`.aggstate`). Only an aggregate `ScanToObjects` may use it (a row scan or any `RunPartition`, `Noop` included, with that sink is refused at validation), and its sink partitioning is the scan's own: `Hash { axon-key-hash-v1, group_by, P }` when the scan is partitioned, `Single` otherwise.
- `AggStateSpecV3 { aggregate, input_fields }`: the partial aggregate and the Arrow type the leaf reads each input column as (group keys first, then aggregate inputs, each once). A column only `COUNT(column)` reads may be of any type (a list, map or struct, as version 2 allows): it is `CountOnly { canonical_type_sha256 }`, the SHA-256 of the export schema text of its Arrow type (fixed-size, so a struct of any width works), so it is fingerprinted though its values never cross the exchange. Its **fingerprint** is SHA-256 of the canonical JSON `{"codec":"axon-agg-state-v1","spec":…}`; it is the state stage's `schema_fingerprint`, so a reducer accepts only parts of its own aggregate over the same types.
- **Codec `axon-agg-state-v1`** (`axon_scan_task::v3::agg_state`). A part is `\n`-terminated lines of canonical `serde_json`: a header `{"codec","schema_fingerprint","partition","num_partitions"}`, one `GroupStateV2` per line, and a trailer `{"groups":n}`. Groups are the version 2 states exactly: exact `COUNT(DISTINCT)` sets (canonical values sorted by their key encoding), DataFusion 56's `AVG` states (Decimal256(76, s) above precision 25), checked sums. Groups are strictly ascending by canonical key (so no group repeats in a part, and a retried task writes the same bytes), and each must hash to the part's partition. Every value must fit the fingerprinted input types (`AggStateSpecV3::check_types`): keys, `MIN`/`MAX` values and **every** `COUNT(DISTINCT)` member are of the column's type and width (an `Int8` set whose 257th member is 128 is corrupt), `Float32` values exactly representable, decimals of the column's precision and scale, timestamps of its zone, and sums of the leaf's state type; float keys are canonical (`-0.0` is spelled `0.0`, a NaN only `"NaN"`); a NULL key only in a nullable key column. Keys ascend strictly across a task's parts too (in sequence order), so no group appears twice in one task's output: the reducer checks it per (stage, task) and fails `Corrupt` before anything is published. Decoding rejects any line that is not byte for byte the canonical encoding of what it decodes to (checked through a comparing writer, no second copy), a group of another shape, type, partition or order, and a wrong trailer count, so a group and a part have exactly one accepted encoding; the leaf checks the same before it encodes a group. The manifest entry's `rows` is the group count and its SHA-256 is the per-part checksum. Acceptance inspects the header and trailer (fingerprint, partition, count); the reducer decodes every line.
- `OperatorSpecV3::FinalAggregate { spec, partition, limits: { max_groups, max_distinct_values, max_part_bytes, max_buffered_bytes } }`. Validation binds every input to port 0, the reducer's partition and the spec's fingerprint; the output partition to the reducer's; and the sink to Parquet, hash-partitioned by the group keys (`Single` for a global aggregate).

**Placement.** Stage 1 runs where the scan planned it (Workers for qualified scans, native for oversized row groups). Stage 2 runs only on native executors (Containers): the Worker never links the reducer and answers a `RunPartition` with a typed `UnsupportedFeature`; the harness sends reducers only to the native pool and refuses an HTTP run without one (`MissingNativePool`).

**Memory contract** (the same as the export's): `max_buffered_bytes` is a conservative accounting proxy, reserved before every allocation that grows with the input, and the measured heap of a task stays within `2 × max_buffered_bytes + 8 MiB` (counting-allocator tests below).

**Leaf sink** (`axon_scan_leaf::export::agg_state`). The version 2 partial aggregation runs unchanged (same caps, same routing). Converting its table to contract groups is reserved first (the table and the groups coexist while it runs, so twice the charged state must fit), then each partition's groups are sorted and encoded line by line. Each line is measured before it is encoded; every buffer growth, the upload's copies, each manifest entry (with its part key), a completed manifest page and finally the last page and the receipt are reserved against `max_buffered_bytes` together with the state still held, before they are allocated. `MIN`/`MAX` of strings or binary charge the retained extremum's bytes as it grows (a smaller replacement releases the difference), so wide extrema are bounded like distinct sets. Parts close at the task's target (4 MiB Worker, 32 MiB native) and never exceed the hard ceiling (`min(2 × target, max_bytes, 256 MiB)`): part boundaries depend on the sink spec only, so a retried task writes byte-identical parts on any executor, and an executor whose sink budget (half its buffer) cannot hold the ceiling refuses the task with `LimitExceeded`. A group is never split across parts, so one group whose state line exceeds the ceiling (a very large distinct set) is `LimitExceeded`. The deadline is checked every 1,024 groups and before every part. Measured (`scan-leaf/tests/agg_state_memory.rs`, 32 MiB budget, bound 72 MiB): 40,000 groups in one task, 8 partitions, 48 parts: heap 24.4 MB (accounted 20.5 MB); four hot groups with 12,500 distinct 48-byte values each: heap 9.5 MB; the 40,000 groups under a 4 MiB budget fail typed; `MAX` of 4 KiB strings over 10,000 groups fails typed under 8 MiB at 9.8 MB heap and completes under 128 MiB at 46.8 MB.

**Reducer** ([`axon-reduce-task`](crates/reduce-task/README.md)). It opens its input with the object-commit consumer bound to its partition, so it reads every receipt and page of the sealed stage (one page at a time) but only its own partition's parts, each verified (size, SHA-256, identity) before use. It merges chunks of decoded groups into one `axon_scan_reducer::PartitionReducer`, the same merge, caps and atomic failure as version 2. Exactly once per input task: the seal names one winner per task (losing attempts and duplicates are never read), the cursor yields each of its parts once, and a ledger refuses a part key merged twice. Its accounting (`limits.max_buffered_bytes`) holds twice the merged state in `group_state_bytes` units (a merge stages copies of the groups it touches; finalization builds the batch next to them), the input ledger's retained part and task keys (keyed by stage and task), the input part (reserved before it is read; a part over `max_part_bytes` is `LimitExceeded`, not `Corrupt`) and twice its decoded chunk, where a line not yet decoded counts three times its length (reserved before it is decoded); the input's seal, each winner's receipt and each manifest page count three times their declared sizes and are reserved before they are read (`PartCursor::next_budgeted`), so an unaffordable seal of many long winners is `LimitExceeded` before it is fetched; then the finalized batch, receipt and encoder, whose output slices are produced lazily. The caps bound the state independently. Measured (`dist-harness/tests/reduce_memory.rs`): 110,000 groups in one reducer under 96 MiB: heap 84.6 MB (accounted 52.7 MB, bound 200 MiB); 27,832 groups under 32 MiB: heap 21.6 MB (bound 72 MiB); the 110,000 groups under 8 MiB fail typed at 13.8 MB; one 3.3 MB distinct line under 8 MiB fails typed before it is decoded (heap 9.9 KB); 2,048 tiny parts into 32 groups complete under 4 MiB at 0.43 MB; a 2.2 MB seal of 2,048 long winners is refused under 2 and 4 MiB before it is fetched and read under 16 MiB (`reduce-task/tests/seal_memory.rs`). Output is finalized rows as standalone **Parquet** parts, chosen so the published result reads back through the workload 4 readback and any Parquet reader; result rows are one per group, so transcoding is cheap. Arrow IPC is the row exchange codec of workload 5.

**Coordinator** (`axon_dist_harness::run_reduce`). It commits through the export's adapter (`export/commit.rs`) and so with its semantics: the run commits under its own digest (the plan's bound to a random owner token, `SHA-256("axon-export-run-v1\n" ‖ plan digest ‖ "\n" ‖ owner)`), stored in the execution record, so only the run that created the record grants fences, cancels or publishes; any other record under the id, even of the identical plan and deadline, is `Conflict` and is never touched. `deadline_ms` is 1 ms through seven days (checked, never saturated). It registers both stages before any attempt, drives stage 1 to one accepted winner per task (retries at new fences), **seals** stage 1, runs one reducer per partition from that seal, then seals stage 2, reads both seals' totals back and only then **publishes**. Publication is settled, outside the run's cancel-on-failure path as an export's is: a failed or unacknowledged publish is reconciled against the record (this seal published is success; any other terminal state, cancelled or expired included, is a definitive failure with no cancellation attempt), and only while the record reads `Running` or cannot be read is it settled by cancelling (a cancellation refused because this seal is published is success); if storage prevents establishing either outcome the run is `OutcomeUnknown` (carrying the `SealedReduce` to settle later through the record), never a confirmed failure and never cancelled again. Nothing after a successful publish can fail or cancel. Only `busy` and `lease_expired` 503s (and transport failures or the call deadline) are retried at a new fence. A transport-level resend inside one call is the same attempt: same fence, a fresh invocation id, and exactly one receipt is accepted. A failed or lost reducer reruns alone at a new fence from the same sealed inputs; stage 1 never reruns. Any non-retryable failure (a cap, an overflow, a corrupt input) cancels the execution, so nothing is published. It returns only `SealedReduce` (references) and `ReduceSummary` (per-stage counters and per-reducer metrics: input tasks, parts, bytes and groups, peak groups, distinct values and state bytes, output rows). `read_reduce` reads the published result through `read_export`. Fault injection: stage 1 duplicate invocations, duplicate deliveries and lost answers; stage 2 a reducer killed mid-run (in process: an output part written, no receipt), a lost reducer answer, duplicate reducer invocations and deliveries.

**Oracle** (`crates/dist-harness/tests/reduce_oracle.rs`, DataFusion 56 over Kernel `Scan::execute`):

| Case | Result |
|---|---|
| `GROUP BY k` (109,911 groups, DV table, 32 tasks) with `COUNT(*)`, `COUNT(DISTINCT v)`, `SUM(v)` at P = 8 and 64, with stage 1 and stage 2 duplicates and a lost answer | identical; every reducer within 10% of `G / P` (P = 8: 13,539–14,048 groups per reducer, ideal 13,739); every output row hashes to its part's partition |
| per-reducer cap of 16,384 groups | P = 1: typed `LimitExceeded`, execution cancelled; P = 8: identical |
| `COUNT(DISTINCT)` global and grouped over the Delta fixtures (DVs, split DV files, NULLs, column mapping name and id, string, binary, date, timestamp, decimal, double) at P = 1 and 8 | identical (a global aggregate uses one reducer) |
| decimal `AVG`/`SUM` with `x decimal(36,2)` and `y decimal(26,2)` (Decimal256 states), grouped and global, P = 1 and 4, split and whole files | identical; `SUM(x)` past 38 digits is a typed `ArithmeticOverflow` from the reducer |
| hot-group skew (one key with 30,000 distinct values) | identical, the hot reducer holds > 20× any other's distinct values; with a distinct cap between them only the hot reducer fails, typed, and nothing is published |
| reducer 3 killed mid-run, reducer 5's answer lost | identical; only partitions 3 and 5 rerun (fence 2), stage 1 one fence per task; the killed attempt's part stays invisible |
| empty input (every file pruned) | verified result: zero rows grouped, one `COUNT = 0` row global |
| both stages over HTTP executors into one store | identical; reducers answered only by the native pool |
| a reducer's answer lost after it wrote its receipt (loopback proxy) | the client resends at the same fence with a fresh invocation; exactly one receipt accepted; identical |
| `COUNT(l)` of an `array<long>` column over `[NULL, [], [1]]`, global and grouped | identical (2) |
| a part over the reducer's `max_part_bytes` | typed `LimitExceeded`, nothing published |
| `AVG` of `9007199254740993` and `-9007199254740992` | Axon 0.5 (exact integer sum / count), DataFusion 0.0 (`Float64` accumulation): the documented difference |
| publication with a lost acknowledgement | landed: reconciled as published; not landed: settled by cancelling (confirmed failure); record unreadable: `OutcomeUnknown`, no cancellation written |
| another run of the identical plan holds the execution id; two identical runs at once | `Conflict`, nothing touched; exactly one run publishes |

`e2e-fanout.sh` workload **3R** runs the same high-cardinality aggregate through both local Workers and the native executor (stage 1) and the native executor (stage 2) over the shared local R2 bucket, with a lost reducer answer and a duplicate reducer delivery, and compares with Kernel + DataFusion (`oracle=identical`). It prints per-stage tasks, parts, bytes, attempts and wall time, and every reducer's inputs, peak state and output.

**Limits.** A global aggregate is one group, so one reducer holds a global `COUNT(DISTINCT)` (as in version 2). A hot key's distinct set is not split; it is exact within the reducer's caps or a typed failure. Every reducer reads all of its input stage's receipts and manifest pages (manifest fan-in grows with tasks × pages); a per-partition index is later work.

## Workload 5 over object storage: distributed inner hash join

Milestone 3 PR 4 adds a hash exchange and a partitioned inner equijoin. Both inputs are scanned by `ScanToObjects` tasks (Workers or native, as each scan is placed) that apply deletion vectors, column mapping, projection and the residual filter, then hash-partition their rows on the join keys into bounded Arrow IPC parts in object storage. One native `RunPartition` `HashJoin` task per partition reads only its partition of both sealed exchanges and runs **one DataFusion 56 `HashJoinExec`** over them (no hand-rolled join kernel), writing Parquet parts. The coordinator never holds a row.

```text
 harness (coordinator)          stage 1a `left` / 1b `right` (Workers or native)          stage 2 `join` (native only)              output root
 plan_join ─▶ three stage plans, one plan digest; key types checked (typed errors)
 start (owned) + register all three stages ─────────────────────────────────────────────────────────────────────────────────▶ _control/<exec>/…
 per scan task of each input: fence ─▶ ScanToObjects{scan, RowExchange sink}
                     scan ▶ DV ▶ logical ▶ filter ▶ route by axon-key-hash-v1 (coerced keys)
                     ▶ per partition: Arrow IPC stream parts (axon-row-exchange-v1) ──────────────────────────────────────▶ left|right/<task>/<f>/<inv>/<p>/<seq>.rows
 accept (decode every part, every row's partition) ◀── receipt ref
 seal `left`, seal `right` (not published); decline if build bytes > P × max_build_bytes
 per partition p: fence ─▶ RunPartition{HashJoin{spec, p, limits}, inputs = left/p (port 0), right/p (port 1)}
                                          consumer: seal ▶ receipts ▶ pages ▶ parts of p only (both sides)
                                          admission: build manifests vs max_build_bytes
                                          verify + decode ▶ channels ▶ HashJoinExec (CollectLeft, Inner,
                                          NullEqualsNothing, bounded pool) ▶ projection ▶ caps
                                          ▶ Parquet parts in output partition p ───────────────────────────────────────▶ join/join-p/<f>/<inv>/<p>/<seq>.parquet
 accept ◀── receipt ref
 seal `join`, read every seal's totals back, publish ───────────────────────────────────────────────────────────────────────▶ _control/<exec>/join/_seal.json, Published
 read_join: execution ▶ seal ▶ receipts ▶ pages ▶ parts (verified) ▶ rows
```

**Contract.** Additive to version 3; no version 1, version 2 or earlier version 3 bytes change (every existing golden round-trips byte for byte), and new goldens pin the additions (`crates/scan-task/tests/contract_v3_join.rs`: `task-scan-to-objects-row-exchange`, `task-run-partition-hash-join`, `row-exchange-header` and both exchange fingerprints; `crates/scan-leaf/tests/row_exchange.rs`: the part `row-exchange-part.rows`).

- `OutputKindV3::RowExchange` writes `PartCodecV3::RowExchangeV1` parts (`.rows`). A `RowExchange` sink takes rows (no aggregate) and hash partitioning; per-part SHA-256 is in the manifest as for every codec.
- `RowExchangeSpecV3 { fields, key_columns, routing }`: the scan's output columns (name, the leaf's Arrow type, nullability; scalar types only), the key columns and `RowRoutingV3 { version: 1, hash: axon-key-hash-v1, key_types, num_partitions }`. Its **fingerprint** is SHA-256 of `{"codec":"axon-row-exchange-v1","spec":…}`, the exchange stage's `schema_fingerprint`; it covers every field, key and the routing. The coordinator and the leaf derive the same spec from the same scan (`axon_scan_leaf::export::row_exchange_spec`), so a leaf refuses a sink that does not describe what it writes.
- **Codec `axon-row-exchange-v1`** (`axon_scan_task::v3::row_exchange`, encoded and decoded in `axon_scan_leaf::export`). A part is one Arrow IPC stream: metadata version 5, no compression, no dictionaries, no field or message metadata, 64-byte alignment; its schema is exactly the spec's fields and carries one metadata entry, `axon.row_exchange`, the canonical JSON `RowExchangeHeaderV1 { codec, schema_fingerprint, partition, spec }`; one or more record batches; the end-of-stream marker and nothing after it; at least one row. Every row's coerced key hashes to the header's partition. No record batch is empty. **Values have one physical form**: every value under a NULL is zeroed (fixed width) or empty (strings, binary), bitmaps carry no bits past their length, and a column has a validity bitmap exactly when it holds a NULL; the encoder writes this form whatever its input buffers hold (`encoder::canonical_batch`, a reserved transient copy). The manifest entry's `rows` is the stream's row count. Decoding (`decode_part`) checks all of it as typed `Corrupt` errors. **Message headers first**: every message's flatbuffer header is checked before any body is decoded (the schema first, then only uncompressed record batches; no dictionary batch, custom metadata or other version; every body inside the part), so a compressed body is refused without being decompressed. Then every row's partition, every value against its field (Arrow's validation, including no NULL in a non-nullable field, and **every decimal within its precision**), and **one accepted byte form**: the decoded batches, in canonical form, are re-encoded by the sink's writer into a comparing sink and must reproduce the part exactly, so another alignment, padding, an empty batch or other bytes under a NULL are refused. Rows are an unordered multiset: there is no ordering or uniqueness invariant within or across a task's parts beyond the manifest's (dense sequences, totals), which the consumer checks. Encoding is deterministic, the header holds no identity, and an exchange task's buffer is fixed in its envelope (below), so **a retried stage 1 task writes byte-identical parts on any executor** (`a_retried_exchange_task_writes_byte_identical_parts`).
- `OperatorSpecV3::HashJoin { spec: HashJoinSpecV3, partition, limits: HashJoinLimitsV3 }`. `HashJoinSpecV3 { join_type: Inner, left, right, build_side, output_names }`: two exchange specs with identical routing, the build side, and one unique output name per left then right field. Validation binds exactly one left input (port 0) and one right input (port 1) to the join's partition and their sides' fingerprints, the output partition to the join's, and the sink to Parquet hash-partitioned (same hash and `P`) by the left key columns' output names, so every output row's key hashes to its part's partition. `HashJoinLimitsV3 { max_part_bytes, max_build_bytes, max_pool_bytes, batch_rows (1..=65,536), max_output_rows, max_output_bytes, max_buffered_bytes }`, all positive. `JoinTypeV3` has only `Inner`: outer, semi and anti joins need a new variant.

**Routing and keys.** Both sides carry the **same versioned routing**. Key coercion is explicit (`JoinKeyTypeV3`): integer keys of any width (`tinyint` through `bigint`) are `Int64`, `string` keys `Utf8`; multi-column keys are tuples of these. `ScanCoordinator`'s `plan_join` refuses, before anything starts, keys whose coerced types differ (`PlanError::JoinKeyMismatch`, for example `bigint` against `string`) and unsupported or unprojected keys (`PlanError::UnsupportedJoinKey`: floats, decimals, booleans, dates, timestamps, binary). Routing uses the group-key coercion of `axon-key-hash-v1`, so an `int` key and a `bigint` key with the same value meet in one partition. Unsigned integer keys are out of scope: Delta has no unsigned types (`byte` through `long` are signed), so a Delta scan never produces one. **SQL semantics come from DataFusion, never from the hash**: NULL keys route like any key (to `partition_of([Null])`), and DataFusion's `NullEqualsNothing` never matches them; keys are cast to the coerced type for comparison.

**Placement.** Exchange writes run where each scan is planned (Workers for qualified scans, native for oversized row groups); the wasm32 Worker links the encoder (`arrow-ipc`) but never DataFusion (`cargo tree` of the Worker on wasm32 has no DataFusion crate). Every budget-dependent choice of an exchange (decoded batch sizes, slices, flushes, part boundaries) sees the task's own `max_buffered_bytes`, which `plan_join` fixes by placement (at most `leaf_max_buffered_bytes`, 16 MiB, on a Worker; at least `native_max_buffered_bytes`, 128 MiB, natively; both in the plan digest). Executors never shrink an exchange task: one whose per-task share (or sink cap) is below its budget refuses it with `LimitExceeded` (`ExportOptions::max_task_bytes`), so a task's bytes depend on its envelope alone. **Exchange parts fit their consumer** (Milestone 3 PR 6, in the shared `exchange_stage`): an exchange's part target is at most `consumer_part_target(consumer max_buffered_bytes, inputs)`, so that each input's part being verified (three times its size) and three more alive, at the hard ceiling of twice the target, fit half the consumer's buffer; a hash join (and each probe-split sub-task) reads both sides at once (at the default 256 MiB buffer: a 5.3 MiB target, where native tasks previously aimed at 32 MiB, a 64 MiB ceiling that two sides verifying at once could not hold); a broadcast build keeps #168's part target (its broadcast join charges each part before fetching it and refuses one it cannot hold, typed). **Compatibility effect on #167 joins:** at the defaults a native join exchange's target is 5.33 MiB, so its hard part ceiling is 10.67 MiB (was 64 MiB): a single row (one payload) wider than that now fails at the exchange (`LimitExceeded`, a part holds at least one row), and the smaller parts reach the sink's `max_parts` sooner on large tasks (raise the join's `max_buffered_bytes` to plan larger parts). Nor does a retry's identity change them: every sink charges each manifest entry's part key at its **planned bound** (the key under the longest, 128-byte, invocation id), so an invocation id of any length leaves every charge, flush and part boundary unchanged (`scan-leaf/tests/row_exchange_identity.rs`; e2e 3J runs one leaf-planned exchange attempt on a Worker and on the native executor and compares the parts byte for byte). Joins run only on native executors: the Worker answers a `RunPartition` with a typed `UnsupportedFeature`, the harness sends joins only to the native pool and refuses an HTTP run without one (`MissingNativePool`). The native executor splits its per-task share: a quarter to the join's output path (`max_buffered_bytes`), the rest to its DataFusion pool.

**Limits.** Out-of-envelope work is declined at admission and every unexpected overage fails typed (`LimitExceeded`), with nothing published:

- *Coordinator admission:* a sealed build stage over `P × max_build_bytes` has at least one partition over the join's budget, so the run is declined before any join starts.
- *Join admission:* each join walks its build partition's manifests (no part read) and declines more than `max_build_bytes`.
- *Join runtime:* one partition and a `GreedyMemoryPool` of `max_pool_bytes` charging the build side, its concatenation and the hash table. The output batch size is derived before DataFusion runs: a first pass reads every part of each side with variable-width columns (fixed-width sides need none) for its widest row, and `batch_rows` is lowered so that a batch of the widest joined rows, in each of the two copies DataFusion holds while producing it and with its row indices, fits the output allowance (`max_buffered_bytes / 4`, at most `max_output_bytes`), counted as the output cap counts (`OUTPUT_ARRAY_BYTES`, 512, per output array plus every row's bytes). When not even a one-row batch fits, the join is `LimitExceeded` before DataFusion runs. A partition with an empty side (no part in its verified manifests, or no row in the first pass) joins nothing: it skips this admission and publishes the empty result whatever the caps. DataFusion 56's hash join **does not spill**, and none is assumed: an overage is `ResourcesExhausted`, mapped to `LimitExceeded`.
- *Output:* `max_output_rows` and `max_output_bytes` (the joined rows in the output accounting the admission uses: 512 bytes per output array plus every row's bytes, independent of how DataFusion shares or over-allocates buffers) cap a many-to-many blow-up; the sink's `max_parts` and `max_bytes` cap the parts.

**Memory contract.** The exchange sink meets the export's: `max_buffered_bytes` is a conservative proxy reserved before every input-proportional allocation (each piece's IPC encoding is reserved as an upper bound and written into fixed 16 KiB chunks that never reallocate; closing copies the chunks into one exact-size buffer, reserved first), and the measured heap stays within `2 × max_buffered_bytes + 8 MiB` (counting allocator, `scan-leaf/tests/row_exchange_memory.rs`). The join's pool bounds its build side, and its measured heap stays within `max_pool_bytes + 2 × max_buffered_bytes + 8 MiB` (counting allocator, `join-task/tests/memory.rs`). Its `max_buffered_bytes` accounts, before each read, both inputs' seals and each reader's current receipt and manifest page at three times their declared sizes (`next_budgeted`, as the reducer), each part being verified at three times its size (the part, a canonical batch copy and its re-encoding), then **every part for as long as a batch of it lives outside the pool**: a part's charge travels with its batches through the channel and is released only when DataFusion asks for the next batch (by then it has charged a build batch to its pool, or finished joining a probe batch), the ledgers of part keys and tasks (reserved before they grow), the joined batch, the encoder, the manifest and the receipt. A part over `max_part_bytes` is refused before it is read; every read budget is a typed `LimitExceeded`, never `Corrupt`.

| Measurement | Budget (bound) | Result |
|---|---|---|
| exchange sink, 64 hash partitions, rows up to 4 KiB, 571 parts | 8 MiB (24 MiB) | heap 4.0 MB, accounted 3.6 MB |
| exchange sink, one partition, rows up to 8 KiB, 370 parts | 4 MiB (16 MiB) | heap 2.9 MB, accounted 2.4 MB |
| exchange sink, `(string, bigint)` key, 16 partitions, 55 parts | 16 MiB (40 MiB) | heap 5.8 MB, accounted 5.3 MB |
| exchange sink, 8 KiB rows under 256 KiB | 256 KiB | typed `LimitExceeded` |
| join pool: hot partition (10,800 rows of one key on the build side) under half its 1.76 MB peak | pool 0.88 MB | typed `LimitExceeded` ("memory pool"), nothing published |
| join pool: 8,000-row build under 32 KiB (`join-task/tests/integrity.rs`) | pool 32 KiB | typed `LimitExceeded`, no receipt |
| join, 16 single-batch 4 MiB probe parts queued while 64 build parts are collected (`join-task/tests/memory.rs`) | 32 MiB, pool 32 MiB (104 MiB) | heap 16.9 MB, accounted 21.1 MB (before: heap 17.0 MB over accounted 12.7 MB) |
| the same with two matching 4 MiB rows | 32 MiB (104 MiB) | heap 42.1 MB, 2 rows |
| join, one 128 KiB build row × 8,192 matching probe rows, 8 MiB output cap | 8 MiB, pool 32 MiB (56 MiB) | typed `LimitExceeded` at 7-row batches, heap 3.0 MB (before: 1.07 GB) |
| the same with 48 probe rows | 8 MiB (56 MiB) | 48 rows, heap 2.6 MB |
| join, one 4.5 MiB build row, allowance 4 MiB | 16 MiB (72 MiB) | typed `LimitExceeded` before DataFusion runs |
| exchange decode: an LZ4 part of 262 KB expanding to 64 MiB (`scan-leaf/tests/row_exchange_bounds.rs`) | n/a | `Corrupt` from its header, heap 208 B |
| exchange routing: one row with a 1 MiB string key | 8 MiB | heap 180 B (the key is hashed in place) |

**Integrity.** A join reads only its own partition through the #160 consumer, one manifest page at a time. It verifies every part's size and SHA-256 (consumer), the header's fingerprint and partition, the stream schema, the row count against the manifest and every row's partition, and reads every part of both inputs before a receipt can exist. A stored seal that is not a row exchange or not routed as the join's spec says is a corrupt input (`Corrupt`), not an invalid task. `read_join` derives the output schema and fingerprint from the caller's join spec and refuses a reference recording another (`ReadJoinError::FingerprintMismatch`). Acceptance at the coordinator also decodes every exchange part and checks every row. Corrupt bytes, a foreign fingerprint and a wrong-partition row fail closed with typed `Corrupt` errors (`join-task/tests/integrity.rs` seals such parts through a lenient acceptance to show the join itself refuses them; `join_oracle.rs` corrupts a sealed exchange part and shows nothing is published).

**Exactly once.** The driver (`axon_dist_harness::run_join`) follows #160's two-phase close and the semantics #166 shares with the export (`export/commit.rs`): the run commits under its own digest (the plan's bound to a random owner token), so it starts an attempt only after confirming it created the execution record (any other record under the id is `JoinRunError::Conflict`, never touched); it registers all three stages first; it retries only `Io`/`Internal` answers, transport failures, the call deadline and 503 `busy`/`lease_expired`; publication runs outside the cancel path and settles its own outcome (a terminal state the publish itself reports settles it at once, else the first successful read of the record classifies every terminal state; only `Running` or an unreadable record is settled by cancelling) and is `OutcomeUnknown` only when storage prevents establishing either outcome; nothing cancels after publishing, and any earlier failure cancels. A failed or lost join reruns alone at a higher fence from the same seals (the exchanges never rerun); a killed attempt's parts stay in the store but no accepted receipt names them.

**Oracle** (`crates/dist-harness/tests/join_oracle.rs`): DataFusion 56 SQL inner join over Delta Kernel `Scan::execute` of both pinned snapshots, compared as typed schemas (names, types, nullability) and duplicate-preserving multisets of **typed rows** (each row's `arrow-row` encoding: values and null-ness, never display strings; e2e 3J too).

| Case | Result |
|---|---|
| many-to-many `bigint` ⋈ `int` keys, NULL keys on both sides, DV on split row groups (18 + 14 tasks), P = 1, 8, 64 | identical, 46,618 rows; every output row's key in its part's partition; each join read only its partition (build and probe rows sum to the stages') |
| faults in both stages (exchange duplicate invocation, lost answer, duplicate delivery on each side; join killed mid-run, lost answer, duplicate invocation, duplicate delivery) at P = 8 | identical; only the lost exchange task and join partitions 3 and 5 rerun (fence 2); the killed attempt's part is never named by a receipt |
| `string` key (P = 8) and `(string, bigint ⋈ int)` keys with NULLs in either key column, left build side, P = 1 and 8 | identical (94,865 and 22,460 rows) |
| `multi-rg-dv` self-join on `id` and on 1000-byte `value` strings (split row groups, DV); `dv-with-columnmapping` (DV, column mapping, partition column) on a string key; column mapping name ⋈ id on `int` and on `smallint ⋈ bigint` | identical |
| an empty side (pruned by statistics: one known-empty task; or filtered at the leaves) and an empty result | identical, zero rows, verified |
| mismatched (`bigint` vs `string`), unsupported (float, double, decimal, boolean, date, timestamp, binary) or unprojected keys; nested columns; duplicate output names | typed planning errors, nothing started |
| corrupt sealed exchange part; pool below the hot build side; build stage over `P × max_build_bytes`; hot partition over `max_build_bytes`; output rows or bytes over their caps | typed `Corrupt` / `LimitExceeded`, execution cancelled, nothing published |
| retried exchange task, under another executor's options (upload copies, caps) | byte-identical parts; an executor whose share or sink cap is below the task's budget refuses it (`LimitExceeded`) and writes nothing |
| identical concurrent runs; another run's record under the id; a lost publish acknowledgement (landed or not, record readable or not); a terminal answer from publish (`join_commit.rs`) | one owner publishes, the other is `Conflict` and touches nothing; settled success, a definitive failure after a settling cancellation, or `OutcomeUnknown` with the sealed reference; a definitive failure without a re-read |
| a Worker leaf refusing a `HashJoin`; a join refusing a scan; a reducer refusing a join | typed `UnsupportedFeature` |
| NULL and "" as string keys and payloads on both sides (a "" key matches, a NULL key never does) | identical as typed rows (display strings cannot tell them apart); a reference whose spec derives another fingerprint is refused (`FingerprintMismatch`) |
| time travel: two-version tables, each side pinned to version 0 or 1 (0/0, 0/1, 1/0) | identical to the oracle at the same versions, each differing from the latest |
| every partition with an empty side (`bigint` build keys all in partition 0, probe keys in the others) under `max_output_bytes = 1` | identical: the empty result with the joined schema; every non-empty side read and verified |
| both stages over HTTP executors into one store (P = 8, a lost exchange answer, a lost join answer, a duplicate join delivery) | identical; every join answered by the native pool |

`e2e-fanout.sh` workload **3J** joins the e2e table with itself on its scattered key (8 partitions) through both local Workers and the native executor (exchanges) and the native executor (joins) over the shared local R2 bucket, with exchange and join faults, and prints `oracle=identical` and per-stage, per-partition and per-endpoint lines.

**Known risks.**

- **No spill.** A hot key is one partition's build side; if it exceeds the budget the join fails typed. Raising `P` does not split a hot key. PR 5 adds [probe splitting and broadcast joins](#join-routes-broadcast-joins-and-skew-controls); a hot key's build rows must still fit one join (salting is out of scope).
- **The build side is a planning heuristic** (planned rows after deletion vectors, before the residual filter); a larger post-filter build side still fails typed through admission or the pool, never wrongly.
- **Exchange parts are uncompressed Arrow IPC** (about their Arrow memory), larger than Parquet; a compressed codec needs a new codec name. NULL-key rows are exchanged although an inner join never matches them.
- **Manifest fan-in.** Every join walks every receipt and manifest page of both input stages (the build side twice: admission, then reading); P = 64 with about 2,000 exchange parts took about 12–16 s in a debug build. A per-partition index is later work. Acceptance decodes every exchange part (CPU proportional to exchange bytes at the coordinator).
- **Small parts at high `P`.** Each open exchange writer holds at least one 16 KiB chunk and shares half the sink budget, so a Worker writing 64 partitions closes many small parts.
- `max_output_bytes` counts the joined rows in the output accounting (per-array overhead plus row bytes), not encoded bytes; the output path's buffer charge is the batches' actual Arrow memory.
- **The output batch size costs a first pass.** A side with string or binary columns is read and verified twice (once for its widest row, then to join), and one wide row lowers the batch size of the whole partition (down to one row). Recording a part's widest row in its manifest entry would avoid the pass; that is a contract change left for later.
- **Exchange budgets are fixed, not shrunk.** An executor whose per-task share is below an exchange task's planned buffer refuses it (typed `LimitExceeded`, not retried): native executors need a share of at least 128 MiB by default (`MAX_BUFFERED_BYTES / MAX_CONCURRENT_SCANS`), Workers 16 MiB.

## Join routes: broadcast joins and skew controls

Milestone 3 PR 5 lets the **same inner-equijoin request** run on two routes, chosen by the planner, and adds skew controls to the hash route. Results still leave as manifests, never rows, and both routes commit exactly as workload 5 does (#162's shared adapter: run-owned digest, owned start, cancel on failure, settled publication).

```text
 plan_equijoin: plan each side once, check key types (typed), choose the route
   ├─ hash route (plan_join): left, right exchanges ─▶ seal ─▶ histogram ─▶ skew layout ─▶ join stage ─▶ publish
   └─ broadcast route: dimension ─▶ `broadcast` stage (BroadcastExchange, single routing) ─▶ seal once
                        admission: sealed bytes ≤ max_build_bytes, bytes × probe tasks ≤ max_replicated_bytes
                        `join` stage: one BroadcastJoin per probe scan task (native):
                             fused probe scan (DV ▶ column mapping ▶ filter) ─┐
                             whole broadcast build (verified, decoded, capped) ─┴▶ HashJoinExec ▶ Parquet parts
                        ─▶ seal ─▶ publish
```

### Routes

- **Choice** (`axon_scan_coordinator::plan_equijoin`, `JoinSpec::route`). With `JoinRoute::Auto` (the default) the planner broadcasts the *dimension*: the **smaller side that fits both caps**, its estimated decoded size (the projected uncompressed Parquet bytes of its planned tasks) at most `BroadcastSpec::max_build_bytes` (64 MiB by default) **and** that size times the other side's planned scan tasks (none replicates nothing) at most `max_replicated_bytes` (4 GiB); when neither side fits, it falls back to the hash route. `JoinSpec::build_side` does not steer that choice: it applies to the hash route and to a forced route. `JoinRoute::Hash` and `JoinRoute::Broadcast` force a route (tests; a forced broadcast broadcasts `build_side`, else the smaller side). Key types are checked, typed, before either route is chosen. `JoinSummary::choice` records the decision and its inputs.
- **Hash route** (workload 5): both sides hash-exchanged, one join per partition, with the skew controls below.
- **Broadcast route** (two stages, `broadcast` and `join`):
  - *Build.* One `ScanToObjects` task per scan task of the dimension, on its planned placement (Workers or native), with a `BroadcastExchange` sink. The stage is sealed **once**: the immutable broadcast build every probe task reads whole. A dimension that selects no files is one known-empty task.
  - *Admission, before any probe task starts.* The sealed build's manifest bytes (its decoded estimate) must be at most the lower of `max_build_bytes` and the join tasks' own decoded cap (`limits.max_build_bytes`, so no join is fenced only to decline), and those bytes times the number of probe tasks (zero for a fully pruned probe side) at most `max_replicated_bytes`. Otherwise the run is a typed `LimitExceeded` (stage `join`, task `*`), the execution is cancelled and nothing is published; no join fence is ever granted. A forced broadcast skips the planner's estimate and is admitted here, on the real sealed bytes.
  - *Join.* One native `RunPartition` `BroadcastJoin` per probe scan task (its task id is the probe scan's). The **probe side is never exchanged**: the join task runs that scan itself and joins its rows with the whole build. A probe side that selects no files is one known-empty join task, written only after the coordinator has verified the whole sealed build through the join's own build reader (`axon_join_task::verify_broadcast_build`: the join's accounting against its `max_buffered_bytes`, each document reserved before it is read and each part at `PART_VERIFY_FACTOR` times its size before it is fetched; size and SHA-256, fingerprint, partition, canonical form, row counts, the decoded cap): an empty side skips the join, never the verification; a corrupt build is a typed `Corrupt` and a part the buffer cannot hold a typed `LimitExceeded`, with nothing published. A failed or lost join task reruns alone, at a new fence, from the same seal; the build never reruns.
  - *Output.* Parquet parts with `Single` partitioning (one output partition, no fixed output partition per task); `read_join` reads either route's result.

### Contract additions (version 3, additive)

No existing byte changes: every earlier golden round-trips byte for byte. New goldens pin the additions (`crates/scan-task/tests/contract_v3_broadcast.rs`: `task-scan-to-objects-broadcast-exchange`, `task-run-partition-broadcast-join`, `task-run-partition-hash-join-probe-split` and the single-routing spec fingerprint).

- `OutputKindV3::BroadcastExchange`: rows in the unchanged `axon-row-exchange-v1` codec (`.rows` parts) with **single routing**: the sink is `Hash { axon-key-hash-v1, keys, 1 }`, so every row's coerced key hashes to partition 0, which the codec checks like any partition. The output kind is what makes it a broadcast: the stage plan and seal say `BroadcastExchange`, and a `BroadcastJoin` accepts nothing else. Only a row `ScanToObjects` writes it; like a row exchange it is never shrunk by an executor.
- `OperatorSpecV3::BroadcastJoin { spec, probe, limits }`: `spec` is a `HashJoinSpecV3` whose exchange specs route to one partition (the build side's is the broadcast exchange's; the probe side's describes the probe scan's rows); `probe` is a version 2 row scan bound to the task identity (its `query_id`, `task_id` and `attempt` are the execution, task and fence), projecting its keys, of a table the output root does not overlap; exactly one input, the broadcast build on the build side's port, partition 0, with the build side's fingerprint; no fixed output partition; a Parquet sink with `Single` partitioning. `BroadcastJoinLimitsV3` has the `HashJoin` caps, with `max_build_bytes` the build's **decoded** Arrow bytes. The join executor also checks that the probe scan's derived row spec is the probe side's.
- `OperatorSpecV3::HashJoinProbeSplit { spec, partition, split: { index, count }, limits }`: a `HashJoin` of `partition` (same rules) that reads the partition's whole build side but only the probe parts numbered `index` modulo `count` (2..=16) in the consumer's canonical order (seal winners in order, each winner's pages last to first, entries in page order). `count` is at most 16 (`MAX_PROBE_SPLITS_V3`), checked at planning and when the task is validated.
- `OperatorSpecV3` is no longer `Eq` (it embeds a `ScanTaskV2`): an API change of this internal crate, not of any document. A Worker answers both new operators, as every `RunPartition`, with a typed `UnsupportedFeature`; so does a join executor without a table reader for a `BroadcastJoin`.

### Caps

| Cap | Where | Failure |
|---|---|---|
| `BroadcastSpec::max_build_bytes` (decoded build) | planner estimate (auto route); run admission of the sealed manifest bytes before any probe task; each join task's `limits.max_build_bytes` from the manifest before any part is read and from the decoded batches while reading | auto: hash route; forced or measured: `LimitExceeded`, nothing published |
| `BroadcastSpec::max_replicated_bytes` (build × probe tasks) | planner estimate; run admission | auto: hash route; forced or measured: `LimitExceeded` |
| `max_part_bytes` | every broadcast part, before it is read | `LimitExceeded` |
| DataFusion pool (`max_pool_bytes`) | the build's batches, their concatenation and the hash table (no spill) | `LimitExceeded` ("memory pool"), never an abort |
| `max_output_rows`, `max_output_bytes` | every task on every route (a broadcast join, a split sub-task, a partition join) | `LimitExceeded`, nothing published |
| `max_build_bytes` (hash route, per partition) | the histogram, before any join starts; each join from its manifests | `LimitExceeded`, nothing published |

The codec is uncompressed Arrow IPC, so a part's bytes bound the decoded buffers sliced from it: the manifest estimate is an upper bound, and the decoder re-measures (`JoinMetrics::build_decoded_bytes`, the buffers' `get_slice_memory_size`).

### Skew controls (hash route)

Once both exchanges are sealed, the coordinator reads their **per-partition histogram** (bytes, rows and parts of each side) from the sealed manifests alone (seal, receipts, pages; no part), through the commit consumer's new `SealedInput::entries()` walk (verified exactly as a join's reads; every document reserved, at three times its declared size, against a 192 MiB budget before it is read; `P` counters held, never a row). **Before any join starts**, `JoinPlan::skew_layout`:

A corrupt or unreadable document met by this walk is the typed failure a join's read of it would be (`Corrupt`, `LimitExceeded` or `Io`, never an untyped commit error), before any join starts.

1. refuses every partition whose **build** side exceeds the join's `max_build_bytes`: a typed `LimitExceeded` naming the partition's join task, the execution cancelled and the join stage never registered (so no join of it ever starts or publishes);
2. splits every partition whose build side fits but whose **probe** side exceeds `SkewSpec::max_probe_bytes` (512 MiB by default) into `k = min(ceil(probe bytes / max_probe_bytes), probe parts, max_splits)` `HashJoinProbeSplit` sub-tasks (`join-<p>-s<i>`; `max_splits` 16 by default and at most; 1 disables splitting; when the sub-tasks would take the stage past its 16,384 tasks, every split partition's extra share is scaled down alike). Each sub-task reads the whole build partition and every `k`-th probe part, is a separate fenced task with its own receipt and its own output caps (per task, as on every route), and writes output partition `p`; a failed or lost sub-task reruns alone. Inner joins only: every output row pairs one probe row with one build row, so the sub-tasks' outputs are disjoint and their union is the partition's join;
3. registers the join stage with that layout (`join_stage_plan_for`). The skew controls are in the plan digest; the layout depends only on the sealed exchanges, which a retry rewrites byte for byte.

`max_probe_bytes` is a work-balancing target, not a memory cap: the probe side is streamed. **More partitions fix collisions, not a single hot key**: several warm keys sharing a partition spread out at a larger `P`, but every row of one key hashes to one partition at any `P` (the oracle shows the hot key's partition keeping its 60% of the probe side at `P` = 4 and 16). Probe splitting spreads a hot key's probe rows; a hot key whose *build* rows alone exceed the budget fails typed. **Salting** (spreading one key's build rows by a random suffix and replicating the probe side) is out of scope.

### Memory

The fused probe scan honours the leaf memory contract under the probe scan's own `limits.max_buffered_bytes` (`axon_scan_leaf::export::scan_rows`: the export pipeline's admissions, every input-proportional allocation reserved before it is made); the probe batches in flight to the join (the channel's two, the one DataFusion probes, one more) are charged to it as task state at their retained Arrow memory, each batch is charged before it is handed over, a batch that is a zero-copy view of a larger decoded batch (a range of it, or rows a filter kept whole) is compacted under reservation first so the consumer never pins a decoded batch the scan no longer charges, and once the join's output fails the scan stops at its next decoded range (`RowConsumer::stopped`). The broadcast build read is charged as a `HashJoin` build's (each part at `PART_VERIFY_FACTOR` times its size before it is read and decoded, then at its size while its batches live outside the pool, documents at three times their size), against the join's `max_buffered_bytes`; DataFusion's pool then holds the build. The output batch size is admitted as for a `HashJoin` (the widest build row from a first pass over the build, the widest probe row from the probe schema's fixed width or a first, measuring pass of the probe scan that keeps no batch; counted as the output cap counts, `joined_batch_bytes`), so a batch that cannot hold one joined row is a typed `LimitExceeded` before DataFusion runs; a probe split sizes its batches from its own share. An empty side (a build partition or broadcast build with no part, a probe split's share with no row, a probe scan the measuring pass finds empty) skips the admission: the result is empty, both sides are still read and verified, and it is published. A probe scan with variable-width columns is therefore read twice, as a hash join reads a variable-width side twice. The native executor splits its per-task share: a quarter for the join's output path, a quarter for the probe scan, half for the pool. Counting allocator (`scan-leaf/tests/probe_memory.rs`, `dist-harness/tests/broadcast_memory.rs`):

| Measurement | Budget (bound) | Result |
|---|---|---|
| fused probe scan, 12,000 rows up to 8 KiB (78 MB fetched) | 4 MiB (16 MiB) | heap 3.3 MB, accounted 2.9 MB |
| fused probe scan, 40,000 rows up to 2 KiB | 16 MiB (40 MiB) | heap 2.3 MB, accounted 1.7 MB |
| fused probe scan, dictionary-encoded 4 KiB strings (40 MB expanded) | 2 MiB (12 MiB) | heap 0.8 MB, accounted 0.6 MB |
| fused probe scan, 8 KiB rows | 256 KiB | typed `LimitExceeded` (heap 34 KB) |
| fused probe scan, selective filter over plain UTF-8 batches several times the per-range allowance, consumer holding four batches | 4 MiB (16 MiB) | heap 4.6 MB; every batch handed over compact (at most 2 KB beyond twice its rows; 773 KB without compaction); 16 KiB: typed `LimitExceeded` |
| broadcast join: 70-part build of 40,000 rows (4.55 MB), one probe task | join 8 MiB, pool 32 MiB, probe 4 MiB (96 MiB) | heap 5.6 MB; join accounted 1.7 MB; pool peak 9.4 MB |
| the same, pool 2 MiB | 2 MiB pool | typed `LimitExceeded` ("memory pool"), heap 0.4 MB |
| the same, join buffer 96 KiB (below one part's charge) | 96 KiB | typed `LimitExceeded` before the part is read or decoded, heap 22 KB |
| broadcast join: fused probe scan of 12,000 × 4 KiB rows (48 MB; measuring pass and join pass, 99 MB fetched) against a 64-row build | join 8 MiB, pool 16 MiB, probe 4 MiB (64 MiB) | heap 2.7 MB; probe scan accounted 2.5 MB |
| a fully pruned probe's build verification (a ~33.5 MB part; 64 MiB build and part caps; 8 MiB pool; read through a copying store) | buffer 4 MiB (24 MiB) | typed `LimitExceeded` before the part is fetched (its charge would be 100.6 MB), heap 7.8 KB; end to end the same, nothing published |
| the same | buffer 128 MiB (272 MiB) | verified, heap 37.7 MB, accounted 100.6 MB |

### Exactly once and integrity

As workload 5, for every route: the shared commit adapter, one accepted receipt per planned task (broadcast builds, broadcast joins, partition joins and split sub-tasks alike), acceptance that decodes every exchange part (row and broadcast) and checks every row's partition, joins that verify every part they read (size, SHA-256, fingerprint, partition, row count) through the #160 consumer, part caps and read budgets as typed `LimitExceeded`, and corrupt bytes as typed `Corrupt` with nothing published (`JoinFaults::corrupt_build_part` flips a sealed broadcast part: every join refuses it).

### Oracle

`crates/dist-harness/tests/broadcast_oracle.rs`: DataFusion 56 SQL over Kernel `Scan::execute` of both pinned snapshots; typed schema and duplicate-preserving multiset of typed rows (the `arrow-row` encoding, never display strings), for the hash route and the broadcast route of the same request.

| Case | Result |
|---|---|
| many-to-many `bigint` ⋈ `int` keys, NULL keys on both sides, DVs on split row groups (18 + 14 tasks) | both routes identical (46,618 rows); broadcast: one build of 5,000 rows read whole by each of 18 fused probe joins; the planner alone chooses broadcast |
| string key; `(string, bigint ⋈ int)` key with the left side broadcast; `multi-rg-dv` self-join; `dv-with-columnmapping`; column mapping name ⋈ id (`int`, `smallint ⋈ bigint`) | both routes identical |
| empty build (pruned: one known-empty build task), empty probe (one known-empty join task), every row filtered at the leaves, an empty result | both routes identical, zero or more rows, verified |
| hot key (60% of 16,000 probe rows, three dimension rows) at P = 4 and 16 | unsplit: one join probes the whole hot partition; with a target just above every other partition: only the hot partition is split (4 and 5 sub-tasks), each reads the whole build partition, together every probe part once; identical (35,086 rows); broadcast identical |
| a lost and a killed probe sub-task | only those two rerun (fence 2); exchanges never rerun; identical |
| hot build partition over `max_build_bytes` (stage-wide admission passes) | typed `LimitExceeded` naming the partition's join, before any join (stage never registered), nothing published |
| dimension over the broadcast cap or its replication, auto | falls back to the hash route, identical |
| the same, forced broadcast | typed `LimitExceeded` before any probe task (every join fence at 0), nothing published |
| a join task's own decoded cap below the build; a broadcast part over `max_part_bytes`; a corrupt broadcast part | typed `LimitExceeded` / `LimitExceeded` / `Corrupt`, nothing published |
| output rows or bytes over the cap on the broadcast route; on a split sub-task | typed `LimitExceeded`, nothing published |
| a lost and a killed broadcast join, a lost / duplicated / redelivered / cross-placement build answer | only those rerun (fence 2); the build sealed once; identical |
| NULL and "" keys and payloads (a "" key matches "", a NULL key never matches) | both routes identical; NULL and "" kept apart |
| time travel: both sides two-version tables, the dimension and the probe scans pinned to versions 0/0, 0/1, 1/0 | identical to the oracle at the same versions (each differs from the latest) |
| a joined row too wide for the output allowance, on the broadcast route and on a probe split | typed `LimitExceeded` before DataFusion runs, nothing published |
| a fully pruned probe side with the sealed build corrupted after sealing; the same uncorrupted; an 8 KiB build, no probe task, a 4 KiB replication cap | `Corrupt`, nothing published (the coordinator verifies the build); the empty result; replication 0, the empty result (a 4 KiB build cap still refuses it) |
| auto route, 32 MiB left and 1 MiB right with `build_side = Left` | broadcasts the right side (the smaller eligible one); a forced broadcast and the hash route keep `build_side` |
| a receipt corrupted after sealing, met by the skew histogram | typed `Corrupt` before any join (join stage never registered) |
| a seal corrupted right after it is persisted (the broadcast build's; the hash route's `left` and `join`) | its first read (the sealed totals) is a typed `Corrupt` naming the stage, nothing published |
| an empty broadcast build, and an empty fixed-width probe, under an allowance no joined row fits | the admission is skipped; every probe task still scans; the empty result is published |
| a Worker given a `BroadcastJoin`; a join executor without a table reader; a reducer | typed `UnsupportedFeature` |
| both routes over HTTP executors (broadcast builds on both pools, joins and split sub-tasks on the native pool, lost join answers) | identical |

`e2e-fanout.sh` workload **3B** joins the qualify table (DVs on split row groups) with a small dimension: the planner broadcasts it (build tasks on both Workers and the native executor), the native executor runs 16 fused probe scans + joins, a lost build answer and a lost join answer rerun alone. Workload **3S** joins a fact table whose key 42 holds 60% of its rows with the same dimension on the hash route (8 partitions): the histogram finds the hot partition (5,127 of 8,000 probe rows) and splits it into 4 sub-tasks, and a lost sub-task answer reruns alone. Both print `oracle=identical` with per-stage, per-partition (histogram and split counts) and per-task lines.

### Limits and risks

- **Estimates.** The planner's dimension estimate is the Parquet projected uncompressed size (before deletion vectors and the filter; dictionary pages can make it smaller than the decoded rows). The run's admission uses the sealed manifest bytes, so a wrong estimate is a fallback the run cannot take any more: a forced or misestimated broadcast over its caps fails typed (nothing published) rather than switching routes mid-run.
- **Replication.** Every probe task reads, verifies and builds a hash table of the whole broadcast build: build bytes × probe tasks of reads and CPU (bounded by `max_replicated_bytes`).
- **Manifest fan-in.** Every broadcast join walks the build's receipts and pages; the hash route's histogram adds one manifest walk per exchange; split sub-tasks each walk their partition's build and probe manifests.
- **Small tasks.** A split sub-task's share is a count of parts, not of bytes: uneven parts give uneven shares (at most one part's size apart).
- **Inner joins only.** Probe splitting and broadcasting the build side are valid for inner joins; outer, semi and anti joins need new rules.

## Workload 6 over object storage: ORDER BY, top-k and ROW_NUMBER

Milestone 3 PR 6 adds a distributed total `ORDER BY`, top-k (`ORDER BY … LIMIT k [OFFSET o]`) and `ROW_NUMBER() OVER (PARTITION BY p ORDER BY o)`. Results are manifests, never rows: the coordinator holds receipt references and counters only. Every sort, merge and window is a **DataFusion 56 operator** (`SortExec` with spill, `SortPreservingMergeExec`, `GlobalLimitExec`, `BoundedWindowAggExec` with `ROW_NUMBER`); there is no hand-rolled sort, merge or window kernel.

```text
 ORDER BY / top-k
 harness (coordinator)      stage `scan` (Workers or native)        stage `sort` (native)            merge passes (native)                   output root
 plan_order_by ─▶ every stage plan, one plan digest; keys checked (typed errors)
 start (owned) + register every stage ───────────────────────────────────────────────────────────────────────────────────────────────▶ _control/<exec>/…
 per scan task: ScanToObjects{RowExchange sink, 1 partition} ▶ DV ▶ logical ▶ filter ▶ unsorted axon-row-exchange-v1 parts ──────────────▶ scan/<task>/…/0/<seq>.rows
 seal `scan`
 per sort task j: RunPartition{SortRun{input_tasks = group j, run spec, fetch = offset + k}}
                       reads only its group's parts ▶ SortExec (pool, spill to scratch quota) ▶ one sorted run ──────────────────────▶ sort/sort-j/…/0/<seq>.run
 seal `sort`;  while runs > F: stage `merge-n`, one MergeRuns per F consecutive runs ▶ SortPreservingMergeExec ▶ one run ─────────────▶ merge-n/…/0/<seq>.run
 final stage `result`: one MergeRuns ▶ SortPreservingMergeExec (fetch o + k) ▶ GlobalLimitExec (skip o, k) ▶ Parquet, sequence = order ─▶ result/result-00000/…/0/<seq>.parquet
 seal `result`, read every seal's totals back, publish
 read_sorted: execution ▶ seal ▶ receipt ▶ pages ▶ parts (verified) ▶ sequence order ▶ every row against the declared order

 ROW_NUMBER
 per scan task: ScanToObjects{RowExchange sink hashed by the PARTITION BY keys into P} ─▶ scan/<task>/…/<p>/<seq>.rows
 per partition p: RunPartition{RowNumber{spec, p}} ▶ SortExec(p keys, ORDER BY keys, tie keys; spill) ▶ BoundedWindowAggExec(ROW_NUMBER) ▶ Parquet parts of p
```

**Contract.** Additive to version 3 (`axon_scan_task::v3::sort`); no earlier byte changes (every existing golden round-trips byte for byte), and new goldens pin the additions (`crates/scan-task/tests/contract_v3_sort.rs`: `task-run-partition-sort-run`, `task-run-partition-merge-runs`, `task-run-partition-merge-runs-final`, `task-run-partition-row-number`, `sorted-run-header`, the run and ordered-result fingerprints; `crates/scan-leaf/tests/sorted_run.rs`: the part `sorted-run-part.run`).

- `SortKeyV3 { column, descending, nulls_first }`. Comparison is Arrow's (DataFusion 56's): floats in IEEE 754 total order (`-NaN < -inf < … < -0.0 < 0.0 < … < inf < NaN`), strings and binaries bytewise, decimals by value, dates and timestamps by instant, booleans `false < true`.
- `OutputKindV3::SortedRunExchange` writes `PartCodecV3::SortedRunV1` parts (`.run`). **Codec `axon-sorted-run-v1`**: a sorted-run part is a row exchange part, decoded by the same code (`row_exchange::decode_stream`: every message header before any body, **the part's header (codec, fingerprint, partition, spec and order) from the schema message alone, before Arrow is handed any record batch body** (for row exchange parts too), no compression, dictionary or custom message metadata, no empty batch, values valid for their fields, nothing after the stream, at least one row, and one accepted byte form through `canonical_batch`), whose schema metadata holds exactly `axon.sorted_run`: the canonical JSON `SortedRunHeaderV1 { codec, schema_fingerprint, partition: 0, spec: SortedRunSpecV3 { fields, order } }`. The header **declares the order**: the decoder (`decode_run_part`) checks every row against the row before it (across the part's batches), and a run's reader (`RunOrder::follow`) checks every part's first row against the previous part's last row, in part sequence, so a run whose rows violate its declared order anywhere is `Corrupt`. A run is one task's parts in partition 0 of a single-partitioned stage; its sequence is its order. The spec's fingerprint, SHA-256 of `{"codec":"axon-sorted-run-v1","spec":…}`, covers every field and the order, so a merge reads only runs of its own rows and order. A scan never writes sorted runs (refused at validation).
- `OperatorSpecV3::SortRun { spec: { input, input_tasks, run, fetch }, limits }`: one input on port 0 (the exchange, by its fingerprint), 1–4,096 listed input tasks (each must be a sealed winner, else `Corrupt`), the run's fields are the input's, `fetch` (`offset + k`, 1..=2^24) keeps the first rows only; the sink is a single-partitioned `SortedRunExchange` of the run's fingerprint, output partition 0.
- `OperatorSpecV3::MergeRuns { spec: { run, runs, offset, fetch }, limits }`: one input (partition 0 of a run stage of the run's fingerprint), 1–64 listed runs; either an intermediate merge (a `SortedRunExchange` sink of the run's fingerprint, no offset) or the **final merge** (a single-partitioned Parquet sink). The final merge's stage fingerprint is `ordered_parquet_fingerprint(export fingerprint, order)` = SHA-256 of `{"codec":"axon-ordered-parquet-v1","schema_fingerprint":…,"order":[…]}`: the stage plan, every receipt and the seal carry it, so **the manifest declares the order** the part sequence follows. Each Parquet part is an ordinary export part (its footer declares the export fingerprint; `OrderedParquetInspector` accepts it under the ordered one), and part sequence is the global order.
- `OperatorSpecV3::RowNumber { spec: { input, order, ties, output_name }, partition, limits }`: one input (the window's partition of an exchange routed by the `PARTITION BY` keys, its key columns), at least one tie key (refused otherwise), the output is every input field then `output_name` (non-null `UInt64`, DataFusion's `ROW_NUMBER` type; `uint64` joins the canonical export types for it), as Parquet hash-partitioned exactly as the input is routed.
- `SortLimitsV3 { max_part_bytes, max_pool_bytes, max_scratch_bytes, batch_rows (1..=65,536), max_buffered_bytes }`, all positive.

**Planning** (`axon_scan_coordinator::{plan_order_by, plan_row_number}`). The exchange is planned as a join input is (`scan_side` and `exchange_stage`: one pinned snapshot, the scan's tasks and placement, the explicit key coercion), its part target capped so a sort or window task can verify one part while three more are alive within half its planned buffer (1.3 MiB at the default 32 MiB). An `ORDER BY` exchange has **one partition**, routed by one projected integer or string column (`routing_column`, else the **first projected integer or string column**, wherever it is in the projection; a projection with none is a typed `UnsupportedSortKey`): the routing is trivial, and the `P` sort tasks (at most the exchange's task count) each read a **disjoint contiguous group** of the exchange's tasks (`input_tasks`). Merge passes: while more than `F` runs remain (fan-in 2..=64), a stage `merge-<n>` of `ceil(R / F)` tasks merges consecutive groups of at most `F` runs; then one final merge (`result`). Top-k: `k = 0` and `offset + k` over `max_top_k_rows` (default 2^20) are refused at admission (`PlanError::InvalidTopK`); every sort and intermediate merge keeps `offset + k` rows, the final merge skips `offset` and keeps `k`. A window's exchange is hash-partitioned by the `PARTITION BY` keys with the join's routing and key rules (integer and string keys; anything else is `PlanError::UnsupportedPartitionKey`), one `RowNumber` task per partition. **A `ROW_NUMBER` request without declared tie-breaker columns is refused (`PlanError::MissingTieBreaker`)**: rows tied on the `ORDER BY` keys would be numbered in an arbitrary order, so the result would not be deterministic; with tie keys making the order unique within each partition, every row number is fixed. Sort keys must be projected columns (`PlanError::UnsupportedSortKey`).

**Placement.** The exchange runs where each scan is planned (Workers or native) and is the existing row exchange (byte-identical on either). Sorts, merges and windows run only on native executors ([`axon-sort-task`](crates/sort-task/README.md)): the Worker answers any `RunPartition` with a typed `UnsupportedFeature` and never links DataFusion (`cargo tree -p axon-scan-leaf-worker --target wasm32-unknown-unknown` has no DataFusion crate); the harness sends them only to the native pool. The native executor gives a sort task a quarter of its per-task share for the accounting outside the pool and the rest to the pool, (so a merge's per-cursor budget is that quarter: plan `max_buffered_bytes` at most a quarter of the executors' per-task share, as the defaults are for a 128 MiB share, or merges refuse their planned run parts with `LimitExceeded`), and creates its scratch directories under `SCRATCH_DIR`, each quota capped by `MAX_SCRATCH_BYTES` when set. **`SCRATCH_DIR` must be a directory dedicated to Axon** (not a shared temporary directory: other programs' entries cost every task a listing, and its own directories are judged by their names and locks only). Unset, it is `<OS temporary directory>/axon-scratch-<uid>`, created mode 0700; the executor refuses to start when that path is a symbolic link or is owned by another user (and narrows a wider mode to 0700).

**Spill and scratch.** Each invocation creates a fresh scratch directory and runs DataFusion with a `DiskManager` rooted in it and a quota of `max_scratch_bytes`; `SortExec` spills sorted batches there when the `GreedyMemoryPool` of `max_pool_bytes` is full (a quarter of the pool, at most 10 MiB, is reserved for the spill merge), and the spill merge is configured to open at most four spill files at once (`max_spill_merge_fan_in`). A scratch quota overage is a typed `LimitExceeded`; the scratch directory is removed when the invocation ends, after success or failure, and nothing of a failed invocation is published.

**Top-k admission.** DataFusion's TopK keeps the `fetch` rows in its pool, and when it emits them it interleaves every retained row into **one** new batch while the retained inputs are still alive; the output path then holds that batch while it encodes its slices. A `SortRun` with a `fetch` is therefore admitted before DataFusion runs, for `n = min(offset + k, its input rows)`. In the pool: the TopK heap's backing (40-byte entries, `n.next_power_of_two()` of them: it grows by doubling before its reservation sees it), each retained row's owned row-format key (the widest observed key plus 16 bytes), the retained rows (`n ×` the widest observed row) and the TopK's key scratch, which it allocates when it is built, whatever `k` (`20 × batch_rows` bytes of keys plus `batch_rows + 1` offsets, bounded by `batch_rows × max(20, 2 × widest key) + 8 × (batch_rows + 1)`). Outside it, twice the retained rows (the interleaved batch and the output path's copy) must fit `max_buffered_bytes`. Otherwise it is a typed `LimitExceeded` ("declined at admission") before any DataFusion operator is built. A merge's `fetch` streams in batches (`SortPreservingMergeExec`), but its whole fetch is held to the same check (fail closed).

**Scratch after a hard kill.** A killed process cannot remove its spill directory, so liveness is an **OS advisory lock**, never a process id or an age: every attempt holds an exclusive `flock` on `axon.lock` in its directory for its whole lifetime (the kernel releases it when the process dies, however it dies), and its owner marker (`axon-owner.json`: process id, a random instance id, execution, stage, task and fence) is informational, so two executors sharing a scratch root with the same process id (PID 1 in two containers) cannot mistake each other's directories. **Creation never shows an unlocked directory:** an attempt creates `axon-stage-*`, creates its lock file as `axon.lock.new`, locks it, renames it to `axon.lock`, writes its marker, and only then renames the directory to its final `axon-sort-*` name. **Reclaiming claims an inode, not a name:** a reclaimer opens the directory and its lock file without following links, takes the lock without blocking (else a live attempt holds it: left alone), checks the name and lock file still refer to what it locked, renames the directory to a unique `axon-reclaim-*` name while holding the lock, checks it renamed that inode (a replacement is renamed back, untouched), and removes the tree through the directory's own descriptor (`openat`/`O_NOFOLLOW` at every component, `AT_SYMLINK_NOFOLLOW` for every entry), **the marker and the lock last**: a cleanup that fails partway still says whose directory it is. Before it runs, an invocation reclaims its own task's unlocked **lower-fence** directories (the protocol never accepts a lower fence again) and any unlocked directory whose identity cannot be read; a lower-fence directory that remains (alive, or not removable) counts its size against the scratch quota, and one whose size cannot be established, or a non-empty directory whose identity cannot be read, refuses the quota (a typed `LimitExceeded`, for every attempt, until it is removed). At startup the native executor (`sweep_abandoned_scratch`) reclaims every unlocked directory. A staging directory is reclaimed only through its own lock: one without `axon.lock` (starting, or its attempt died before locking) is never removed or counted and holds no spill. **Listing the root** streams its entries and keeps only scratch candidates' names (`axon-stage-`, `axon-sort-`, `axon-reclaim-`), each charged its length plus 128 bytes against a quarter of the task's `max_buffered_bytes` (beyond it, a typed `LimitExceeded`: fail closed); nothing else is retained, and the root is not modified while it is read (candidates are opened and reclaimed afterwards, one at a time). A candidate that exists but cannot be opened (permission denied) is neither a link nor gone: as a final or reclaim directory it blocks the quota like an unreadable one. **Filesystems without an atomic no-replace rename** (`renameat2(RENAME_NOREPLACE)` on Linux, `renamex_np(RENAME_EXCL)` on Apple; some network and older overlay filesystems answer `EINVAL`/`ENOTSUP`) get a weaker guarantee: every rename (staging to final, final to reclaim, and a replacement put back) falls back to checking that the target name does not exist and then renaming, so in the window between the two a directory created at the target name by another process could be replaced (an empty one) or make the rename fail. The target names are random, and only a replacement put back uses a name another process could know; use a filesystem with no-replace renames (local ext4, XFS, btrfs, tmpfs, APFS) for the scratch root.

**Batches.** A first pass over the input parts with variable-width columns (every part verified, charged like the reads) finds the widest row; the DataFusion batch size is `limits.batch_rows`, lowered so a batch of the widest rows, twice, fits the output allowance (`max_buffered_bytes / 4`), so a sort batch is at most an eighth of the pool, and so a **merge** holds `fan-in` cursor batches and the output batch within the pool (`max_pool_bytes / (fan-in + 1) / 2` per batch). When not even one row fits, the task is `LimitExceeded` before DataFusion runs. Decoded batches are views of their whole part, which DataFusion's pool would charge at the part's size for every batch: each batch handed to DataFusion is a compact copy (reserved first), sliced to the batch size.

**Memory contract.** As the join's: the pool bounds DataFusion's state; `max_buffered_bytes` is a conservative accounting proxy for everything outside it, reserved before every allocation that grows with the input (the seal, each receipt and page at three times its size, ledgers, collected run entries, each part at three times its size while verified and at its size while any batch of it is outside the pool, each batch copy until DataFusion takes it, the order checker's retained key (a one-row copy of the last row's key columns only), the output batch, encoder, manifest and receipt). A merge's cursors share half its buffer, and a cursor can hold eight part ceilings at once (`MERGE_CURSOR_HOLD`: the part being verified at three times its size, the parts behind DataFusion's current batch and the channel slot, those two batches' copies, and the order check's retained key of the last row, which is only its key columns and at most a part): a run part over `max_buffered_bytes / 2 / fan-in / 8` is refused before any part is read, and the planner sizes runs so their parts fit (at the defaults, fan-in 16 and a 32 MiB buffer: a 64 KiB target, a 128 KiB ceiling). Measured heap (counting allocator, `sort-task/tests/memory.rs`; bytes handed to the in-memory store excluded):

| Measurement | Budget (bound) | Result |
|---|---|---|
| forced-spill sort, 200,000 rows (~24 MiB input) | pool 4 MiB, buffer 8 MiB (28 MiB) | heap 5.4 MB, pool peak 4.1 MB, accounted 4.4 MB; 32 spill files |
| 64-way merge (fan-in 64), 64 runs × 8 parts, 131,072 rows | pool 8 MiB, buffer 32 MiB (80 MiB) | heap 13.4 MB, pool peak 4.4 MB, accounted 14.9 MB |
| ROW_NUMBER over one hot partition, 200,000 rows | pool 4 MiB, buffer 8 MiB (28 MiB) | heap 8.2 MB, pool peak 4.1 MB; 32 spill files |
| top-k of 24,576 rows of 4 KiB binary payloads | pool 128 MiB, buffer 8 MiB (152 MiB) | declined at admission, heap 1.7 MB (before the admission: LimitExceeded only after TopK emitted, heap 227 MB) |
| top-k of 900 rows of 4 KiB binary payloads | pool 128 MiB, buffer 8 MiB (152 MiB) | 900 rows, heap 14.2 MB |
| intermediate merge keeping 800 of 8 runs of 4 KiB rows (keeping 2,000 is declined at admission: a merge's whole fetch is held to the top-k admission) | pool 16 MiB, buffer 8 MiB (40 MiB) | 800 rows, heap 4.4 MB |
| top-k of 600,000 `Int8` rows (`LIMIT 600000`): the TopK heap alone needs 2^20 slots of 40 bytes | pool 24 MiB, buffer 3 MiB (38 MiB) | declined at admission, heap 112 KB (before counting the heap: admitted, heap 64.8 MB) |
| top-k of 100,000 `Int8` rows | pool 24 MiB, buffer 3 MiB (38 MiB) | 100,000 rows, heap 8.4 MB |
| `LIMIT 1` over 8,192-row `Int8` batches: the TopK's key scratch is 229 KB | pool 128 KiB, buffer 3 MiB (134 MiB) | declined at admission, before the TopK is built, heap 26 KB (before charging the scratch: the TopK was built, heap 294 KB, then refused by its reservation) |
| 16-way merge at the defaults, run parts of ~121 KB | pool 96 MiB, buffer 32 MiB (168 MiB) | input-side accounted peak 11.9 MB of the 16 MiB cursor half, heap 12.4 MB; parts of ~240 KB are declined (sized for two holds per cursor, they reached a 23.5 MB input peak) |
| 16-way merge at the defaults, six parts per run of **one** row each, at the largest part a cursor admits (131 KB) | pool 96 MiB, buffer 32 MiB (168 MiB) | input-side accounted peak 12.8 MB of the 16 MiB cursor half, heap 15.2 MB (retaining the whole last row, as wide as a part, beside seven ceilings: 17.2 MB, over the half) |
| one 20 KB row under a 64 KiB pool (merge cursor share 10.9 KB; sort batch share 8 KiB) | (`integrity.rs`) | typed `LimitExceeded` before DataFusion runs |
| run part over the per-cursor budget; scratch quota 16 KiB under a spilling sort or window | (`integrity.rs`) | typed `LimitExceeded`, no receipt, scratch removed |

**Integrity and exactly once.** Every input is read through the #160 consumer (seal, receipts, pages, parts, each verified by size and SHA-256; documents reserved before they are read), each exchange part decoded fully (fingerprint, partition, every row's partition) and each run part decoded fully (fingerprint, every row's order) with every part boundary checked; a merge collects its runs' part handles in one walk, orders each run's by sequence and requires them dense. Every input part is read and verified before a receipt can exist. The driver (`axon_dist_harness::{run_order_by, run_row_number}`) uses the export's commit adapter (run-owned digest, creator-only start, fences and cancellation, publication outside the cancel path and settled, `OutcomeUnknown` only when storage prevents establishing either outcome); every stage is sealed before the next reads it; a failed or lost task reruns alone at a higher fence from the same sealed input, and an abandoned attempt's parts stay in the store but no accepted receipt names them.

**Oracle** (`crates/dist-harness/tests/sort_oracle.rs`: DataFusion 56 SQL over Kernel `Scan::execute` at the pinned version, compared as typed `arrow-row` rows; a total order must match the oracle's **sequence**, an order with ties its runs of equal keys as multisets, in order):

| Case | Result |
|---|---|
| `ORDER BY d ASC NULLS FIRST, id` over 16 row-group tasks (a DV over split row groups), 6 sorts under a 128 KiB pool, fan-in 2 | identical sequence (15,395 rows); 30 spills (1.7 MB), 3 merge passes (6 → 3 → 2 → 1), scratch empty |
| every key type (string, int, double with NaN/±0.0/±inf, decimal, date, timestamp) × ASC/DESC × NULLS FIRST/LAST with an `id` tie key; two mixed multi-column keys | 26 identical sequences |
| orders with ties (`i DESC`; `s NULLS FIRST, day DESC NULLS FIRST`) | identical tie groups |
| `multi-rg-dv` (split row groups, DV, 1000-byte strings), `dv-with-columnmapping` (DV, partition column), column mapping by name and by id over byte through timestamp, float, boolean, binary | identical |
| empty input (pruned by statistics: one known-empty task; or filtered at the leaves) | verified empty result with the typed schema |
| time travel: a request pinned to version 0 of a two-version table | identical to the oracle at version 0, which differs from the latest |
| top-k: `LIMIT 1`, `LIMIT 37 OFFSET 11`, `LIMIT 500`, `LIMIT 5 OFFSET 100000` (beyond the rows), `OFFSET 4000` alone, over a DV table | identical sequences; every run kept at most `offset + k` rows; `k = 0` and `offset + k` over the cap: typed `InvalidTopK`, nothing started |
| `ROW_NUMBER() OVER (PARTITION BY p ORDER BY o, id)` with NULL partition keys, a hot partition (a third of the rows) spilling under a 128 KiB pool, P = 1, 8 and 64 (empty partitions); a string partition key; no ORDER BY keys but a tie key | identical (typed multisets) |
| no tie key; a `double` PARTITION BY key; an unprojected sort key; an ORDER BY routed on a `double` | `MissingTieBreaker`, `UnsupportedPartitionKey`, `UnsupportedSortKey`; nothing started |
| scratch quota 4 KiB under a spilling sort; a 6,000-row top-k under a 96 KiB pool | typed `LimitExceeded` ("scratch quota"; the top-k declined at admission), execution cancelled, nothing published, scratch empty |
| default settings, 1.3M narrow rows in one native exchange task (ORDER BY, ROW_NUMBER) | identical; the exchange's parts sized for its consumer (before: one ~27 MB part a sort task refused) |
| top-k cutting tie groups that span four runs (`ORDER BY g` with no unique key; OFFSET inside a group, LIMIT inside the same or the next) | each key's count is the oracle's, every boundary row belongs to its original group, whole groups identical |
| `ROW_NUMBER` over composite `PARTITION BY (g string, p int)` with every combination of NULLs | identical; every output row, hashed independently with `partition_of`, is in its part's partition |
| a `(price double, id bigint)` projection; a float-only projection | routed on `id`, identical; a typed `UnsupportedSortKey` |
| a run part changed after its stage was sealed | typed `Corrupt`, nothing published |
| faults: exchange duplicate invocation, lost answer, duplicate delivery; `sort-00001` and `merge-1-00000` killed mid-run; the final merge's answer lost; a duplicate merge delivery | identical sequence; only those tasks rerun (fence 2); the killed sort attempt's part stays, the sealed winner is fence 2 |
| windows: one killed, one answer lost, a duplicate invocation and a duplicate delivery | identical; only the killed and lost partitions rerun |
| every stage over HTTP executors into one store (exchange on two leaf executors and the native one; sorts, merges, windows on the native executor with its scratch directory) | identical; every sort, merge and window answered by the native pool; scratch empty |
| a Worker leaf answering `SortRun`, `MergeRuns`, `RowNumber`; the join and reduce executors answering them; the sort executor answering a scan | typed `UnsupportedFeature` |

`e2e-fanout.sh` workloads **6S-order-by** (`ORDER BY item DESC NULLS FIRST, payload, id` under a 64 KiB pool: 6 spilling runs, fan-in 2, 3 merge passes; a lost merge answer, a duplicate sort delivery, exchange faults), **6K-top-k** (`ORDER BY payload DESC, id LIMIT 25 OFFSET 10`: every run keeps at most 35 rows) and **6W-row-number** (`PARTITION BY bucket ORDER BY item DESC NULLS LAST, id` over P = 8, spilling windows, a lost window answer) run their exchanges on both local Workers and the native executor and every sort, merge and window on the native executor through the shared local R2 bucket, and each prints `oracle=identical` with per-stage lines (runs, merge passes, spill counts and bytes); the native executor's scratch directory is checked empty afterwards.

**Known limits.**

- **One final merge.** The ordered result is written by one task: its throughput bounds the query's tail. There is **no range partitioning yet** (sampling split points to merge ranges in parallel and write a range-partitioned result).
- **`ROW_NUMBER` only.** `RANK`, `DENSE_RANK`, aggregate windows and `RANGE` frames need new operators. Window output parts are ordered within each task but the result declares no order.
- **The ORDER BY exchange needs a routable column.** Its one partition is routed by a projected integer or string column (the first one, wherever it is); a projection without one (floats, decimals, dates only) is refused (`UnsupportedSortKey`). A keyless single-partition exchange would need a new routing variant on the Worker's exchange path.
- **Trust boundary of the ordered result.** Acceptance of the final merge's Parquet parts checks each part's footer, size and SHA-256 and the order-bound fingerprint (`OrderedParquetInspector`), not the row order inside the files: row order is enforced by the producer (the final merge checks every output batch against the declared order before it encodes it) and re-checked by `read_sorted` at readback (every row, in part sequence). Sorted runs between stages are different: every consumer decodes and checks their order itself.
- **Manifest fan-in.** A sort task walks every receipt and page of the exchange stage (reading only its tasks' parts) and a merge every receipt and page of its run stage, as joins and reducers do; a per-task index is later work.
- **The batch size costs a first pass** over inputs with string or binary columns, as for joins.
- **Spill I/O is DataFusion's.** Its spill merge may re-spill (multi-level merge), so spilled bytes can exceed the input several times; the quota bounds what is on disk at once.

## Delta semantics: what kernel owns vs what Axon owns and why

delta-kernel-rs (0.30.1, vendored with a wasm32 patch) is the authority on Delta semantics. Axon re-implements a piece only where the distributed, budgeted, range-read and wasm32 execution model rules kernel's code out today. Each such piece is tested against kernel, so a divergence fails CI. Kernel wins every disagreement.

**Kernel owns** (the coordinator calls it; Axon adds no logic of its own):

- Snapshot resolution, time travel by version, commit replay, classic/multipart/V2 checkpoints with sidecars and `_last_checkpoint`.
- Protocol validation and read support: `TableConfiguration::ensure_operation_supported(Operation::Scan)` runs **first**. Axon's allowlist is only a further restriction.
- The active file set, partition and statistics file skipping, the physical and logical read schemas, and the column mapping mode.
- Each file's transform: the partition literals (parsed by kernel's `parse_scalar`) and the physical-to-logical renames.
- Deletion vector descriptor validation (`DeletionVectorDescriptor::try_new`) and the DV location (`absolute_path`). Axon checks that its own reading of both agrees exactly.

**Axon owns**, why, and what keeps it honest:

| Axon-owned piece | Why not kernel | Differential / pinning test |
|---|---|---|
| Reader-feature allowlist and reader-version rules (`axon_scan_task::delta`), applied by the coordinator and by every leaf | Leaves implement a subset of what kernel reads (no type widening, variants, geospatial). A leaf cannot run kernel's check: the task carries no protocol, and kernel exposes the check only under `internal-api`, which the wasm32 leaf does not build. | `scan-task` `delta::tests`; coordinator `plan.rs` (`type-widening`: kernel reads, Axon refuses; `unknown-reader-feature`: kernel refuses) |
| File row-count rules (`delta::check_file_rows`, `delta::footer_rows`): a present `numRecords` must be a valid non-negative integer equal to the footer's physical rows (DV deletes included); an absent one is accepted, with or without a DV, and the footer's rows are used; `0 <= cardinality <= rows`, and every decoded DV position is below the footer's rows; the footer's declared row count equals its row groups' rows. The Delta protocol requires the count on a commit's DV-bearing `add`, but a valid checkpoint written with `delta.checkpoint.writeStatsAsJson=false` and `writeStatsAsStruct=false` drops every `stats`, and kernel exposes no signal for a scan row's source, so absence cannot be refused. The coordinator reads `numRecords` from the logged stats itself and only that field (unknown statistics are skipped unconverted, so an extension such as `1e400` cannot fail the plan): kernel 0.30.1 parses it as `u64` and turns a negative, fractional or non-numeric count, or unparseable stats, into "no stats". Such stats are a corrupt log (`PlanError::InvalidLog`), and the count must agree with kernel's `Stats` | Kernel never checks these. Axon tasks carry footer-derived row groups, and leaves rely on file-relative positions. | `kernel_diff_dv::dv_file_row_count_rule_is_the_same_at_planning_and_in_the_leaf`, `kernel_diff_dv::a_checkpoint_without_stats_plans_and_reads_like_its_commits`, `kernel_diff_dv::a_footer_contradicting_itself_is_refused_at_planning_and_in_the_leaf`; coordinator `num_records_is_validated_when_present_and_optional_when_absent`, `scan_files::tests::only_num_records_is_read_from_the_stats` |
| A second read of the DV descriptor columns of kernel's scan rows (coordinator `scan_files`) | `DvInfo` has no descriptor accessor in 0.30.1. The descriptor is validated by `try_new` and must equal kernel's `DvInfo` field by field (`DvInfo: From<descriptor> + PartialEq`). | `scan_files::tests`; `kernel_diff_dv` |
| Locations and containment (`axon_scan_task::location`): original-spelling roots, once-decoded keys, `u`/`p` DV paths, R2 key boundary, symlink checks | Application policy: kernel's URL joining does not enforce root containment or the object-key contract. Kernel's `absolute_path` must resolve to the same object. | `tests::deletion_vector_paths_must_agree_with_kernel`; coordinator location tests; `kernel_diff_dv` (prefixed `u`, `p`) |
| Footer reading, row-group packing, placement | `Scan::execute` reads whole files. Distributed tasks need row-group granularity and per-task byte budgets. | `kernel_diff_dv` (split masks reassemble); oracle tests |
| Leaf Parquet I/O (ranged reads, push decoder, coalescing, budgets) | It runs on wasm32 with non-`Send` futures and ranged GETs. Kernel's default engine is native-only and reads files through its own handler. | every `kernel_diff_*` test (leaf output equals kernel's) |
| DV loading and decoding (`scan-leaf` `dv.rs`) | Kernel's stored-DV read fetches the whole object synchronously. Axon does one exact ranged read and bounds positions, cardinality and deadline while it parses. | `scan-leaf` `dv_kernel_diff` (decoder vs `row_indexes`, kernel-written DVs); `kernel_diff_dv` (end to end) |
| Applying DVs to split row ranges | Kernel's selection vector serves sequential whole-file reads. Axon tasks hold arbitrary row-group ranges of a file. | `kernel_diff_dv::split_deletion_vector_masks_reassemble_to_kernels_selection_vectors` |
| Logical reconstruction: column-mapping resolution (strict id matching), schema evolution, the transform interpreter, literal materialization, the raw partition-value fallback | Kernel's Arrow expression evaluator does not build for the wasm32 leaf. | `kernel_diff_logical` (each case also without the transform) |
| Residual filter evaluator | Kernel's evaluation handler is not available on wasm32, and kernel's file skipping is best effort. | `kernel_diff_filter` (kernel scan + exact DataFusion post-filter) |
| Kernel JSON in the contract (`axon_scan_task::kernel_json`) | `serde_json::Value` holds neither 128-bit integers nor NaN. Decimal `bits` wider than 64 bits travel as digit strings. Non-finite partition literals, which kernel's JSON writes as `null`, are listed explicitly by the coordinator (`FileTaskV1::non_finite_partitions`, omitted when empty); the leaf restores only those columns, at the positions the transform actually emits, each from its own raw partition value, which must parse as NaN or infinity. Non-finite predicate literals are refused at planning. | `kernel_json::tests`; `kernel_diff_logical` (wide decimal, NaN/infinity partitions); `kernel_diff_filter` (wide-decimal and non-finite literals) |

**Differences kept on purpose.** The leaf's filter also compares mixed integer/float and mixed-scale decimals, but kernel refuses those predicates while it builds the scan, so planning never reaches the leaf (`mixed_type_comparisons_are_refused_like_kernel`). `IN` follows SQL (NULL when nothing matches and the list holds NULL), as DataFusion does; kernel's own `In` evaluator is null-tolerant. A transform's required struct-patch entry must name a physical column even when an optional entry is present. This follows kernel's documented contract; kernel 0.30.1's evaluator counts all matched patches and would accept it.

Run the differential suites:

```sh
cargo test -p axon-scan-leaf --lib dv_kernel_diff
cargo test -p axon-dist-harness --test kernel_diff_dv --test kernel_diff_logical --test kernel_diff_filter
```

## Hosting topology, operational guards and the scorecard (Milestone 3 PR 7)

The production topology exists in code and runs locally end to end; the hosted shape is
configuration (a flip, not new code) and nothing hosted runs in this PR.

- **Front door** ([`axon-front-door`](crates/front-door/README.md)): a Worker with one Durable
  Object per execution in front of the coordinator (`axon-front-door serve`, a Container hosted,
  a process locally). It authenticates every hop (`COORDINATOR_SECRET` for client → Worker →
  DO → coordinator, `LEAF_SHARED_SECRET` for coordinator → scan Workers and → the native
  executor service route → NativeExecutor container → executor), plans with the existing
  coordinator, prices the plan and checks it against per-execution caps and a **durable** global
  ledger before admission, admits with a bounded queue (`503 busy` + `Retry-After`), runs the
  existing drivers with an absolute deadline and a cancel handle (`RunControl`; a deadline or
  cancellation closes the execution through the commit adapter), and answers only the published
  manifest reference.
- **STOP**: one record, `<output root>_ops/stop.json`, read by the front door Worker, the
  coordinator (which cancels running executions) and every executor (which refuse new tasks and
  drain); `axon-front-door stop|resume|status`.
- **Control records apart from data**: `CONTROL_BUCKET` routes `_control/` and `_ops/` keys to
  their own bucket (`axon_object_commit::SplitStore`); the hosted buckets are
  `axon-dist-bench-fixtures`, `axon-dist-bench-exchange` and `axon-dist-bench-control`.
- **Hosted guard**: anything non-local refuses without `--allow-hosted`, a spend cap (default
  $50), a named stop owner, the account id from the environment and a bucket allowlist.
- **Images**: built and pushed to GHCR by `.github/workflows/dist-exec-images.yml` on a
  `dist-images/*` tag, copied by digest to Cloudflare's registry by
  `crates/front-door/scripts/publish-images-to-cloudflare.sh` (guarded).
- **Scorecard** ([`axon-dist-bench`](crates/dist-bench/README.md)): workloads W1–W4, J, B, S, O, K,
  R through the front door at concurrency 1 and 8, every run checked against DataFusion, JSON +
  markdown. The local dry run is reported in
  [`docs/qualification/dry-run-2026-12-06.md`](docs/qualification/dry-run-2026-12-06.md), with the
  hosted phase's exact commands.

## Known limits (M2)

These are deliberate scope limits, each failing closed (an error, never a wrong result) unless noted:

- **Files outside the table root.** Absolute data files and `p` deletion vectors in another store (`PlanError::CrossStorePath`) or elsewhere in the same store (`PlanError::PathOutsideTableRoot`), as `SHALLOW CLONE` tables and imported files can have, are valid Delta but unsupported.
- **Encoded `?` or `#` in the table root.** Root folder names containing `%3F` or `%23` are rejected by the location contract.
- **Type widening.** Tables with the `typeWidening` or `typeWidening-preview` reader feature are refused at plan time and by leaves (`SUPPORTED_READER_FEATURES`).
- **NaN or infinite predicate literals.** Kernel's predicate JSON writes NaN and infinity as `null`, so a residual filter with such a literal is refused at plan time (`PlanError::UnsupportedFeature`, feature `non-finite float literal`). Partition values of that kind are read correctly.
- **Local filesystem tables are trusted dev/test targets.** Symlink containment is checked at plan time only, and the local file and local R2 modes are not an isolation boundary between tenants.
- **Global `COUNT(DISTINCT)` uses one partition.** Without `GROUP BY` there is one group, so the whole distinct set lives in one reducer and is bounded by its `max_distinct_values`; a two-phase plan that partitions by the distinct value is future work.
- **Integer `AVG` is exact.** Versions 1 and 2 and the remote reducers compute `AVG` over integers as a checked `Int64` sum divided by the count; DataFusion 56 accumulates it in `Float64`. Beyond 2^53 the two differ, and Axon's is the exact mean: `AVG` of `9007199254740993` and `-9007199254740992` is 0.5 in Axon and 0.0 in DataFusion. The oracle tests state this policy (`integer_avg_is_the_exact_sum_divided_by_the_count`).
- **Version 1 differs from DataFusion by design.** All NaN group keys are one key, and integer `SUM` overflow is an `ArithmeticOverflow` error instead of wrapping (see the [harness README](crates/dist-harness/README.md) for the full list, including version 1 decimal `AVG`).
- **No query-level deadline.** Each task has its own deadline and retry bounds; planning, queueing, reduction and the query as a whole are not time-bounded.
- **Export memory: the reader's own page decompression.** The export admits compressed bytes as they are fetched, every allocation that grows with the decoded rows, and the dictionary page of every chunk that may fall back to plain pages (its declared size). The Parquet reader's own decompression of other pages (data pages, and dictionary pages of chunks proven all-dictionary) is a transient bounded by the writer's page sizes, not admitted separately.
- **Export memory: repeated dictionary leaves that fall back to plain pages** are bounded by their whole column chunk (`num_values × longest value`), a conservative bound. Such a chunk whose bound exceeds the budget is refused (`LimitExceeded`), and one past the per-batch allowance is decoded a row at a time.
- **Local sink containment is case-insensitive by fallback (follow-up).** Resolving a local sink against the authorized root compares paths exactly and then, unconditionally, lowercased. On a case-sensitive volume, a sibling directory that differs only in case can be misclassified as inside the authorized root. Local file system targets are trusted dev/test targets; a volume-aware comparison is a follow-up.
- **Scans, aggregates, inner equijoins, sorts and `ROW_NUMBER` only.** Inner equijoins on integer and string keys run over object storage on two routes, hash (with probe splitting of hot partitions) and broadcast (workload 5), and `ORDER BY`, top-k and `ROW_NUMBER()` exist over object storage (workload 6); there are no outer, semi or anti joins, no salting of a hot build key, no range-partitioned sorts, and no other window functions (`RANK`, `DENSE_RANK`, aggregate windows, `RANGE` frames) yet.

From this directory, run:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo check -p axon-scan-task --target wasm32-unknown-unknown --locked
cargo check -p axon-kernel-wasm-check --target wasm32-unknown-unknown --locked
cargo check -p axon-object-commit --target wasm32-unknown-unknown --locked
cargo check -p axon-scan-leaf --target wasm32-unknown-unknown --locked   # needs clang for wasm (below)
```

The check crate activates the wasm randomness shims when compiling the vendored kernel. Later Parquet wasm builds with zstd require clang with the wasm target (on macOS use Homebrew LLVM and `CC_wasm32_unknown_unknown`; Apple clang may lack that target).

Milestone 1 roadmap: (1) contract and patched kernel; (2) native coordinator; (3) native/wasm leaf core; (4) reducer, local fan-out and oracle tests; (5) workers-rs leaf shim. Milestone 2 adds contract version 2 and partitioned final aggregation (above). The [fan-out harness](crates/dist-harness/README.md) can dispatch these contracts over HTTP to Worker and native pools selected by plan placement. Final reduction and the bounded exchange still run in the harness process.
