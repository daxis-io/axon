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

`axon-key-hash-v1` (`axon_scan_task::key_hash`, `partition_of(&[ScalarV1], n)`) is `fmix64(fnv1a64(encoding)) % n`. A key tuple encodes as `u32le(count)` followed by type-tagged values (`00` Null, `01` Boolean, `02` Int64 `i64le`, `03` Float64 canonical bits `u64le`, `04` Decimal128 precision, scale and canonical text, `05` Utf8, `06` Binary base64 text, `07` Date32 `i32le`, `08` TimestampMicros `i64le` plus optional zone; text is `u64le` length then bytes). It uses no `std::hash`, seed, pointer width or endianness, so native, wasm32 and non-Rust implementations agree; `key_hash` and `partition_of` stream the encoding into the hash, so they allocate nothing whatever the key's size; golden vectors produced by an independent implementation are pinned in `crates/scan-task/tests/key_hash.rs`. The hash is unkeyed: chosen keys can skew partitions, which per-partition caps turn into a limit error, never a wrong result.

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
- `RunPartition { operator, inputs, output_partition, sink }`. It takes 1–64 sealed inputs, each with its seal at the derived key, none from its own stage, and no duplicate port, stage and partition. `OperatorSpecV3` has only `Noop` in this pull request; operators arrive with the reducers and joins.

`SinkSpecV3` fixes the sink:

- the output (`ParquetExport` or `ArrowIpcExchange`);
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
<root>/<execution>/<stage>/<task>/<fence>/<invocation>/<partition>/<sequence>.<parquet|arrows>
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

- the Arrow IPC exchange and a versioned aggregate-state codec for remote partitioned reducers;
- `RunPartition` operators (hash exchange and joins, broadcast, sort, top-k and windows on DataFusion 56);
- dispatch of version 3 tasks to Workers and the native executor;
- a per-partition index for manifest fan-in;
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

## Known limits (M2)

These are deliberate scope limits, each failing closed (an error, never a wrong result) unless noted:

- **Files outside the table root.** Absolute data files and `p` deletion vectors in another store (`PlanError::CrossStorePath`) or elsewhere in the same store (`PlanError::PathOutsideTableRoot`), as `SHALLOW CLONE` tables and imported files can have, are valid Delta but unsupported.
- **Encoded `?` or `#` in the table root.** Root folder names containing `%3F` or `%23` are rejected by the location contract.
- **Type widening.** Tables with the `typeWidening` or `typeWidening-preview` reader feature are refused at plan time and by leaves (`SUPPORTED_READER_FEATURES`).
- **Local filesystem tables are trusted dev/test targets.** Symlink containment is checked at plan time only, and the local file and local R2 modes are not an isolation boundary between tenants.
- **Global `COUNT(DISTINCT)` uses one partition.** Without `GROUP BY` there is one group, so the whole distinct set lives in one reducer and is bounded by its `max_distinct_values`; a two-phase plan that partitions by the distinct value is future work.
- **Version 1 differs from DataFusion by design.** All NaN group keys are one key, and integer `SUM` overflow is an `ArithmeticOverflow` error instead of wrapping (see the [harness README](crates/dist-harness/README.md) for the full list, including version 1 decimal `AVG`).
- **No query-level deadline.** Each task has its own deadline and retry bounds; planning, queueing, reduction and the query as a whole are not time-bounded.
- **Export memory: the reader's own page decompression.** The export admits compressed bytes as they are fetched, every allocation that grows with the decoded rows, and the dictionary page of every chunk that may fall back to plain pages (its declared size). The Parquet reader's own decompression of other pages (data pages, and dictionary pages of chunks proven all-dictionary) is a transient bounded by the writer's page sizes, not admitted separately.
- **Export memory: repeated dictionary leaves that fall back to plain pages** are bounded by their whole column chunk (`num_values × longest value`), a conservative bound. Such a chunk whose bound exceeds the budget is refused (`LimitExceeded`), and one past the per-batch allowance is decoded a row at a time.
- **Local sink containment is case-insensitive by fallback (follow-up).** Resolving a local sink against the authorized root compares paths exactly and then, unconditionally, lowercased. On a case-sensitive volume, a sibling directory that differs only in case can be misclassified as inside the authorized root. Local file system targets are trusted dev/test targets; a volume-aware comparison is a follow-up.
- **Scans and aggregates only.** There are no joins, sorts, `LIMIT`/top-k or window functions yet; queries are a filtered projection or a (partitioned) aggregate.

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
