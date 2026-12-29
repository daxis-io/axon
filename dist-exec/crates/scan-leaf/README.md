# axon-scan-leaf

The leaf executor for `ScanTaskV1` and `ScanTaskV2`. It builds for native targets and for `wasm32-unknown-unknown`. On wasm32 the Worker shim (milestone PR 5) wraps it.

```rust
pub async fn execute_task(task: &ScanTaskV1, io: &dyn RangeReader, clock: &dyn Clock)
    -> Result<LeafResultV1, TaskRejected>;
pub async fn execute_task_v2(task: &ScanTaskV2, io: &dyn RangeReader, clock: &dyn Clock)
    -> Result<LeafResultV2, TaskRejected>;
pub async fn execute(task: &ScanTask, io: &dyn RangeReader, clock: &dyn Clock)
    -> Result<LeafResult, TaskRejected>; // answers in the task's version
pub enum TaskRejected { UnsupportedVersion(u32), EmptyQueryId, EmptyTaskId }

pub trait RangeReader: MaybeSendSync {
    fn get_range<'a>(&'a self, location: &'a str, range: Range<u64>) -> RangeFuture<'a>;
}
pub trait Clock: MaybeSendSync {
    fn now_ms(&self) -> u64;
}
```

`RangeFuture` and `MaybeSendSync` change with the target:

| | Native | wasm32 |
|---|---|---|
| `RangeFuture` | `BoxFuture` (`Send`) | `LocalBoxFuture` (`?Send`) |
| `MaybeSendSync` | `Send + Sync` | no bound |

On native, the future returned by `execute_task` is `Send`.

`execute_task` returns `Err(TaskRejected)` only when the task's identity cannot be echoed in a valid result. That happens when the contract version is not 1 (2 for `execute_task_v2`) or the query or task id is empty, which is exactly what `LeafResultV1::validate` (`LeafResultV2::validate`) checks for identity. The Worker shim maps it to HTTP 400. Every other bad task, including one that `ScanTaskV1::validate` rejects, yields an `Ok` result whose outcome is `InvalidTask`. Every `Ok` result passes `LeafResultV1::validate()`. If a payload would not, the outcome becomes `Internal`.

## Locations

All location rules come from the shared contract, `axon_scan_task::location`, which the coordinator uses too. The leaf does no root, path, `'u'`-prefix or percent-decoding work of its own.

- `TableRoot::parse(root_uri)` validates the root.
- `resolve_file(path)` resolves each data file, given either as a relative encoded path or as an absolute URL inside the root.
- `resolve_deletion_vector(dv)` resolves each `'u'` and `'p'` deletion vector. `'i'` deletion vectors have no location; the leaf Z85-decodes them.
- `RangeReader::get_range` receives the canonical absolute URL, `ResolvedLocation.url`. Canonical means a lowercase scheme and every segment decoded once, then re-encoded with the RFC 3986 `pchar` set.
- The object key is the URL path decoded once. `ObjectStoreRangeReader` derives it from the URL. For example, `letter=a%253Ab/x.parquet` has the key `letter=a%3Ab/x.parquet`, and `letter=c%20d/x.parquet` has the key `letter=c d/x.parquet`.
- `ScanTaskV1::validate()` applies the contract to every file and deletion vector before compilation. So a location the contract rejects is `InvalidTask`, raised before any I/O. That covers an invalid root, cross-store, outside-root, a dot or empty segment, a bad escape, and an unsafe `'u'` prefix such as `a%2Fb`, `x:` or `ab/`.
- See the contract's module docs and `crates/scan-task/tests/location.rs` for the exact rules.
- `hardening::contract_accepted_locations_are_readable_through_the_object_store` checks that whatever the contract accepts, the reader can use. Each form is checked in both relative and absolute spelling: spaces, `%25`, `%3A`, unicode, `=`, `+`, `~` and a double-encoded `%253A`. Each must resolve to the expected object key, be served by `ObjectStoreRangeReader`, and read through `execute_task`.

A `RangeReader` must return exactly the requested bytes with one ranged GET. It must never issue HEAD or list requests. Object sizes come from the task.

## Implementations

- `MemoryRangeReader` stores objects in memory and records every request.
- `ManualClock` is a deterministic clock that can also tick on every reading.
- Feature `native` adds two more. It is a compile error on wasm32.
  - `ObjectStoreRangeReader::new(store, url_prefix)` and `::local()` read through `object_store`.
  - `SystemClock` is backed by `std::time::Instant`.

## Behaviour

1. The deadline clock starts at entry, before anything else. Then the task is validated with `ScanTaskV1::validate`, its reader features are checked, and its schemas, predicate, transforms, literals and locations are compiled. All of this happens before any I/O, so a bad task fails with `InvalidTask` or `UnsupportedFeature` without reading anything. Malformed input is reported as a typed error, never a panic. Empty column paths, invalid decimal literals and schemas, and bad percent-escapes are all `InvalidTask`.
2. Each file goes through these steps:
   - The Parquet footer is read. One speculative suffix is requested, sized to the smaller of 64 KiB, the file size, and the budget left after anything already retained (a file's inline DV payload). It is never smaller than the 8-byte trailer. If that suffix does not hold the whole footer, it is released and the exact footer is read instead; its length comes from the trailer. Only if the exact footer and what is retained cannot fit together is the result `LimitExceeded`. The page index is skipped.
   - The deletion vector is read, if the file has one. This comes after the footer, so the file's row count can bound the parse.
   - The task's row groups are checked against the footer. Each `first_row_index` must equal the row group's real file-relative start, and its `num_rows` must match. The footer's declared row count must equal its row groups' rows (`axon_scan_task::delta::footer_rows`), and the file's `num_records` and DV `cardinality` are checked with `axon_scan_task::delta::check_file_rows`. Both are the rules the coordinator applies at planning: a present `num_records` equals the footer's rows (deleted rows included), an absent one falls back to them, and `cardinality` is at most the footer's rows (`Corrupt`).
   - Each task row group is decoded with `ParquetPushDecoder`. Only the projected root columns are read. Requested ranges are coalesced: ranges up to 32 KiB apart are merged into one GET, merged GETs are at most 8 MiB, and up to 4 run concurrently.
   - `max_buffered_bytes` is enforced before each fetch, on the transient footprint: what is already buffered, plus every byte about to be read (coalescing gaps included), plus every requested range that is only part of a fetched buffer. Such a range is copied out, so no slice keeps a coalesced allocation alive once the fetch returns. That footprint contributes to `peak_buffered_bytes`. The limit is checked again on `buffered_bytes()` after each push.
   - Before the executor copies a scan or decodes a Delta transform, it rejects any single raw partition value or transform string literal larger than the task buffer limit, including inputs for unprojected columns. This bounds an individual copy. The incoming task, cumulative smaller values and schema-only planning still need separate headroom.
   - Before a decode step, every sink reserves projected Parquet byte-array pages and Arrow values, offsets and validity alongside live decoder input and task state. The estimate uses whole column chunks because one page can hold the entire payload. It can refuse a streamable row group. Prefix-compressed values need a decoded length from the writer. Dictionary-encoded strings and binaries stay dictionary-encoded until expansion is admitted in bounded ranges. Mixed dictionary/plain pages also reserve possible fallback expansion. IPC batch boundaries may vary with the budget.
   - The peak reports admitted buffers and reservations. This assumes accurate file metadata and does not cover every native codec allocation, Arrow capacity, fixed-width decoder buffer or temporary copy. Use process and resident memory limits independently.
   - The deadline is checked before the DV read, before the footer read, before each row group, before each fetch and after each batch.
3. Each decoded batch goes through these steps in order:
   1. The deletion vector is applied at row position `first_row_index + offset`, which is file-relative.
   2. The logical columns are built.
   3. The residual filter is applied.
   4. The batch goes to the aggregator or to the Arrow IPC writer.
4. Deletion vectors are never skipped silently. Every check below fails the task:
   - Per row group, the rows removed must equal the bitmap's cardinality over that range.
   - The bitmap's size must equal the descriptor's `cardinality`.
   - Every deleted position must be smaller than the file's row count.
   - When a task covers the whole file, the rows removed must equal `cardinality`.

## Deletion vectors

Deletion vectors are implemented here rather than through `DeletionVectorDescriptor::read`. The kernel version reads the whole DV file through a synchronous `StorageHandler` and needs `url`.

| Storage type | How it is read |
|---|---|
| `'i'` | Z85 decode, then truncate to `sizeInBytes`. Z85 pads the payload. |
| `'u'` | The path is decoded from a z85 UUID with an optional prefix directory, then resolved against the table root. |
| `'p'` | The absolute URI is used as given, but it must lie inside the table root. |

A stored DV takes one ranged read:

- Offset under 64 KiB: one read of `[0, offset + 4 + sizeInBytes + 4)`, which includes the version byte.
- Otherwise: two ranges, the version byte and the DV itself.

Before the bitmap is parsed, these are checked:

- the version byte is 1
- the big-endian size equals `sizeInBytes`
- the little-endian magic is 1681511377 (portable format)
- the big-endian CRC-32 over the magic and bitmap matches

The bitmap is then parsed by hand, following Delta's "Deletion Vector Format" and RoaringFormatSpec. roaring's deserializers are not used. `RoaringTreemap::deserialize_from` lets a repeated key replace an earlier bucket. `RoaringBitmap::deserialize_from` ignores container offsets and never checks a run container's declared cardinality. Either could let a CRC-valid DV with a matching descriptor cardinality resurrect deleted rows. Every rule below is enforced, and any violation is `Corrupt`.

**64-bit `RoaringBitmapArray`**

- The layout is a u64 LE bucket count, then for each bucket a u32 LE high key followed by a portable 32-bit bitmap.
- Keys are strictly ascending, so distinct, and at most `0x7FFF_FFFF`: the most significant bit must be clear.
- The bucket count fits the payload, at 12 or more bytes per bucket.
- Empty buckets are allowed; Delta writes them.
- The payload is consumed exactly, with no trailing bytes.

**Portable 32-bit bitmap (RoaringFormatSpec)**

- **Cookie.** Either:
  - `12346` (no run containers), followed by a u32 container count of at most 65,536; or
  - `12347 | (count - 1) << 16`, followed by a run-container bitset of `ceil(count / 8)` bytes. The padding bits past the last container must be zero.
  - Any other cookie is rejected.
- **Descriptive header.** Each container has a u16 key and a u16 `cardinality - 1`. Keys must be strictly ascending.
- **Offset header.** It is present for cookie `12346`, or for `12347` with at least 4 containers. Each u32 offset, measured from the start of the bitmap, must equal the container's actual byte position. So a missing or wrong offset header is rejected.
- **Containers.** Each is read in order, and its decoded cardinality must equal its header.
  - Run (bit set): a u16 run count, then `(start, length - 1)` u16 pairs. Runs must be sorted and non-overlapping, meaning each start is greater than the previous end, and none may extend past 65,535. Adjacent runs are accepted and denote one merged range. An empty run container fails the cardinality check.
  - Array (no run bit, cardinality ≤ 4,096): strictly increasing u16 values, so sorted and unique.
  - Bitmap (no run bit, cardinality > 4,096): 1,024 u64 words whose popcount equals the cardinality.
  - Without a run bit, a container's kind is set by its cardinality. A body of the wrong kind is therefore misread, and the bitmap no longer lines up: the offsets, cardinalities or trailing-byte check fail.
  - Every container's bytes are accounted for: the next container's offset, or the next bucket and the final exactness check.
- **Bounds.** These are checked before a container is materialised, so a small DV cannot expand without limit:
  - every position must be below the file's row count, which is why the footer is read first;
  - the running number of positions may not exceed the descriptor's `cardinality`.
- Afterwards, the decoded set's size must equal `cardinality` exactly, and the per-row-group checks above apply.
- Inline DVs go through the same parse.
- **Time.** The task deadline is checked at each of these points, so no step does more than about 64 KiB of work between checks:
  - before each 64 KiB chunk of an inline DV's Z85 text as it is validated and decoded;
  - before each 64 KiB chunk of the incrementally computed CRC, which includes the first one;
  - before every bucket;
  - every 2,048 header entries and every 2,048 offsets (8 KiB each);
  - before every container, whose largest array or bitmap body is 8 KiB;
  - every 2,048 runs (8 KiB), both while a run container is parsed and while it is materialised.

  Containers are materialised in bulk: a bitmap container straight from its little-endian words (`RoaringBitmap::from_lsb0_bytes`), arrays with `append` and runs with `insert_range`. Nothing is built one set bit at a time.
- **Memory.** DV memory is charged against `max_buffered_bytes` before it is allocated, and only one file's DV is decoded at a time:
  - **Inline DVs stay encoded in the plan.** Compilation runs only O(1) checks:
    - the length is a multiple of 5;
    - the padded length fits `sizeInBytes`;
    - `sizeInBytes` fits the budget.

    A payload larger than the whole budget is `LimitExceeded` with no I/O. At scan time, each file's text is decoded before that file is read at all, after its padded decoded size (the allocated output, at most 3 bytes over `sizeInBytes`) is reserved. Decoding runs in 64 KiB chunks with a deadline check per chunk, validates the alphabet through a 256-entry lookup table, and writes into one preallocated buffer. So an invalid character is `Corrupt` with no read of the data file. The payload stays charged as retained while the footer is read, and is released with the file, so many individually admissible inline DVs never accumulate.
  - **Reservation.** Before a stored DV is fetched, or any DV's bitmap is built, the executor reserves the input bytes plus a bound on the decoded bitmap, which coexist while the bitmap is built. The input bytes are the single read from the version byte through the CRC, or, for an inline DV, the decoded payload that is already held. If the reservation does not fit, the result is `LimitExceeded` before the fetch or decode. The reservation is recorded in `peak_buffered_bytes`.
  - **Bound formula.** With `n = min(cardinality, rows)` positions in `K = min(n, ceil(rows / 2^16))` containers and `B = min(K, ceil(rows / 2^32))` non-empty buckets, the bound is `8 + 12*B + 11*K + 4*n`. That is:
    - 8 bytes for the bucket count;
    - 12 per bucket;
    - 11 per container: header, offset, at most one run-bitset bit, and a run count;
    - container data of at most 4 bytes per position.

    The data figure must cover every container kind roaring 0.11.5 can be left with by this decoder's materialisation:
    - arrays take 2 bytes per value;
    - a bitmap holds over 4,096 values in 8 KiB;
    - run stores take 4 bytes per run. `insert_range` makes a fresh container a run store when its first range spans more than 2 values, and later ranges stay separate runs, so a fragmented run container approaches 4 bytes per value.

    Empty buckets, which Delta writes, are dropped so they do not count.
  - **After decoding.** The reservation is replaced by the bitmap's actual retained size, measured as roaring's serialized size. The bitmap stays charged, as retained bytes added to every later fetch and push check, until its file is done. It is then released.
  - **Proxies, not exact measurement.** Heap use is bounded through documented proxies, not measured byte-for-byte. Roaring's serialized size tracks its heap within a small constant factor. The parser's own temporaries are also not separately charged: at most 65,536 headers, 65,536 offsets and one container's array or run list, under 1 MiB.
- **Interoperability.** The two Java-written files from RoaringFormatSpec's `testdata` are vendored in `tests/data/roaring-format-spec/` (Apache-2.0; see the README there). One uses run containers and offsets, the other does not. Both decode exactly to their documented 200,100 values, consuming every byte.

## Logical reconstruction (transforms)

The kernel emits a top-level `Expression::StructPatch` over the physical schema. Its output, matched by position, gives the logical schema. The leaf evaluates exactly that shape, and `Expression::Struct`, with these field expressions:

- literals
- top-level physical column references
- nested `Struct` without a nullability predicate

Anything else is `UnsupportedFeature`. A struct-patch entry that is not `optional` must name a physical column, whatever other entries match (`InvalidTask`); an optional entry for an absent column is ignored, as kernel's contract for `ExpressionFieldPatch::optional` states.

Transforms are decoded with `axon_scan_task::kernel_json`, which accepts a decimal literal's `bits` as a string of digits when it does not fit 64 bits. Kernel's JSON writes a NaN or infinite `float`/`double` literal as `null`, and the coordinator lists those partition columns in `FileTaskV1::non_finite_partitions`. Provenance is never taken from JSON content: the leaf walks the positions the transform actually emits for the file's physical schema (a field patch for a column the file lacks emits nothing), and every lost literal there must belong to a listed column of its type, which is restored from **its own** raw partition value (kernel parsed the literal with the same `parse_scalar`); every listed column must be restored exactly once. Anything else is `InvalidTask`: an unlisted or nested loss, a listed column that loses nothing, a raw value that does not parse or is not NaN or ±infinity, or a null literal of a non-primitive type (such as a forged marker).

With no transform, logical columns are matched to physical columns by physical name. A logical column missing from the physical schema is parsed from `partition_values` using the kernel's `PrimitiveType::parse_scalar`. An empty string becomes `""` or `b""` for string and binary columns, and null otherwise.

Column mapping:

Columns are matched strictly by the table's mode, with no fallback:

| Mode | Matches on |
|---|---|
| `None` | the logical name |
| `Name` | the physical name, which is the physical-schema field name (`delta.columnMapping.physicalName`) |
| `Id` | the parquet field id only: `parquet.field.id`, else `delta.columnMapping.id` on the physical-schema field |

In Id mode:

- Every file is checked, whatever the projection, `COUNT(*)` included. Each root and every struct child must carry a parquet field id, including structs inside lists and maps; list element and map key/value wrappers are exempt. Otherwise the file is `Corrupt`. This follows Delta's column-mapping reader requirements: refuse the file rather than guess by name. The coordinator rejects such files at plan time.
- Every physical-schema field must carry an id, checked recursively at compile time. Otherwise the task is `InvalidTask`.
- An id that the file does not contain is a column added later, so it reads as nulls. If that column is non-nullable, the file is `Corrupt`.

This is the same rule the coordinator uses.
- Nested struct, list and map fields are renamed to their logical names.
- Nested fields missing from older files are filled with nulls.
- Only conversions that preserve every value are applied. Anything that would change a value fails:
  - **Integers:** storage narrower than or equal to the target is converted by Arrow's checked cast, which errors on out-of-range values (for example a `byte` stored as INT32).
  - **Timestamps:** converted to microseconds exactly, not with Arrow's cast, which truncates nanoseconds even when `safe` is off. Seconds and milliseconds scale up with overflow checks. Nanoseconds are divided only when every value is a whole number of microseconds (`v % 1000 == 0`, negatives included). A sub-microsecond value, or an overflow, is `Corrupt`: the file holds values a Delta microsecond `timestamp` or `timestamp_ntz` cannot represent.
  - **Timezone retagging:** only the unit changes; the stored integer is never shifted. The output zone label comes from the Delta type, whatever the Parquet column says. A Delta `timestamp` becomes `Timestamp(µs, "UTC")`, and a `timestamp_ntz` becomes `Timestamp(µs)` with no zone. That includes Parquet `isAdjustedToUTC=false` columns and INT96. For example, a Parquet `TIMESTAMP(NANOS, isAdjustedToUTC=false)` value of `1_000_000_000` under a Delta `timestamp` column reads as `1_000_000 µs` labelled UTC. It is relabelled, not converted from any local zone. This matches Delta, where `timestamp` values are stored as UTC instants.
  - **Decimals:** storage width may differ only at the same precision and scale.
  - **Encodings:** string and binary encodings are converted. Dictionaries are unpacked to their value type first.
- Type widening (int to long, float to double, decimal precision, date to `timestamp_ntz`) is `UnsupportedFeature`, and so is Date64 to Date32, which would truncate.

Arrow types:

| Delta type | Arrow type |
|---|---|
| `timestamp` | `Timestamp(µs, "UTC")` |
| `timestamp_ntz` | `Timestamp(µs)` |
| arrays | `List<element>` |
| maps | `Map<key_value{key, value}>` |

Supported reader features: `deletionVectors`, `columnMapping`, `timestampNtz`, `v2Checkpoint`, `vacuumProtocolCheck`. The list is `axon_scan_task::delta::SUPPORTED_READER_FEATURES`, the one the coordinator plans with. Any other is `UnsupportedFeature`, including `typeWidening` and `typeWidening-preview`. (Kernel's own read-support check needs the snapshot's protocol and metadata, which a leaf never receives; the coordinator runs it before planning.)

## Residual filter

The residual filter is kernel `Predicate` JSON. Column references are logical names. It is evaluated with Arrow kernels under SQL three-valued logic, and a row is kept only where the result is TRUE.

| Predicate | Notes |
|---|---|
| `=` `<` `>` | `!=`, `<=` and `>=` are written as `Not` of these, as the kernel does |
| `IS DISTINCT FROM` | |
| `IS [NOT] NULL` | |
| `AND` `OR` `NOT` | Kleene logic |
| `x IN (literal, ...)` | SQL semantics: NULL when `x` is NULL, or when nothing matches and the list contains NULL |
| boolean columns and literals | |

Operand types must match, with these exceptions:

- integers are compared as Int64
- an integer compared with a float is compared as Float64
- decimals are compared at a common scale

Opaque or unknown predicates, arithmetic, and functions are `UnsupportedFeature`.

## Outputs

With `aggregate` set, the result is `PartialAggregates`.

| Aggregate | State |
|---|---|
| `COUNT(*)` | count of rows |
| `COUNT(col)` | count of non-null values; any column type |
| `SUM`, `AVG` | integers: checked Int64. Floats: Float64. `decimal(p, s)`: checked `Decimal128(min(38, p + 10), s)`. Overflow is `ArithmeticOverflow` |
| `MIN`, `MAX` | input type, widened to Int64 or Float64. Nulls are ignored. Floats are ordered by `f64::total_cmp`, with only NaN canonicalised (to positive NaN, the greatest). Signed zeros stay distinct: `MIN(-0.0, 0.0)` is `-0.0` and `MAX` is `0.0` |

| `COUNT(DISTINCT col)` (v2) | the exact set of distinct non-null values, canonicalized like group keys and sorted by canonical encoding |

- Empty states are `None`.
- Group keys are `ScalarV1`, and null keys form their own group. Float keys canonicalise NaN (one group) and zero (`-0.0` groups with `0.0`, keyed `0.0`). This differs on purpose from the MIN/MAX ordering.
- A global aggregate always returns one group.
- More than `max_groups` groups is `LimitExceeded`.
- Decimals are canonical unscaled strings. Binary values are standard padded base64.

Without `aggregate`, the projected rows are returned as an Arrow IPC stream in standard padded base64.

`max_output_bytes` caps the serialized payload:

- Arrow IPC: the base64 length. The IPC stream is written into a bounded buffer, with a raw budget of `floor(max / 4) * 3` bytes. A write that would pass the budget, whether the schema, a batch or the end-of-stream marker, fails with `LimitExceeded` before it is buffered.
- Aggregates: the JSON length.

`deadline_ms` is a budget measured from entry, the first clock reading before validation.

## Contract notes for the reducer (PR 4)

These are the leaf's semantics. A DataFusion 56 oracle has to be configured or adapted to match them.

- **Decimal `SUM` and `AVG` state:** `Decimal128(min(38, p + 10), s)` for a `decimal(p, s)` input. The scale is the same as the input's. The value is a canonical unscaled base-10 integer string. A sum with more than `min(38, p + 10)` digits is `ArithmeticOverflow`; it is never rounded or set to null. DataFusion's `sum(decimal(p, s))` also returns `decimal(min(38, p + 10), s)`, so states merge into the same type.
- **`AVG`:** the state is `{sum, count}` with the sum types above. The reducer divides.
- **`IN` in a residual filter:** SQL three-valued semantics, which is what DataFusion implements. `x IN (list)` is NULL when `x` is NULL, or when nothing matches and the list contains NULL. So `NOT IN` drops those rows. The kernel's own `In` is null-tolerant and differs here.
- **`MIN` / `MAX` floats:** `total_cmp` with NaN greatest and `-0.0 < 0.0`.

## Contract version 2

`execute_task_v2` runs a version 2 task through the same pipeline; `execute_task` runs a version 1 task through it with version 1 state types and returns byte-identical version 1 results.

- **Partitioned output.** With `output_partitioning`, every finished group goes to `partition_of(keys, num_partitions)`. The payload is `PartitionedAggregates`: non-empty partitions in ascending order, each keeping first-seen group order, so a retried task reproduces the same payload. Without it the payload is `PartialAggregates`.
- **`CountDistinct`.** Each group keeps a hash set of canonical values (`-0.0` is `0.0`, NaNs are one value). `max_distinct_values` bounds the values held across every group and aggregate of the task: one more is `LimitExceeded`.
- **Aggregation memory (version 2).** Held state is charged against `max_buffered_bytes` with fixed proxies that are the same on every target: `DISTINCT_VALUE_BYTES` (48) per distinct value plus its string or binary bytes, and `GROUP_BYTES` (64) plus `GROUP_SLOT_BYTES` (32) per key and per aggregate plus twice the key's string or binary bytes per group. Before each new group or distinct value is inserted, the aggregator checks it against what `max_buffered_bytes` leaves after retained file bytes and any reserved batch memory, so a batch that would cross the budget stops at the value that would cross it (`LimitExceeded`), holding at most that one transient value beyond what was admitted. The charged state stays held for the rest of the task: every later fetch and push check includes it, and it appears in `peak_buffered_bytes`. Version 1 does not charge aggregation state.
- **Deadline through finalization (version 2).** After the scan, converting groups (a check per 1,024 groups, and per 4,096 values and around the sort of a large distinct set), routing groups to partitions (a check per 1,024 groups) and serializing the payload (checks before and after) all run under the deadline, and a final check after the result is validated turns a late success into `LimitExceeded`. Version 1 keeps its original check points.
- **Decimal `AVG`.** The version 2 sum state is DataFusion 56's `avg` state: `Decimal128(38, s)` for `p <= 25`, else `Decimal256(76, s)`, accumulated with checked `i256` arithmetic. `SUM` keeps `Decimal128(min(38, p + 10), s)`.
- `wasm32` still builds; `scripts/check-wasm.sh` links the version-dispatching `execute`.

## Shared scan groups

`SharedScanGroup::new` takes one V2 row task. Register named `PartialAggSpecV2` branches with
`set_branch` and an optional kernel predicate over projected columns. With no branches,
`collect` succeeds without I/O. The first collection with active branches runs `scan_rows`
once and then aggregates the resident batches sequentially. Subsequent collections reuse
the batches and unchanged answers. A failed scan discards all batches. A failed aggregate
publishes no new answers and leaves a complete scan available for another edit.

Cancel the handle returned by `set_branch` to detach that branch. Cancelling the group handle
or the last branch stops new requests and releases data when `collect` observes the signal.
Cancellation does not interrupt a GET already in flight. Reattaching after all branches
have cancelled starts a fresh scan on the next collection. Group cancellation is permanent.

The task's `max_buffered_bytes` covers resident batches, branch filter scratch and copies,
aggregation state and cached answers. Before conversion the group reserves output space
using the actual group and distinct counts. Cached answers are charged for their allocated
vector and string capacities, including keys, nested distinct values and decimal text.
`memory().bytes()` reports retained bytes. An answer returned by `result` shares the cache
charge until eviction or group drop. The caller owns the cost of any surviving `Arc` after
that point.

This is a process-local library API with no production caller. One scan excludes planner Delta
log and footer reads and does not span plans split across multiple tasks.

## Contract version 3: Parquet export (`export`)

```rust
pub async fn execute_scan_to_objects(task: &TaskEnvelopeV3, io: &dyn RangeReader,
    store: &dyn CommitStore, authorized: &OutputRootV3, clock: &dyn Clock, options: ExportOptions)
    -> Result<ExportOutcome, TaskRejectedV3>;            // ExportOutcome { result: TaskResultV3, metrics }
pub fn export::export_fingerprint(scan: &ScanTaskV2, sink: &SinkSpecV3) -> Result<String, LeafError>;
pub fn export::inspect_part(bytes: &Bytes) -> Result<PartSchema, String>;      // verified schema
pub fn export::decode_part(bytes: Bytes, partition_values: Option<&[ScalarV1]>)
    -> Result<(PartSchema, Vec<RecordBatch>), LeafError>;                     // full output rows
```

A `ScanToObjects` task with a `ParquetExport` sink runs the embedded version 2 scan through the pipeline above. Rows reach the sink after deletion vectors, logical reconstruction and the residual filter (step 3.4). A `RunPartition` task (a `FinalAggregate` reducer or a `HashJoin`: native placement only, see `axon-reduce-task` and `axon-join-task`) and the `ArrowIpcExchange` placeholder sink are `UnsupportedFeature`. `Err(TaskRejectedV3)` (version or identity) is the only non-result. Every other failure is a typed `LeafErrorV1` in the `TaskResultV3`.

- **Before any I/O.** The envelope is validated, then `check_sink_root`. A sink root is `InvalidTask` when it is outside `authorized`, has a `_`-prefixed (reserved) segment below it, or shares objects with the table. Physical stores are compared (`s3://` and `r2://` name the same bucket); with feature `native`, local `file:///` roots are compared by filesystem identity (`local_roots_overlap`: canonicalized existing ancestor, case-insensitive). The writer is opened. The output schema's fingerprint must equal the sink's, else `InvalidTask`.
- **Schema fingerprint.** SHA-256 of a hand-built canonical text: output fields in projection order (name, nullability and type, recursively; metadata ignored), then the column-partitioning columns. It does not depend on `serde_json` features, so wasm32 and native agree.
- **Routing** (`export::encoder`). `check_partitioning` (also run by the coordinator at planning) requires every key column projected with a key type, and refuses float column partitions. `Single` uses partition 0. `Hash` is `partition_of(keys, n)` with the group-key reader (integers as Int64, canonical floats), so exports and partitioned aggregates agree. `Columns` assigns task-local ordinals in first-seen order and puts typed `partition_values` in the manifest. The columns leave the part files (Delta style), and a float column is `UnsupportedFeature`. More distinct partitions than `max_parts` is `LimitExceeded`.
- **Encoding.** One `ArrowWriter` per open partition: plain encoding (dictionaries hold about 3× their output), 64 KiB Snappy pages, one row group per part. Key-value metadata carries `axon.schema_fingerprint`, `axon.output_schema` (Arrow IPC, like `ARROW:schema`) and `axon.partition_columns`. A part file always records its rows: when no output column remains in it, it holds one all-null placeholder column, `_axon_rows`.
- **Memory.** `max_buffered_bytes` is a conservative accounting proxy, not a byte-exact allocator.
  - **Reservation.** Every allocation that grows with the input is reserved against it before it is made. The reservation counts:
    - what the task holds outside the encoder: decoder buffers, the retained deletion vector, the decoded batch, routed pieces, and the manifest page being built (each entry at its key length, its partition values and 512 bytes);
    - what the encoder holds;
    - what it is about to allocate.

    A reservation that fails is `LimitExceeded`, before the allocation. The accounted peak (`peak_buffered_bytes`) never exceeds the limit.
  - **Decoded batches.** An export decodes about `max_buffered_bytes / 16` of data per batch (at most 8,192 rows). The width is the projected column chunks' uncompressed size per row, plus what rebuilding a row adds.
  - **Reconstruction** (`dictionary.rs`).
    - **Dictionaries.** Byte-array leaves whose column chunk has a dictionary page are decoded as `Int32` dictionaries: a schema hint per row group, through structs, lists and maps. The leaf expands them after the deletion vector, so the Parquet reader never expands them.
    - **Admission.** Each row range of a decoded batch is admitted before it is reconstructed, next to what the task holds, the decoder's buffers and the decoded batch. The admission is exact: dictionary expansion is summed from the keys without allocating; literals (partition values, missing columns, the row index) at their exact width a row.
    - **Schema evolution.** Nested fields missing from the file are null-filled by `conform`. A sliced list or map rebuilds only the elements its offsets reference (`visible_elements`, its offsets rebased when the range does not start at 0), never the parent's whole child array. `schema::missing_nested_bytes` counts that exactly from the decoded arrays against the requested types, through structs, list elements and map entries, with the same field matching. Missing top-level columns are counted recursively by type (`null_row_bytes`).
    - **Ranges.** A batch whose reconstruction (dictionaries, literals, evolution nulls) exceeds `max_buffered_bytes / 16` is halved into ranges until each fits, or is one row.
    - **Dictionary→plain fallback.** Parquet 60's reader expands a batch's dictionary rows itself when a chunk falls back to plain pages mid-batch. So before the batch is requested, every hinted chunk not proven all-dictionary by its page-encoding statistics gets a bound:
      - its dictionary page alone is fetched;
      - the page's declared uncompressed size (from its Thrift header, `page_uncompressed_size`) is admitted before decompression, else `LimitExceeded`;
      - it is decompressed through Parquet's page reader and scanned for the longest value;
      - an unreadable page or header falls back to the chunk's uncompressed size;
      - a non-repeated leaf adds its longest value a row; a repeated leaf (list or map) adds its whole chunk, `num_values × longest`, since one row can hold any number of its values;
      - batch rows are capped so the total fits `max_buffered_bytes / 16`, one row a batch once a repeated leaf's chunk bound alone passes it;
      - one row's bound over what the budget leaves is `LimitExceeded` before decoding.
    - **Failure.** A range that does not fit is `LimitExceeded` before anything is expanded or rebuilt.
  - **Routing.**
    - **Slices.** Zero-copy slices are taken lazily, at most `min(budget / 16, max_part_bytes / 2)` bytes by the batch's average width.
    - **Groups.** The assignment and grouped row indices are reserved first, next to the open writers. `Routed::next` then materializes **one partition group at a time**. Each group's `take` is reserved first: the slice's bytes plus `TAKE_ARRAY_BYTES` (512) for every array it builds, so per-array allocations never scale with partitions × columns.
    - **Fitting.** `Encoder::fit` lazily splits each piece by its own rows' widths.
  - **Partition values.** Column partitioning refuses a row whose partition values cannot fit the manifest's 1,024-byte encoding (`LimitExceeded`) **before cloning them**. The lower bound is counted from the borrowed values: each string's exact escaped JSON length and each binary's base64 length, with their framing (`KeyReader::json_floor`). A new partition's exact JSON length is counted with a capped, non-allocating writer (`axon_scan_task::v3::partition_values_json_len`, which the contract's validation uses too).
  - **Open writers.** Each is charged its reported memory plus `WRITER_COLUMN_BYTES` (4.5 KiB) per leaf column. That is the column-writer state `memory_size` does not report: measured on parquet 60 at about 4.6 KB a column after a first write, of which it reports at most 256 bytes. It is reserved before the writer opens. Part-size decisions (target, ceiling) use the writer's data only. A schema whose single writer state exceeds the writers' half of the sink budget is `LimitExceeded` at `Encoder::new`, before any row is read.
  - **Routing state** (the grouped indices) is counted once: the sink's `outside` includes `Routed::held`, and `Routed::next` reserves only the group's `take` (`Routed::take_bytes`).
  - **Closing a part.** It reserves its output buffer (the row group plus a footer bound).
  - **Uploads.** Each one reserves the part's retained capacity and its copies (`ExportOptions::upload_copies`: 0 for `object_store`, 2 for the Worker's R2 binding), and, when it completes a manifest page, that page's JSON and its copies. Before `finish`, the last page and the receipt (64 KiB ceiling) with their copies are reserved.
  - **Guarantee.** Measured peak heap stays at most `2 × max_buffered_bytes + 8 MiB` above what was live before the task. The factor covers allocator capacity growth, Arrow padding and the pipeline's transient copies of a decoded batch; the constant covers fixed writer, schema, metadata and plan state. `tests/export_memory.rs` checks it with a counting global allocator; measured figures are in the workspace README.
  - **Sink budget.** Within that, the sink budget is `min(max_buffered_bytes / 2, ExportOptions::max_sink_bytes)`. Open writers (`memory_size()` plus buffer capacity plus their column-writer state) and the partition index share half of it; the other half covers a close, which copies pages into the part buffer. Before each piece, the least recently written writer closes when `max_open_partitions` are open and a new partition arrives, and the largest writer closes while the piece would overflow the writers' half. Before decoding a variable-width row group, the exporter checks whether the projected compressed input, decode reservation and existing state fit together. Under pressure it closes the largest open writers first, leaving room for reconstruction and part closure. Tighter budgets can produce more parts and uploads.

  Every closed part is written (create-only, through `axon-object-commit`'s writer behind `export/commit.rs`) before more rows are encoded.
- **Part size contract.** `part_target_bytes` is advisory: a writer closes once it holds at least the target, capped at the writers' half. The hard per-part ceiling is `max_part_bytes = min(2 × part_target_bytes, max_bytes, 256 MiB)`, where 256 MiB is the commit protocol's default part read budget.
  - A writer closes before a slice would take it past the ceiling, and slices are at most half of it.
  - Every encoded part is checked against the ceiling before it is uploaded.
  - A multi-row part still over it (the footer dominates: each row fits, together they do not) is decoded back from its bytes and re-encoded as parts of half its rows, recursively, in row order.
    - **Decoding** is reserved first (the decoded rows next to the oversized part). The decoded rows then stay held (in `held()`) until the last child is out.
    - **Children** are encoded **one at a time**: `make_room` and `close_next` hand out the next child, each reserved before its writer and output exist, only once the previous one was handed out (and written). Completed children never accumulate.
  - Only a single row plus the footer over the ceiling is `LimitExceeded`.
- **Caps and time.** `max_parts` and `max_bytes` are enforced before a part is written. A failure leaves no receipt. The budget is `min(scan.deadline_ms, deadline_at_ms - now)`. The clock must read epoch milliseconds (`EpochClock` natively, `Date.now()` in the Worker). It is checked through the scan, before every part write and before the receipt.
- **Readback.**
  - `inspect_part` decodes only the borrowed footer, with overflow-free bounds: the trailer first, then the `u32` length. It recomputes the fingerprint from the embedded schema, checks the file schema is the output schema minus the partition columns (or the placeholder), and reports the footer's rows (checked against the row groups).
  - `inspect_entry` also checks the footer's rows against the manifest entry, and each partition value against its column with `check_partition_value`, the same rule the decoder applies.
  - `ParquetPartInspector` implements the commit protocol's `PartInspector`: `schema_fingerprint`, plus the `inspect_entry` hook that acceptance and consumers call.
  - `decode_part` rebuilds partition columns from the typed values. Each value's variant must match its column exactly: `Int64` narrowed only when it fits, exact decimal precision and scale, exact timestamp zone, and nulls only for nullable columns. The decoded rows must be the footer's.
- **Metrics** (`ExportMetrics`, out of band): parts, rows, bytes, sink budget, effective part target, peak sink bytes, largest part, budget and open-partition flushes, peak open partitions, and the scan's `LeafMetricsV1`. `decode_flushes` counts the parts emitted early to make room for a row group. `header_json` renders them for `x-axon-export-metrics`.

`tests/export.rs` covers:
- kernel-exact readback, with deletion vectors, column mapping (name and id) and nested types;
- column partitions moved out and rebuilt;
- hash routing equal to `partition_of`;
- budget, open-partition and part-target flushes on a 40k-row generated table with an inline DV;
- partition-only and empty projections keep their rows (placeholder column, footer rows checked against entries);
- reserved sink segments and `s3://`/`r2://` overlap refused before any I/O;
- variable-width rows into 64 hash partitions under small budgets: `LimitExceeded` or success, never above the budget;
- the hard part ceiling: parts within `2 × target`, and a single incompressible row over it `LimitExceeded`;
- skewed widths (adjacent incompressible 90 KiB rows under a 128 KiB ceiling) split into separate parts;
- a footer-dominated two-row part (150 columns) re-encoded as two parts within the ceiling, rows in order;
- partition values: 1,000 plain bytes fit; 1,100 bytes, or 600 quotes that JSON escapes to 1,200, are `LimitExceeded` with nothing written;
- local sink directories that are symlinks into the table, into a third directory or into `_control/` refused by filesystem identity (resolved containment, reserved segments, table nesting);
- routing state counted once (a task limit with room for it once suffices; one byte less is refused);
- 512 nullable fields added to a struct after 8,192 rows were written export in ranges, identical to the kernel's read;
- `tests/export_memory.rs`: measured heap within `2 × budget + 8 MiB` for:
  - a wide projection, 64 hash partitions, and 3,000 tiny parts with the longest legal keys;
  - a 4 KiB partition literal, and a dictionary-encoded 4 KiB string;
  - their 1.5 MiB `LimitExceeded` paths;
  - 256 hash partitions of 128 booleans;
  - routing a 4 MiB partition value, or 600 quotes, refused without cloning it;
  - schema evolution (512 added fields: refused before any row at 4 MiB, exported in ranges at 16 MiB);
  - a dictionary→plain fallback after 6,000 refs to a 4 KiB string, and its 1.5 MiB `LimitExceeded` path (refused before decompressing its dictionary page);
  - 1,024 lists of 32 structs that gained 128 fields, rebuilt per sliced range (also read back identical to the kernel in `tests/export.rs`);
  - one list row of 6,000 dictionary refs followed by plain pages (`LimitExceeded` before decoding);
  - a ~13 MiB dictionary page stored in ~0.6 MB under 2 MiB (`LimitExceeded` before decompressing);
  - `AXON_MEM_CASE=<name>` runs a single scenario;
  - a footer-dominated split into 512 children handed out one at a time;
- `max_parts` and `max_bytes`, fingerprint mismatch, an unauthorized root, a passed deadline (no I/O) and an unechoable identity;
- empty output (a receipt with no parts);
- duplicate invocations converging on identical bytes.

## Metrics

| Metric | Meaning |
|---|---|
| `rows_read` | decoded rows |
| `rows_after_dv` | rows left after the deletion vector |
| `rows_after_filter` | rows left after the residual filter |
| `bytes_fetched` | bytes returned by `RangeReader`, including coalescing gaps, footers and DVs |
| `row_groups_read` | row groups decoded |
| `peak_buffered_bytes` | highest decoder or footer buffering |

## Building and checking for wasm32

`zstd-sys` compiles C for wasm32, so it needs a clang with the wasm32 target. Ubuntu's clang has it. Apple clang 17 does not ("No available targets are compatible with triple wasm32-unknown-unknown"), so on macOS use Homebrew LLVM:

```sh
export CC_wasm32_unknown_unknown=/opt/homebrew/opt/llvm/bin/clang
export AR_wasm32_unknown_unknown=/opt/homebrew/opt/llvm/bin/llvm-ar
cargo check -p axon-scan-leaf --target wasm32-unknown-unknown --locked
crates/scan-leaf/scripts/check-wasm.sh   # also proves no std::time panic path is linked
```

`check-wasm.sh` builds `examples/wasm_probe.rs`, a cdylib that calls `execute_task`, and fails if `time not implemented on this platform` appears in the linked module. `tests/wasm_guard.rs` checks the same rule at the source level on every native `cargo test`.

## Tests

Tests compare against two kinds of reference:

- The kernel's own `Scan::execute`, run through `delta_kernel_default_engine` as a native-only dev-dependency.
- Values hand-computed from delta-kernel-rs fixtures and from a generated three-row-group table. That table's DV spans row-group boundaries and is stored as `'u'`, `'i'` and `'p'`.

The cases cover:

- DVs
- column mapping in name and id mode, including nested types
- partitions
- row-group splits, whose union must equal the single-task result
- every limit, the deadline and overflow
- fail-closed rejections

Differential tests make kernel the oracle for Axon's own Delta code. `src/dv_kernel_diff.rs` (native only) decodes DVs written by kernel's `StreamingDeletionVectorWriter` and compares every position with `DeletionVectorDescriptor::row_indexes`. The `kernel_diff_*` tests in `dist-harness` run coordinator plans through this leaf and compare against kernel's selection vectors and `Scan::execute` rows. See "Delta semantics: what kernel owns vs what Axon owns and why" in the workspace README.

Fixture provenance is listed in `tests/data/README.md`.

## Contract version 3: aggregate-state exchange (`export::agg_state`)

A `ScanToObjects` task with an `AggregateStateExchange` sink (an aggregate scan; the sink is the scan's own hash partitioning, or `Single` when unpartitioned) runs the version 2 partial aggregation exactly as `execute_task_v2` does: same pipeline, caps (`max_groups`, `max_distinct_values` charged against `max_buffered_bytes`) and `axon-key-hash-v1` routing. Instead of an inline payload it writes each partition's groups, lowest partition first, as `axon-agg-state-v1` parts (see `axon_scan_task::v3::agg_state`): groups sorted strictly ascending by canonical key, one canonical JSON line each, a header and a trailer count. A retried task therefore writes byte-identical parts.

- `agg_state_spec(scan)` derives the `AggStateSpecV3` (aggregate plus the Arrow types the leaf reads its input columns as) from the compiled plan; its fingerprint must equal the sink's, or the task is `InvalidTask` before any I/O. The coordinator calls the same function.
- **Bounds.** `max_buffered_bytes` is a conservative accounting proxy (the export's memory contract: measured heap within `2 × max_buffered_bytes + 8 MiB`, `tests/agg_state_memory.rs`). Converting the aggregation table to contract groups is reserved first (both coexist while it runs). Each group's line is measured before it is encoded. Every growth of the part buffer (capacity doubling up to the ceiling), the upload's copies (`upload_copies`), each manifest entry with its part key, a completed manifest page and finally the last page and the receipt are reserved against `max_buffered_bytes`, together with the converted state still held, before they are allocated; a failed check is `LimitExceeded`. A group is never split across parts. Part boundaries depend on the sink spec only (the target and the ceiling), so a retried task writes byte-identical parts on any executor; an executor whose sink budget cannot hold the ceiling refuses the task (`LimitExceeded`). Every group is checked against the spec (shape, value types, canonical float keys) before it is encoded. `MIN`/`MAX` of strings or binary charge the retained extremum's bytes as it grows (version 2), and a column only `COUNT(column)` reads may be of any type (`CountOnly`, fingerprinted by `export::canonical_type`). Parts close at `part_target_bytes` (advisory, at most a quarter of `max_buffered_bytes`) and never exceed the hard ceiling `min(2 × part_target_bytes, max_bytes, 256 MiB, sink budget)`; one group whose line exceeds it is `LimitExceeded`. `max_parts` and `max_bytes` fail typed. The deadline is checked every 1,024 groups and before every part.
- Metrics (`x-axon-export-metrics`): `parts`, `rows` (groups), `bytes`, `peak_sink_bytes`, `max_part_bytes` and the scan's counters.
- `AggStatePartInspector` checks a state part's header and trailer (canonical), its partition and group count against the manifest entry, and returns its fingerprint; `ExchangePartInspector` dispatches Parquet and state parts, for a coordinator accepting both stages of a two-stage aggregation.
- `arrow_input_type` maps a contract input type back to Arrow (the reducer's input schema).

## Contract version 3: row exchange (`export::row_exchange`)

A `ScanToObjects` task with a `RowExchange` sink (a row scan, hash-partitioned on its join keys) runs the export pipeline above, with the encoder writing **`axon-row-exchange-v1` Arrow IPC stream parts** instead of Parquet (`encoder::PartFormat::RowExchange`): routing, the shared writer budget, the advisory target, the hard part ceiling, the manifest and receipt accounting are the export's. This runs on wasm32 (the Worker) and natively; it needs `arrow-ipc`, never DataFusion.

- `row_exchange_spec(scan, keys, P)` derives the `RowExchangeSpecV3` (the output fields with the leaf's types, the key columns and the routing with explicit key coercion: integers as `Int64`, strings as `Utf8`; other key types and nested columns are `UnsupportedFeature`). Its fingerprint must equal the sink's, or the task is `InvalidTask` before any I/O. The coordinator calls the same function.
- **Encoding.** One IPC stream per part: no compression, no dictionaries, no field or message metadata; every batch in canonical physical form (`encoder::canonical_batch`: zeroed or empty values under NULLs, fresh bitmaps, a validity bitmap exactly when a value is NULL; its copy is reserved as a transient); the canonical part header (codec, fingerprint, partition, spec) in the schema metadata; one record batch per encoded piece; the end-of-stream marker. Each piece's encoding is reserved first as an upper bound (`encoder::ipc_batch_bound`: Arrow memory, buffer padding, message header) plus one chunk, and written into fixed 16 KiB chunks that never reallocate; closing reserves and allocates one exact-size buffer. The same rows in the same order give the same bytes, so a retried task writes byte-identical parts. Measured heap within `2 × max_buffered_bytes + 8 MiB` (`tests/row_exchange_memory.rs`).
- **Decoding.** `decode_part(bytes, expected)` (zero-copy over the part's bytes) first walks the message framing and checks every message's flatbuffer header before any body is decoded (version 5, no custom metadata, the schema first, then only uncompressed record batches, no dictionary batch, each body inside the part), so a compressed body is never decompressed; then it checks the canonical header, codec, fingerprint against the spec, partition, the stream schema against the spec's fields, every value (Arrow's validation, including no NULL in a non-nullable field, and every decimal within its precision), no empty record batch, the end-of-stream marker with nothing after it, at least one row, every row's coerced key against the partition, and the canonical encoding (the batches, in canonical form, re-encoded by the sink's writer into a comparing sink must reproduce the bytes: one accepted byte form, so other bytes under a NULL are refused); every failure is `Corrupt`. Routing and the row check hash each key in place (`KeyHasher` over borrowed values), so a wide string key is never copied (`tests/row_exchange_bounds.rs`).
- **Executor independence.** An exchange task is never shrunk: `ExportOptions::max_task_bytes` (the executor's per-task share) or `max_sink_bytes` below the task's budget refuses it with `LimitExceeded`, so its parts depend on its envelope alone. Every sink charges each manifest entry's part key at its planned bound (the key under a 128-byte invocation id), so a retry's invocation id never moves a flush or a part boundary (`tests/row_exchange_identity.rs`). `RowExchangePartInspector` (acceptance) runs it and checks the manifest entry's partition and rows; `RowExchangeHeaderInspector` checks only the header (for a reader that decodes in full itself, as a join does). `ExchangePartInspector` dispatches row exchange parts too. `join_output_schema(spec)` is the joined schema and fingerprint a `HashJoin` writes.
- Golden part and fail-closed rejections: `tests/row_exchange.rs`.

**Broadcast exchange and fused probe scan (PR 5).** A `BroadcastExchange` sink (single routing: hash-partitioned by the keys into one partition) runs exactly as a `RowExchange` sink and, like it, is never shrunk by an executor. `export::scan_rows(task, io, clock, deadline_at_ms, consumer, metrics)` runs a row scan through the export pipeline (the same admissions, so the leaf memory contract) and hands every filtered batch to a `RowConsumer` (a broadcast join's probe side) instead of an encoder: what the consumer reports as `held` is charged as task state before every fetch and decode, each batch is charged (at its retained Arrow memory) before it is handed over, a zero-copy view of a larger decoded batch is compacted under reservation first, and a consumer that reports `stopped` (its join failed) stops the scan at its next decoded range, rows or not. Measured in `tests/probe_memory.rs` (counting allocator).

## Local supplied-scan qualification

Build the one-shot example from the `dist-exec` directory.

```sh
cargo +1.95.0 build --locked -p axon-scan-leaf --features native --example supplied_scan
target/debug/examples/supplied_scan --capabilities
```

Turntable's `qualification/flow-axon-supplied` drives this example. The host
owns authorization, descriptor and footer checks and the outer timeout.
It supplies the SHA-256 of the exact compact, sorted UTF-8 JSON as the only
argument and writes the `task`, `snapshot` and `objects` envelope on stdin.
The receiver verifies bounds and the supplied file digest and executes the
v1 task with `MemoryRangeReader`. It has no storage fallback or server.
A successful run writes a validated `LeafResultV1` to stdout. On refusal
discard the entire attempt. An envelope checksum alone grants no authority.
