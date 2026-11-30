# axon-scan-leaf

The leaf executor for `ScanTaskV1`. It builds for native targets and for `wasm32-unknown-unknown`. On wasm32 the Worker shim (milestone PR 5) wraps it.

```rust
pub async fn execute_task(task: &ScanTaskV1, io: &dyn RangeReader, clock: &dyn Clock)
    -> Result<LeafResultV1, TaskRejected>;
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

`execute_task` returns `Err(TaskRejected)` only when the task's identity cannot be echoed in a valid result. That happens when the contract version is not 1 or the query or task id is empty, which is exactly what `LeafResultV1::validate` checks for identity. The Worker shim maps it to HTTP 400. Every other bad task, including one that `ScanTaskV1::validate` rejects, yields an `Ok` result whose outcome is `InvalidTask`. Every `Ok` result passes `LeafResultV1::validate()`. If a payload would not, the outcome becomes `Internal`.

## Locations

`location` is an absolute URI. It names an object strictly below `table.root_uri`. The rules:

- A data file `path` may be an absolute, percent-encoded URL inside the root, which is what the coordinator emits. It may also be relative to the root, as in the Delta log. An absolute URL is used as given, with no double prefixing; a relative path is joined to the root.
- A `'u'` deletion vector resolves to `<prefix>/deletion_vector_<uuid>.bin` under the root. The protocol does not restrict the random prefix, so any prefix is accepted if the derived path is a plain relative reference that passes the containment checks below. That means:
  - `a_b` and `ab/cd` are allowed; `/` makes nested directories
  - the prefix may not contain `:`, because a first segment such as `s3:` parses as a URL scheme
  - the prefix may not start with `/`, or contain `?`, `#`, `\` or NUL
  - after decoding, the path may not contain `..`, `%2e%2e` or empty segments
- A `'p'` deletion vector must also lie inside the root.
- The root must satisfy the root rules in [Path rules](#path-rules-mirrored-by-the-coordinator). Normalising it keeps `scheme://authority` and the root slash.
- Containment is checked on the canonical form. That is the URL path percent-decoded exactly once, which is the object key. The checks:
  - the scheme must match, ignoring case
  - the authority must match exactly
  - the decoded path must sit under the decoded root path
  - no empty, `.` or `..` segment, backslash, NUL, query or fragment
  - every `%` must be followed by exactly two ASCII hex digits, so `%+2`, `%2`, `%zz` and `%%` are rejected; the decoded bytes must be UTF-8
- A violation is `InvalidTask`, raised before any I/O. So `..`, `%2e%2e`, `a%2F..%2F..` and `s3://other/` cannot escape.
- Readers decode the URL path once. For example, `letter=a%253Ab/x.parquet` is the key `letter=a%3Ab/x.parquet`.

A `RangeReader` must return exactly the requested bytes with one ranged GET. It must never issue HEAD or list requests. Object sizes come from the task.

## Path rules (mirrored by the coordinator)

These rules are what the leaf implements, in `src/location.rs` and `dv::uuid_relative_path`. Every violation is `InvalidTask`, raised before any I/O.

1. **Decoding.** A URL path is percent-decoded exactly once, and the result is the object key. Every `%` must be followed by exactly two ASCII hex digits (`0-9a-fA-F`). So `%+2`, `%-2`, `%2`, `%`, `%zz` and `%%` are rejected. The decoded bytes must be UTF-8.
2. **Table root.**
   - The form is `scheme://authority`, optionally followed by `/segment/...`.
   - It may end with at most one `/`.
   - Each encoded segment must be non-empty. After decoding, a segment must not be empty, `.` or `..`, and must not contain `/`, `\` or NUL. An encoded slash (`%2F`, `%2f`) would change the segment structure, so it is rejected.
   - Accepted: `s3://bucket`, `s3://bucket/`, `file:///`, `file://`, `file:///data/t`, `file:///data/t/`, `s3://b/my%20table`.
   - Rejected: `s3://bucket//`, `file:///data/t//`, `s3://b//t`, `file:////x`, `s3://bucket/t%2F`, `s3://b/a%2Fb`, `s3://b/%2e%2e`.
   - The normalised base is `scheme://authority/` plus each encoded segment followed by `/`. So `file:///` joins `x` as `file:///x`, and `s3://bucket` joins it as `s3://bucket/x`.
3. **Locations** (data-file `path`, `'u'` and `'p'` deletion vectors).
   - A location is either an absolute URL used as given, or a relative path. A relative path must be non-empty, must not start with `/`, and is appended to the base.
   - The URL must have no query or fragment.
   - The scheme must match the root's, ignoring case, and the authority must match exactly.
   - The decoded path must start with the decoded root path.
   - The part after the root must be one or more segments. None may be empty, `.` or `..`, or contain `\` or NUL.
   - A `%2F` inside a location decodes to a real `/` in the object key. That is allowed, and it is checked as a segment boundary.
4. **`'u'` deletion-vector prefix.**
   - `pathOrInlineDv` is `<prefix><20-char z85 UUID>`, and the derived path is `<prefix>/deletion_vector_<uuid>.bin` (just `deletion_vector_<uuid>.bin` with no prefix).
   - The prefix may be any string, `/` included, as long as it:
     - contains no `:`, because a first segment such as `s3:` would parse as a URL scheme;
     - does not start with `/`;
     - contains no `?`, `#`, `\` or NUL.
   - The derived path must then pass rule 3 as a relative location. So `a_b`, `ab/cd`, `a.b` and `a%2Fb` are accepted, and `..`, `%2e%2e`, `a//b` and `ab/../..` are rejected.

## Implementations

- `MemoryRangeReader` stores objects in memory and records every request.
- `ManualClock` is a deterministic clock that can also tick on every reading.
- Feature `native` adds two more. It is a compile error on wasm32.
  - `ObjectStoreRangeReader::new(store, url_prefix)` and `::local()` read through `object_store`.
  - `SystemClock` is backed by `std::time::Instant`.

## Behaviour

1. The deadline clock starts at entry, before anything else. Then the task is validated with `ScanTaskV1::validate`, its reader features are checked, and its schemas, predicate, transforms, literals and locations are compiled. All of this happens before any I/O, so a bad task fails with `InvalidTask` or `UnsupportedFeature` without reading anything. Malformed input is reported as a typed error, never a panic. Empty column paths, invalid decimal literals and schemas, and bad percent-escapes are all `InvalidTask`.
2. Each file goes through these steps:
   - The Parquet footer is read. The decoder asks for a speculative suffix of 64 KiB or less, then requests only what else it needs. The page index is skipped.
   - The deletion vector is read, if the file has one. This comes after the footer, so the file's row count can bound the parse.
   - The task's row groups are checked against the footer. Each `first_row_index` must equal the row group's real file-relative start, and its `num_rows` must match.
   - Each task row group is decoded with `ParquetPushDecoder`. Only the projected root columns are read. Requested ranges are coalesced: ranges up to 32 KiB apart are merged into one GET, merged GETs are at most 8 MiB, and up to 4 run concurrently.
   - `max_buffered_bytes` is enforced before each fetch, on the transient footprint: what is already buffered, plus every byte about to be read (coalescing gaps included), plus every requested range that is only part of a fetched buffer. Such a range is copied out, so no slice keeps a coalesced allocation alive once the fetch returns. That footprint is what `peak_buffered_bytes` reports. The limit is checked again on `buffered_bytes()` after each push.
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

## Logical reconstruction (transforms)

The kernel emits a top-level `Expression::StructPatch` over the physical schema. Its output, matched by position, gives the logical schema. The leaf evaluates exactly that shape, and `Expression::Struct`, with these field expressions:

- literals
- top-level physical column references
- nested `Struct` without a nullability predicate

Anything else is `UnsupportedFeature`.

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

Supported reader features: `deletionVectors`, `columnMapping`, `timestampNtz`, `v2Checkpoint`, `vacuumProtocolCheck`. Any other is `UnsupportedFeature`, including `typeWidening` and `typeWidening-preview`, as on the coordinator.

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

Fixture provenance is listed in `tests/data/README.md`.
