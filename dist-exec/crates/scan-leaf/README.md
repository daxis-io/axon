# axon-scan-leaf

The leaf executor for `ScanTaskV1`. It builds for native targets and for `wasm32-unknown-unknown`. On wasm32 the Worker shim (milestone PR 5) wraps it.

```rust
pub async fn execute_task(task: &ScanTaskV1, io: &dyn RangeReader, clock: &dyn Clock) -> LeafResultV1;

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

`location` is an absolute URI. For data files it is `table.root_uri` joined with the file's `path`, keeping the log's percent-encoding. For `'u'` deletion vectors it is the derived `deletion_vector_<uuid>.bin` path. For absolute paths it is the path as given. A relative path may not escape the table root.

A `RangeReader` must return exactly the requested bytes with one ranged GET. It must never issue HEAD or list requests. Object sizes come from the task.

## Implementations

- `MemoryRangeReader` stores objects in memory and records every request.
- `ManualClock` is a deterministic clock that can also tick on every reading.
- Feature `native` adds two more. It is a compile error on wasm32.
  - `ObjectStoreRangeReader::new(store, url_prefix)` and `::local()` read through `object_store`.
  - `SystemClock` is backed by `std::time::Instant`.

## Behaviour

1. The task is validated with `ScanTaskV1::validate`, its reader features are checked, and its schemas, predicate and transforms are compiled. All of this happens before any I/O, so a bad task fails with `InvalidTask` or `UnsupportedFeature` without reading anything.
2. Each file goes through these steps:
   - The deletion vector is read, if the file has one.
   - The Parquet footer is read. The decoder asks for a speculative suffix of 64 KiB or less, then requests only what else it needs. The page index is skipped.
   - The task's row groups are checked against the footer. Each `first_row_index` must equal the row group's real file-relative start, and its `num_rows` must match.
   - Each task row group is decoded with `ParquetPushDecoder`. Only the projected root columns are read. Requested ranges are coalesced: ranges up to 32 KiB apart are merged into one GET, merged GETs are at most 8 MiB, and up to 4 run concurrently.
   - `max_buffered_bytes` is enforced before each fetch, counting what is already buffered plus the coalesced bytes about to be read. It is checked again on `buffered_bytes()` after each push.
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
| `'p'` | The absolute URI is used as given. |

A stored DV takes one ranged read:

- Offset under 64 KiB: one read of `[0, offset + 4 + sizeInBytes + 4)`, which includes the version byte.
- Otherwise: two ranges, the version byte and the DV itself.

Before the bitmap is deserialized with `roaring::RoaringTreemap::deserialize_from`, these are checked:

- the version byte is 1
- the big-endian size equals `sizeInBytes`
- the little-endian magic is 1681511377 (portable format)
- the big-endian CRC-32 over the magic and bitmap matches

## Logical reconstruction (transforms)

The kernel emits a top-level `Expression::StructPatch` over the physical schema. Its output, matched by position, gives the logical schema. The leaf evaluates exactly that shape, and `Expression::Struct`, with these field expressions:

- literals
- top-level physical column references
- nested `Struct` without a nullability predicate

Anything else is `UnsupportedFeature`.

With no transform, logical columns are matched to physical columns by physical name. A logical column missing from the physical schema is parsed from `partition_values` using the kernel's `PrimitiveType::parse_scalar`. An empty string becomes `""` or `b""` for string and binary columns, and null otherwise.

Column mapping:

- Name mode matches on `delta.columnMapping.physicalName`.
- Id mode matches on the parquet field id when the file has ids, and falls back to the name otherwise.
- Nested struct, list and map fields are renamed to their logical names.
- Nested fields missing from older files are filled with nulls.
- Permitted casts: integer and float widening, Delta type widening, timestamp unit and zone normalisation, and string, binary and dictionary encodings. Any other cast is `UnsupportedFeature`.

Arrow types:

| Delta type | Arrow type |
|---|---|
| `timestamp` | `Timestamp(µs, "UTC")` |
| `timestamp_ntz` | `Timestamp(µs)` |
| arrays | `List<element>` |
| maps | `Map<key_value{key, value}>` |

Supported reader features: `deletionVectors`, `columnMapping`, `timestampNtz`, `typeWidening`, `typeWidening-preview`, `v2Checkpoint`, `vacuumProtocolCheck`. Any other is `UnsupportedFeature`.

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
| `MIN`, `MAX` | input type, widened to Int64 or Float64. Nulls are ignored. Floats are ordered by `total_cmp` with NaN greatest |

- Empty states are `None`.
- Group keys are `ScalarV1`, and null keys form their own group.
- A global aggregate always returns one group.
- More than `max_groups` groups is `LimitExceeded`.
- Decimals are canonical unscaled strings. Binary values are standard padded base64.

Without `aggregate`, the projected rows are returned as an Arrow IPC stream in standard padded base64.

`max_output_bytes` caps the serialized payload:

- Arrow IPC: the base64 length, checked after each batch.
- Aggregates: the JSON length.

`deadline_ms` is a budget measured from the first clock reading. It is checked before each fetch and after each batch. Every successful result passes `LeafResultV1::validate()` before it is returned; one that fails becomes `Internal`.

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
