//! Measured high-water marks of the export sink (a counting global allocator).
//!
//! The documented guarantee: while an export runs, the heap it allocates stays at most
//! `2 × max_buffered_bytes + 8 MiB` above what was live before it started. `max_buffered_bytes`
//! is a conservative accounting proxy reserved before every allocation that grows with the input
//! (decoder fetches, the decoded batch at an export's batch size, routing, open writers, closing
//! a part, the manifest page, the receipt and upload copies). The factor 2 covers what the proxy
//! does not see byte for byte (allocator capacity growth, Arrow's buffer padding and the
//! pipeline's transient copies of a decoded batch); the 8 MiB covers fixed state (writer and
//! schema structures, Parquet metadata, the plan, the task). Every scenario here runs in one
//! test function so no other test allocates concurrently.
mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use axon_object_commit::{
    CommitStore, ListedObject, MemoryCommitStore, PutIfAbsent, PutIfMatch, StoreFuture,
    StoredObject,
};
use axon_scan_leaf::export::export_fingerprint;
use axon_scan_leaf::{execute_scan_to_objects, ExportOptions, ManualClock};
use axon_scan_task::v3::*;
use axon_scan_task::*;
use bytes::Bytes;
use common::*;

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grow(n: usize) {
    let live = LIVE.fetch_add(n, Ordering::SeqCst) + n;
    PEAK.fetch_max(live, Ordering::SeqCst);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            grow(layout.size());
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            grow(layout.size());
        }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(ptr, layout, new_size) };
        if !p.is_null() {
            // The old and new blocks may coexist during a move: count the larger transiently.
            grow(new_size);
            LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The heap `f` allocated above what was live when it started, at its peak.
fn high_water<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let base = LIVE.load(Ordering::SeqCst);
    PEAK.store(base, Ordering::SeqCst);
    let r = f();
    let peak = PEAK.load(Ordering::SeqCst);
    (r, peak.saturating_sub(base) as u64)
}

/// A commit store that keeps documents but drops part bodies (they are uploads, not memory the
/// task holds once written), so the measurement is the task's own heap.
struct DropParts(MemoryCommitStore);

impl CommitStore for DropParts {
    fn put_if_absent<'a>(&'a self, key: &'a str, bytes: Bytes) -> StoreFuture<'a, PutIfAbsent> {
        if key.ends_with(".parquet") {
            drop(bytes);
            return Box::pin(async { Ok(PutIfAbsent::Created) });
        }
        self.0.put_if_absent(key, bytes)
    }
    fn get<'a>(&'a self, key: &'a str, max: u64) -> StoreFuture<'a, Option<StoredObject>> {
        self.0.get(key, max)
    }
    fn put_if_match<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        etag: &'a axon_object_commit::ETag,
    ) -> StoreFuture<'a, PutIfMatch> {
        self.0.put_if_match(key, bytes, etag)
    }
    fn delete<'a>(&'a self, key: &'a str) -> StoreFuture<'a, ()> {
        self.0.delete(key)
    }
    fn list<'a>(&'a self, prefix: &'a str) -> StoreFuture<'a, Vec<ListedObject>> {
        self.0.list(prefix)
    }
    fn backend(&self) -> String {
        "drop-parts".into()
    }
}

/// Deterministic incompressible text of `len` bytes.
fn noise(len: usize, state: &mut u64) -> String {
    (0..len)
        .map(|_| {
            *state ^= *state << 13;
            *state ^= *state >> 7;
            *state ^= *state << 17;
            char::from(b'!' + (*state % 90) as u8)
        })
        .collect()
}

/// The tables the scenarios export.
enum Table {
    /// `id` and an incompressible `payload` of variable width up to `width`.
    Payload { rows: usize, width: usize },
    /// `id`, and a Delta partition column `p` whose (literal) value is `value` bytes: absent
    /// from the file, rebuilt once per row.
    Literal { rows: usize, value: usize },
    /// `id`, and `v`: one `value`-byte string on every row, dictionary-encoded in the file.
    Dictionary { rows: usize, value: usize },
    /// `id` and `columns` boolean columns.
    Booleans { rows: usize, columns: usize },
    /// `id` and a struct `s` written with one field and read with `added` more (nullable longs
    /// added after the file was written).
    Evolved { rows: usize, added: usize },
    /// `id` and a list `l` of `per_list` one-field structs a row, read with `added` more fields
    /// added to the element struct.
    ListEvolved {
        rows: usize,
        per_list: usize,
        added: usize,
    },
    /// `id`, and a list of strings `l`: row 0 holds `refs` references to one `value`-byte string,
    /// then `tail` rows hold one distinct `tail_len`-byte string each, overflowing a
    /// `dictionary`-byte dictionary page (dictionary pages, then plain pages).
    ListFallback {
        refs: usize,
        value: usize,
        tail: usize,
        tail_len: usize,
        dictionary: usize,
    },
    /// `id`, and `v`: `values` distinct, highly compressible `value_len`-byte strings in one
    /// dictionary page of up to `dictionary` bytes, then a plain page.
    BigDictionary {
        values: usize,
        value_len: usize,
        dictionary: usize,
    },
    /// `id`, and `v`: `refs` rows of one `value`-byte string, then `tail` distinct `tail_len`-byte
    /// strings that overflow a `dictionary`-byte dictionary page, so the column chunk falls back
    /// from dictionary to plain pages.
    Fallback {
        refs: usize,
        value: usize,
        tail: usize,
        tail_len: usize,
        dictionary: usize,
    },
}

/// Writes `table` as a one-file Delta table; returns its directory and projection.
fn write(name: &str, table: &Table) -> (std::path::PathBuf, Vec<String>) {
    use arrow_array::{ArrayRef, BooleanArray, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    let dir = scratch_dir(name);
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    if let Table::Evolved { rows, added } = table {
        return (
            evolved_table(name, *rows, *added),
            vec!["id".into(), "s".into()],
        );
    }
    if let Table::ListEvolved {
        rows,
        per_list,
        added,
    } = table
    {
        return (
            list_evolved_table(name, *rows, *per_list, *added),
            vec!["id".into(), "l".into()],
        );
    }
    let rows = match table {
        Table::Payload { rows, .. }
        | Table::Literal { rows, .. }
        | Table::Dictionary { rows, .. }
        | Table::Booleans { rows, .. }
        | Table::Evolved { rows, .. }
        | Table::ListEvolved { rows, .. } => *rows,
        Table::Fallback { refs, tail, .. } => refs + tail,
        Table::ListFallback { tail, .. } => tail + 1,
        Table::BigDictionary { values, .. } => values + 16,
    };
    let mut fields = vec![Field::new("id", DataType::Int64, true)];
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))];
    let mut delta = vec![serde_json::json!(
        {"name": "id", "type": "long", "nullable": true, "metadata": {}})];
    let mut partition_values = serde_json::json!({});
    let mut partition_columns: Vec<&str> = Vec::new();
    let mut projection = vec!["id".to_string()];
    let mut props = parquet::file::properties::WriterProperties::builder()
        .set_compression(parquet::basic::Compression::SNAPPY)
        .set_max_row_group_row_count(Some(256));
    match table {
        Table::Payload { width, .. } => {
            let payload: Vec<String> = (0..rows)
                .map(|i| noise((i * 7_919) % (*width).max(1), &mut state))
                .collect();
            fields.push(Field::new("payload", DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from(payload)));
            delta.push(serde_json::json!(
                {"name": "payload", "type": "string", "nullable": true, "metadata": {}}));
            projection.push("payload".into());
        }
        Table::Literal { value, .. } => {
            delta.push(serde_json::json!(
                {"name": "p", "type": "string", "nullable": true, "metadata": {}}));
            partition_values = serde_json::json!({ "p": noise(*value, &mut state) });
            partition_columns.push("p");
            projection.push("p".into());
            props = props.set_max_row_group_row_count(Some(rows.max(1)));
        }
        Table::Dictionary { value, .. } => {
            let v = "ab".repeat(value / 2);
            fields.push(Field::new("v", DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from_iter_values(
                std::iter::repeat_n(v.as_str(), rows),
            )));
            delta.push(serde_json::json!(
                {"name": "v", "type": "string", "nullable": true, "metadata": {}}));
            projection.push("v".into());
            props = props
                .set_max_row_group_row_count(Some(rows.max(1)))
                .set_dictionary_page_size_limit(8 << 20);
        }
        Table::Booleans { columns: n, .. } => {
            for c in 0..*n {
                let name = format!("b{c}");
                fields.push(Field::new(&name, DataType::Boolean, true));
                columns.push(Arc::new(BooleanArray::from_iter(
                    (0..rows).map(|i| Some((i + c) % 3 == 0)),
                )));
                delta.push(serde_json::json!(
                    {"name": name, "type": "boolean", "nullable": true, "metadata": {}}));
                projection.push(name);
            }
            props = props.set_max_row_group_row_count(Some(rows.max(1)));
        }
        Table::Fallback {
            refs,
            value,
            tail,
            tail_len,
            dictionary,
        } => {
            let v = "ab".repeat(value / 2);
            let values: Vec<String> = std::iter::repeat_n(v, *refs)
                .chain((0..*tail).map(|_| noise(*tail_len, &mut state)))
                .collect();
            fields.push(Field::new("v", DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from(values)));
            delta.push(serde_json::json!(
                {"name": "v", "type": "string", "nullable": true, "metadata": {}}));
            projection.push("v".into());
            props = props
                .set_max_row_group_row_count(Some(rows.max(1)))
                .set_dictionary_page_size_limit(*dictionary);
        }
        Table::ListFallback {
            refs,
            value,
            tail,
            tail_len,
            dictionary,
        } => {
            use arrow_array::builder::{ListBuilder, StringBuilder};
            let v = "ab".repeat(value / 2);
            let mut list = ListBuilder::new(StringBuilder::new());
            for _ in 0..*refs {
                list.values().append_value(&v);
            }
            list.append(true);
            for _ in 0..*tail {
                list.values().append_value(noise(*tail_len, &mut state));
                list.append(true);
            }
            fields.push(Field::new(
                "l",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                true,
            ));
            columns.push(Arc::new(list.finish()));
            delta.push(serde_json::json!({"name": "l", "type": {"type": "array",
                "elementType": "string", "containsNull": true}, "nullable": true,
                "metadata": {}}));
            projection.push("l".into());
            props = props
                .set_max_row_group_row_count(Some(rows))
                .set_write_batch_size(64)
                .set_dictionary_page_size_limit(*dictionary);
        }
        Table::BigDictionary {
            values,
            value_len,
            dictionary,
        } => {
            // Distinct but compressible: one long run each, then a distinct suffix; then a few
            // more that overflow the dictionary page, so the rest are plain.
            let v: Vec<String> = (0..values + 16)
                .map(|i| format!("{}{i:08}", "a".repeat(value_len - 8)))
                .collect();
            fields.push(Field::new("v", DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from(v)));
            delta.push(serde_json::json!(
                {"name": "v", "type": "string", "nullable": true, "metadata": {}}));
            projection.push("v".into());
            props = props
                .set_max_row_group_row_count(Some(rows))
                .set_write_batch_size(8)
                .set_dictionary_page_size_limit(*dictionary);
        }
        Table::Evolved { .. } | Table::ListEvolved { .. } => unreachable!("written above"),
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = arrow_array::RecordBatch::try_new(schema.clone(), columns).unwrap();
    let file = dir.join("part-0.parquet");
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&file).unwrap(),
        schema,
        Some(props.build()),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let add = serde_json::json!({
        "path": "part-0.parquet", "partitionValues": partition_values,
        "size": std::fs::metadata(&file).unwrap().len(), "modificationTime": 0, "dataChange": true,
        "stats": serde_json::json!({"numRecords": rows}).to_string()});
    let delta_schema = serde_json::json!({"type": "struct", "fields": delta});
    write_partitioned_log(&dir, &delta_schema, &partition_columns, &[add]);
    if let Table::Fallback { .. } | Table::ListFallback { .. } | Table::BigDictionary { .. } = table
    {
        // The column chunk really holds dictionary-encoded and plain data pages.
        let encodings = data_page_encodings(&file, 1);
        assert!(
            encodings.contains(&parquet::basic::Encoding::RLE_DICTIONARY)
                && encodings.contains(&parquet::basic::Encoding::PLAIN),
            "{encodings:?}"
        );
    }
    (dir, projection)
}

/// The encodings of column `column`'s data pages in row group 0.
fn data_page_encodings(
    file: &std::path::Path,
    column: usize,
) -> std::collections::BTreeSet<parquet::basic::Encoding> {
    use parquet::column::page::Page;
    use parquet::file::reader::FileReader;
    let reader = parquet::file::serialized_reader::SerializedFileReader::new(
        std::fs::File::open(file).unwrap(),
    )
    .unwrap();
    let group = reader.get_row_group(0).unwrap();
    group
        .get_column_page_reader(column)
        .unwrap()
        .filter_map(|page| match page.unwrap() {
            Page::DataPage { encoding, .. } | Page::DataPageV2 { encoding, .. } => Some(encoding),
            Page::DictionaryPage { .. } => None,
        })
        .collect()
}

/// What a scenario must end with.
enum Expect {
    Ok,
    /// `LimitExceeded` with this in its message.
    Limit(&'static str),
}

struct Case {
    name: &'static str,
    table: Table,
    budget: u64,
    target: u64,
    partitioning: PartitioningSpecV3,
    long_keys: bool,
    expect: Expect,
}

fn run(case: &Case) -> (TaskResultV3, axon_scan_leaf::ExportMetrics, u64) {
    let (dir, projection) = write(case.name, &case.table);
    let projection: Vec<&str> = projection.iter().map(String::as_str).collect();
    let (task, _) = table_task(&dir, &projection);
    let io = memory_reader(&dir);
    let store = DropParts(MemoryCommitStore::new(Arc::new(
        axon_object_commit::ManualClock::new(1),
    )));
    let id = |prefix: &str| {
        if case.long_keys {
            format!("{prefix}{}", "k".repeat(128 - prefix.len()))
        } else {
            prefix.to_string()
        }
    };
    let execution = id("e");
    let root = if case.long_keys {
        format!("s3://exports/{}/{}/", "r".repeat(200), "s".repeat(200))
    } else {
        "s3://exports/out/".into()
    };
    let scan = ScanTaskV2 {
        contract_version: CONTRACT_VERSION_V2,
        query_id: execution.clone(),
        task_id: id("t"),
        attempt: 1,
        table: task.table.clone(),
        physical_schema: task.physical_schema.clone(),
        logical_schema: task.logical_schema.clone(),
        physical_predicate: None,
        files: task.files.clone(),
        projection: task.projection.clone(),
        residual_filter: None,
        aggregate: None,
        output_partitioning: None,
        limits: TaskLimitsV2 {
            max_buffered_bytes: case.budget,
            max_groups: 1,
            max_output_bytes: 1,
            deadline_ms: 600_000,
            max_distinct_values: 1,
        },
    };
    let mut sink = SinkSpecV3 {
        output: OutputKindV3::ParquetExport,
        output_root: root,
        partitioning: case.partitioning.clone(),
        schema_fingerprint: String::new(),
        part_target_bytes: case.target,
        limits: SinkLimitsV3 {
            max_parts: 1_000_000,
            max_open_partitions: 64,
            max_bytes: 1 << 40,
        },
    };
    sink.schema_fingerprint = export_fingerprint(&scan, &sink).unwrap();
    let envelope = TaskEnvelopeV3 {
        contract_version: CONTRACT_VERSION_V3,
        identity: TaskIdentityV3 {
            execution_id: execution,
            plan_digest: "a".repeat(64),
            stage_id: id("s"),
            task_id: id("t"),
            fence: 1,
            invocation_id: id("i"),
        },
        deadline_at_ms: u64::MAX / 2,
        task: TaskKindV3::ScanToObjects {
            scan: Box::new(scan),
            sink,
        },
    };
    envelope.validate().unwrap();
    let authorized = OutputRootV3::parse("s3://exports/").unwrap();
    let (outcome, peak) = high_water(|| {
        futures::executor::block_on(execute_scan_to_objects(
            &envelope,
            &io,
            &store,
            &authorized,
            &ManualClock::new(1),
            ExportOptions::default(),
        ))
        .unwrap()
    });
    (outcome.result, outcome.metrics, peak)
}

#[test]
fn measured_heap_stays_within_twice_the_budget_plus_8_mib() {
    // Exercise an inline aggregate in the same isolated counting allocator.
    // Expanding one batch eagerly would allocate 32 MiB for values alone.
    let (dir, _) = write(
        "mem-inline-count",
        &Table::Dictionary {
            rows: 8192,
            value: 4096,
        },
    );
    let (mut task, _) = table_task(&dir, &["v"]);
    task.aggregate = Some(agg(&[], &[(AggFuncV1::Count, Some("v"))]));
    task.limits.max_buffered_bytes = 1 << 20;
    let io = memory_reader(&dir);
    let (result, peak) = high_water(|| common::run(&task, &io));
    let LeafPayloadV1::PartialAggregates { groups } = ok(&result) else {
        panic!("expected inline count")
    };
    assert_eq!(groups[0].states, [AggStateV1::Count(8192)]);
    eprintln!("inline dictionary count: heap high-water {peak} bytes");
    assert!(peak <= 2 * task.limits.max_buffered_bytes + (8 << 20));
    assert!(result.metrics.peak_buffered_bytes <= task.limits.max_buffered_bytes);

    let hash = |n| PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Hash {
            hash: KeyHashV2::AxonKeyHashV1,
            columns: vec!["id".into()],
            num_partitions: n,
        },
    };
    let by_id = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["id".into()],
        },
    };
    let cases = [
        // A wide projection (rows up to 8 KiB) under a small target and budget.
        Case {
            name: "mem-wide",
            table: Table::Payload {
                rows: 12_000,
                width: 8_192,
            },
            budget: 4 << 20,
            target: 128 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Ok,
        },
        // Many hash partitions, variable widths.
        Case {
            name: "mem-hash",
            table: Table::Payload {
                rows: 12_000,
                width: 4_096,
            },
            budget: 8 << 20,
            target: 256 << 10,
            partitioning: hash(64),
            long_keys: false,
            expect: Expect::Ok,
        },
        // Thousands of tiny parts (three manifest pages) with the longest legal keys.
        Case {
            name: "mem-keys",
            table: Table::Payload {
                rows: 3_000,
                width: 16,
            },
            budget: 4 << 20,
            target: 64 << 10,
            partitioning: by_id,
            long_keys: true,
            expect: Expect::Ok,
        },
        // A 4 KiB partition value (a literal, absent from the file) on 20,000 rows: 8,192 rows
        // of it would be 32 MiB at once.
        Case {
            name: "mem-literal",
            table: Table::Literal {
                rows: 20_000,
                value: 4 << 10,
            },
            budget: 4 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Ok,
        },
        // A 1.5 MiB literal under a 1 MiB budget: refused before one row of it is rebuilt.
        Case {
            name: "mem-literal-limit",
            table: Table::Literal {
                rows: 8,
                value: 3 << 19,
            },
            budget: 1 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Limit("reconstructing"),
        },
        // One dictionary-encoded 4 KiB string on 10,000 rows: a few KiB of pages that a plain
        // decode of 8,192 rows would expand to 32 MiB.
        Case {
            name: "mem-dictionary",
            table: Table::Dictionary {
                rows: 10_000,
                value: 4 << 10,
            },
            budget: 4 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Ok,
        },
        // A dictionary-encoded 1.5 MiB string under a 1 MiB budget: refused before expansion.
        Case {
            name: "mem-dictionary-limit",
            table: Table::Dictionary {
                rows: 8,
                value: 3 << 19,
            },
            budget: 1 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Limit("reconstructing"),
        },
        // 512 nullable longs added to a struct after 8,192 rows were written (32 MiB of nulls at
        // once). At 4 MiB one open writer of its 514 leaf columns (2.3 MiB of column-writer
        // state) exceeds the writers' share: refused before any row is read.
        Case {
            name: "mem-evolved-4mib",
            table: Table::Evolved {
                rows: 8_192,
                added: 512,
            },
            budget: 4 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Limit("column-writer state"),
        },
        // At 16 MiB it is rebuilt in admitted ranges.
        Case {
            name: "mem-evolved",
            table: Table::Evolved {
                rows: 8_192,
                added: 512,
            },
            budget: 16 << 20,
            target: 1 << 20,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Ok,
        },
        // 6,000 references to one 4 KiB dictionary string, then a plain page: one batch over
        // the boundary would expand 24 MiB inside the Parquet reader.
        Case {
            name: "mem-fallback",
            table: Table::Fallback {
                refs: 6_000,
                value: 4 << 10,
                tail: 200,
                tail_len: 1 << 10,
                dictionary: 64 << 10,
            },
            budget: 4 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Ok,
        },
        // A 1.5 MiB dictionary string that may fall back, under 1 MiB: refused before its
        // dictionary page is even decompressed (its declared size does not fit).
        Case {
            name: "mem-fallback-limit",
            table: Table::Fallback {
                refs: 8,
                value: 3 << 19,
                tail: 600,
                tail_len: 4 << 10,
                dictionary: 2 << 20,
            },
            budget: 1 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Limit("decompressing"),
        },
        // 1,024 lists of 32 structs that gained 128 nullable longs: each admitted range (a slice
        // whose child array is the whole batch's) rebuilds only its visible elements.
        Case {
            name: "mem-list-evolved",
            table: Table::ListEvolved {
                rows: 1_024,
                per_list: 32,
                added: 128,
            },
            budget: 4 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Ok,
        },
        // One list row with 6,000 refs to a 4 KiB dictionary string, then 400 one-string rows
        // that overflow the dictionary onto plain pages. A batch spanning both would expand the
        // big row inside the reader (24 MiB); a repeated leaf is bounded by its whole chunk
        // (6,400 values x 4 KiB), over a 4 MiB budget: refused before decoding.
        Case {
            name: "mem-list-fallback",
            table: Table::ListFallback {
                refs: 6_000,
                value: 4 << 10,
                tail: 400,
                tail_len: 1 << 10,
                dictionary: 64 << 10,
            },
            budget: 4 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Limit("for one row"),
        },
        // A dictionary page of ~13 MiB that compresses to a small stored range, under 2 MiB:
        // refused from its declared size before it is decompressed.
        Case {
            name: "mem-big-dictionary",
            table: Table::BigDictionary {
                values: 200,
                value_len: 64 << 10,
                dictionary: 13 << 20,
            },
            budget: 2 << 20,
            target: 256 << 10,
            partitioning: PartitioningSpecV3::single(),
            long_keys: false,
            expect: Expect::Limit("decompressing"),
        },
        // 256 hash partitions of a wide projection (128 booleans): per-array allocations of
        // every group at once would scale with partitions x columns.
        Case {
            name: "mem-booleans",
            table: Table::Booleans {
                rows: 4_000,
                columns: 128,
            },
            budget: 4 << 20,
            target: 64 << 10,
            partitioning: hash(256),
            long_keys: false,
            expect: Expect::Ok,
        },
    ];
    // `AXON_MEM_CASE=<name>` runs one scenario (regression checks).
    let only = std::env::var("AXON_MEM_CASE").ok();
    for case in &cases {
        if only.as_deref().is_some_and(|only| only != case.name) {
            continue;
        }
        let (result, metrics, peak) = run(case);
        if case.name == "mem-literal-limit" {
            // Refusal must precede cloning the 1.5 MiB partition value into
            // a Delta expression or scan plan. Check heap as well as counters.
            assert!(
                peak < case.budget,
                "oversized partition allocated {peak} bytes"
            );
            assert_eq!(metrics.parts, 0);
            assert_eq!(metrics.scan.as_ref().map_or(0, |s| s.bytes_fetched), 0);
        }
        let bound = 2 * case.budget + (8 << 20);
        let accounted = metrics.scan.as_ref().map_or(0, |s| s.peak_buffered_bytes);
        eprintln!(
            "{}: heap high-water {peak} bytes (bound {bound}), accounted peak {accounted} \
             (budget {}), parts {}, max part {}",
            case.name, case.budget, metrics.parts, metrics.encoder.max_part_bytes
        );
        match (&case.expect, &result.outcome) {
            (Expect::Ok, Ok(_)) => {}
            (Expect::Limit(what), Err(e))
                if e.kind == axon_scan_task::LeafErrorKindV1::LimitExceeded
                    && e.message.contains(what) => {}
            (_, outcome) => panic!("{}: {outcome:?}", case.name),
        }
        assert!(accounted <= case.budget, "{}", case.name);
        assert!(peak <= bound, "{}: heap {peak} > {bound}", case.name);
    }

    // Column partitioning refuses partition values over the manifest's 1,024-byte limit before
    // cloning them: routing a 4 MiB value allocates almost nothing.
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits};
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("p", DataType::Utf8, true),
    ]));
    let big = "x".repeat(4 << 20);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec![big.as_str()])),
        ],
    )
    .unwrap();
    let partitioning = PartitioningSpecV3 {
        version: PARTITIONING_VERSION_V3,
        scheme: PartitionSchemeV3::Columns {
            columns: vec!["p".into()],
        },
    };
    let mut encoder = Encoder::new(
        &schema,
        &partitioning,
        &"f".repeat(64),
        EncoderLimits {
            task_limit: 64 << 20,
            budget: 32 << 20,
            part_target: 1 << 20,
            max_part_bytes: 2 << 20,
            max_open_partitions: 4,
            max_parts: 16,
            max_bytes: 1 << 30,
        },
    )
    .unwrap();
    let (routed, peak) = high_water(|| encoder.route(&batch, 0).map(|_| ()));
    let error = routed.unwrap_err();
    eprintln!("route-partition-values: heap high-water {peak} bytes for a 4 MiB value");
    assert!(error.to_string().contains("1024 bytes"), "{error}");
    assert!(peak < 64 << 10, "routing allocated {peak} bytes");
    // 600 quotes: 600 bytes that JSON escapes to 1,200. Counted escaped from the borrowed
    // value, so refused before the 600-byte value is cloned (or encoded as a key).
    let quotes = "\"".repeat(600);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec![quotes.as_str()])),
        ],
    )
    .unwrap();
    let (routed, peak) = high_water(|| encoder.route(&batch, 0).map(|_| ()));
    let error = routed.unwrap_err();
    eprintln!("route-escaped-partition-values: heap high-water {peak} bytes for 600 quotes");
    assert!(error.to_string().contains("1024 bytes"), "{error}");
    assert!(peak < 600, "routing allocated {peak} bytes");

    split_children_are_handed_out_one_at_a_time();
}

/// A footer-dominated part (narrow rows, a large embedded schema, a ceiling just above a
/// one-row file) splits into many children: each is encoded only once the previous one was
/// handed out, so they are never all held at once.
fn split_children_are_handed_out_one_at_a_time() {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits};
    let columns = 40;
    let rows = 800;
    // Long names make the footer (two embedded schemas, the Parquet schema, column paths) large.
    let schema = Arc::new(Schema::new(
        (0..columns)
            .map(|c| {
                Field::new(
                    format!("c{c:02}{}", "n".repeat(1_000)),
                    DataType::Utf8,
                    true,
                )
            })
            .collect::<Vec<_>>(),
    ));
    let mut state = 7u64;
    let batch = RecordBatch::try_new(
        schema.clone(),
        (0..columns)
            .map(|_| {
                Arc::new(StringArray::from(
                    (0..rows).map(|_| noise(1, &mut state)).collect::<Vec<_>>(),
                )) as ArrayRef
            })
            .collect(),
    )
    .unwrap();
    let _ = Int64Array::from(vec![0]);
    let single = PartitioningSpecV3::single();
    let fingerprint = axon_scan_leaf::export::schema_fingerprint(schema.fields(), &[]).unwrap();
    let limits = |task_limit: u64, ceiling: u64| EncoderLimits {
        task_limit,
        budget: task_limit / 2,
        part_target: ceiling / 2,
        max_part_bytes: ceiling,
        max_open_partitions: 4,
        max_parts: 1_000_000,
        max_bytes: 1 << 40,
    };
    // Every part, written (dropped) as soon as it is handed out; returns (parts, rows, largest).
    let drain = |encoder: &mut Encoder, batch: &RecordBatch| -> (u64, u64, u64) {
        let (mut parts, mut rows, mut largest) = (0, 0, 0);
        let mut take = |part: axon_scan_leaf::export::encoder::ReadyPart| {
            parts += 1;
            rows += part.rows;
            largest = largest.max(part.bytes.len() as u64);
        };
        let mut routed = encoder.route(batch, 0).unwrap();
        while let Some((p, piece)) = routed.next(encoder, routed.held()).unwrap() {
            for fitted in encoder.fit(piece) {
                while let Some(part) = encoder.make_room(p, &fitted, 0).unwrap() {
                    take(part);
                }
                if let Some(part) = encoder.write(p, &fitted, 0).unwrap() {
                    take(part);
                }
            }
        }
        while let Some(part) = encoder.close_next(0).unwrap() {
            take(part);
        }
        (parts, rows, largest)
    };
    let one_row = {
        let mut e =
            Encoder::new(&schema, &single, &fingerprint, limits(256 << 20, 64 << 20)).unwrap();
        drain(&mut e, &batch.slice(0, 1)).2
    };
    let ceiling = one_row + 256;
    let task_limit = 4 << 20;
    let mut encoder =
        Encoder::new(&schema, &single, &fingerprint, limits(task_limit, ceiling)).unwrap();
    let ((parts, written, largest), peak) = high_water(|| drain(&mut encoder, &batch));
    let bound = 2 * task_limit + (8 << 20);
    let stats = encoder.stats();
    eprintln!(
        "split-children: heap high-water {peak} bytes (bound {bound}), {parts} parts of a \
         {one_row}-byte one-row file, {} splits, accounted peak {}",
        stats.split_parts, stats.peak_task_bytes
    );
    assert!(stats.split_parts >= 1);
    assert!(parts >= 100, "{parts}");
    assert_eq!(written, rows as u64);
    assert!(largest <= ceiling);
    assert!(stats.peak_task_bytes <= task_limit);
    assert!(peak <= bound, "split: heap {peak} > {bound}");
}
