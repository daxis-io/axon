//! Allocation bounds of the row exchange codec and routing, measured with a counting global
//! allocator (one test function, so nothing else allocates concurrently):
//!
//! - J4: a compressed part whose body would expand to 64 MiB is refused from its message header,
//!   before anything is decompressed.
//! - J6: routing a row whose string key is 1 MiB hashes the borrowed value: nothing near the
//!   key's size is allocated.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use axon_scan_leaf::export::encoder::{Encoder, EncoderLimits, PartFormat};
use axon_scan_leaf::export::row_exchange::{decode_part, exchange_schema};
use axon_scan_task::v3::*;
use axon_scan_task::{KeyHashV2, LeafErrorKindV1};
use bytes::Bytes;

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
            grow(new_size);
            LIVE.fetch_sub(layout.size(), Ordering::SeqCst);
        }
        p
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn high_water<R>(f: impl FnOnce() -> R) -> (R, u64) {
    let base = LIVE.load(Ordering::SeqCst);
    PEAK.store(base, Ordering::SeqCst);
    let r = f();
    let peak = PEAK.load(Ordering::SeqCst);
    (r, peak.saturating_sub(base) as u64)
}

/// `k bigint, s string`, keyed on `s`, 4 partitions.
fn spec() -> RowExchangeSpecV3 {
    let field = |name: &str, data_type| RowFieldV3 {
        name: name.into(),
        nullable: true,
        data_type,
    };
    RowExchangeSpecV3 {
        fields: vec![field("k", RowTypeV3::Int64), field("s", RowTypeV3::Utf8)],
        key_columns: vec!["s".into()],
        routing: RowRoutingV3 {
            version: ROW_ROUTING_VERSION_V1,
            hash: KeyHashV2::AxonKeyHashV1,
            key_types: vec![JoinKeyTypeV3::Utf8],
            num_partitions: 4,
        },
    }
}

fn batch(text: String) -> RecordBatch {
    RecordBatch::try_new(
        exchange_schema(&spec()),
        vec![
            Arc::new(Int64Array::from(vec![1i64])),
            Arc::new(StringArray::from(vec![text])),
        ],
    )
    .unwrap()
}

#[test]
fn decoding_and_routing_allocate_within_their_bounds() {
    let spec = spec();
    // J4: a 64 MiB string compresses to a small LZ4 body.
    let big = batch("a".repeat(64 << 20));
    let partition =
        axon_scan_task::partition_of(&[axon_scan_task::ScalarV1::Utf8("a".repeat(64 << 20))], 4);
    let header = RowExchangeHeaderV1::new(&spec, partition).to_json();
    let schema = arrow_schema::Schema::new_with_metadata(
        exchange_schema(&spec).fields().clone(),
        std::collections::HashMap::from([(ROW_EXCHANGE_HEADER_KEY.to_string(), header)]),
    );
    let options = arrow_ipc::writer::IpcWriteOptions::default()
        .try_with_compression(Some(arrow_ipc::CompressionType::LZ4_FRAME))
        .unwrap();
    let mut w = arrow_ipc::writer::StreamWriter::try_new_with_options(Vec::new(), &schema, options)
        .unwrap();
    w.write(&big).unwrap();
    w.finish().unwrap();
    let bomb = Bytes::from(w.into_inner().unwrap());
    drop(big);
    assert!(bomb.len() < 1 << 20, "{}", bomb.len());
    let (result, peak) = high_water(|| decode_part(&bomb, None));
    let error = result.expect_err("a compressed part is refused");
    eprintln!(
        "J4: a {}-byte compressed part (64 MiB expanded) refused with heap {peak}: {}",
        bomb.len(),
        error.message
    );
    assert_eq!(error.kind, LeafErrorKindV1::Corrupt);
    assert!(error.message.contains("compressed"), "{}", error.message);
    assert!(peak < 1 << 20, "nothing was decompressed: {peak}");

    // J6: routing one row with a 1 MiB string key copies nothing near the key's size.
    let row = batch("k".repeat(1 << 20));
    let limits = EncoderLimits {
        task_limit: 16 << 20,
        budget: 8 << 20,
        part_target: 4 << 20,
        max_part_bytes: 8 << 20,
        max_open_partitions: 4,
        max_parts: 100,
        max_bytes: 1 << 30,
    };
    let mut encoder = Encoder::with_format(
        &row.schema(),
        &spec.partitioning(),
        &spec.fingerprint(),
        limits,
        PartFormat::RowExchange(spec.clone()),
    )
    .unwrap();
    let (pieces, peak) = high_water(|| {
        let mut routed = encoder.route(&row, 0).unwrap();
        let mut pieces = Vec::new();
        while let Some((p, piece)) = routed.next(&mut encoder, routed.held()).unwrap() {
            pieces.push((p, piece.num_rows()));
        }
        pieces
    });
    eprintln!("J6: routing a 1 MiB key allocated {peak} bytes at peak: {pieces:?}");
    assert_eq!(pieces.len(), 1);
    assert!(peak < 64 << 10, "the key was copied: {peak}");
}
