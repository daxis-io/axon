//! Differential tests: the leaf's deletion-vector path ([`crate::dv`]: Axon's plan, read shape and
//! limits around kernel's bounded decoder) against kernel's engine read
//! (`DeletionVectorDescriptor::row_indexes` through the default engine's storage handler).
//!
//! Stored DVs are written by kernel's `StreamingDeletionVectorWriter`, many to one file so
//! offsets beyond the version byte are exercised (packed offsets), and read back by kernel as
//! `u` (relative, Z85 UUID) and `p` (absolute URL) descriptors. Inline (`i`) DVs use kernel's
//! own treemap serialization (`DeletionVector::serialize`) with the protocol's magic and Z85
//! text. Every set is also written run-optimized (`RoaringTreemap::optimize`: run containers,
//! which kernel's writer never produces itself), and independent byte fixtures — the Java
//! RoaringFormatSpec files and a hand-assembled portable bitmap — go through the same framing.
//!
//! Any difference between the two decoders fails the test: kernel is authoritative.
use std::sync::Arc;

use bytes::Bytes;
use delta_kernel::actions::deletion_vector::{DeletionVectorDescriptor, DeletionVectorStorageType};
use delta_kernel::actions::deletion_vector_writer::{
    DeletionVector, KernelDeletionVector, StreamingDeletionVectorWriter,
};
use delta_kernel::{Engine, KernelResult};
use delta_kernel_default_engine::storage::store_from_url;
use delta_kernel_default_engine::DefaultEngineBuilder;
use roaring::RoaringTreemap;

use axon_scan_task::location::TableRoot;
use axon_scan_task::{DeletionVectorDescriptorV1, DvStorageTypeV1};

use crate::dv::{self, DvPlan};

const MAGIC: u32 = 1_681_511_377;
/// Kernel test vector: "vBn[lx{q8@P<9BNH/isA" is 61d16c75-6994-46b7-a15b-8b538852e50e.
const UUID_Z85: &str = "vBn[lx{q8@P<9BNH/isA";
const UUID_FILE: &str = "deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin";

/// A DV whose serialized treemap bytes are given verbatim (kernel frames them: version byte,
/// size, magic, CRC).
struct RawDv {
    treemap: Vec<u8>,
    cardinality: u64,
}

impl DeletionVector for RawDv {
    type IndexIterator = std::vec::IntoIter<u64>;
    fn into_iter(self) -> Self::IndexIterator {
        unreachable!("serialize is overridden")
    }
    fn cardinality(&self) -> u64 {
        self.cardinality
    }
    fn serialize(self) -> KernelResult<Bytes> {
        Ok(Bytes::from(self.treemap))
    }
}

/// How a set's treemap bytes are produced.
#[derive(Debug, Clone, Copy)]
enum Encoding {
    /// Kernel's own `KernelDeletionVector` serialization (array and bitmap containers).
    Kernel,
    /// roaring's serialization after `optimize()`: run containers where they are smaller.
    RunOptimized,
}

fn treemap_bytes(positions: &[u64], encoding: Encoding) -> Vec<u8> {
    match encoding {
        Encoding::Kernel => {
            let mut dv = KernelDeletionVector::new();
            dv.add_deleted_row_indexes(positions);
            dv.serialize().unwrap().to_vec()
        }
        Encoding::RunOptimized => {
            let mut treemap: RoaringTreemap = positions.iter().copied().collect();
            treemap.optimize();
            let mut out = Vec::new();
            treemap.serialize_into(&mut out).unwrap();
            out
        }
    }
}

/// Position sets covering every container kind and bucket layout the format allows.
fn corpus() -> Vec<(&'static str, Vec<u64>)> {
    let runs: Vec<u64> = [100..2_000, 5_000..5_001, 65_530..70_000, 200_000..300_000]
        .into_iter()
        .flatten()
        .collect();
    vec![
        ("empty", vec![]),
        ("single-zero", vec![0]),
        (
            "sparse-array-two-containers",
            vec![3, 30, 31, 77, 99, 4_095, 65_535, 65_536],
        ),
        // 4,096 values is the largest array container; 4,097 makes it a bitmap.
        ("array-4096", (0..4_096).map(|i| i * 3).collect()),
        ("bitmap-4097", (0..4_097).map(|i| i * 2).collect()),
        ("bitmap-dense", (0..65_536).filter(|i| i % 7 != 0).collect()),
        ("full-container", (0..65_536).collect()),
        ("runs", runs),
        ("many-containers", (0..2_000_000).step_by(997).collect()),
        (
            "multiple-32-bit-buckets",
            vec![
                1,
                2,
                (1 << 32) + 5,
                (1 << 32) + 3 * 65_536,
                (3 << 32) + 70_000,
                (0x7FFF_FFFF << 32) + 1,
            ],
        ),
    ]
}

/// The default engine over `dir`, and `dir` as a table-root URL ending in `/`.
fn engine_and_root(dir: &std::path::Path) -> (Arc<dyn Engine>, String) {
    let root = delta_kernel::try_parse_uri(dir.to_str().unwrap()).unwrap();
    let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(&root).unwrap()).build());
    (engine, root.to_string())
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir =
        std::env::temp_dir().join(format!("axon-dv-kernel-diff-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir.canonicalize().unwrap()
}

fn kernel_rows(
    engine: &dyn Engine,
    root: &str,
    storage_type: DeletionVectorStorageType,
    path_or_inline: &str,
    offset: Option<i32>,
    size: i32,
    cardinality: i64,
) -> Vec<u64> {
    let root = delta_kernel::try_parse_uri(root).unwrap();
    DeletionVectorDescriptor::try_new(storage_type, path_or_inline, offset, size, cardinality)
        .unwrap()
        .row_indexes(engine.storage_handler(), &root)
        .unwrap()
}

/// The tightest limits a leaf could apply: exact cardinality, rows just past the last position.
/// Kernel's engine read applies none, so equal results also show the limits reject nothing valid.
fn axon_bounds(positions: &[u64]) -> delta_kernel::actions::deletion_vector::DvDecodeLimits {
    let rows = positions.iter().max().map_or(0, |m| m + 1);
    dv::limits(u64::MAX, 4 * positions.len() as u64, rows)
}

/// The leaf's plan of a descriptor (validated by kernel's `try_new`, located by the contract).
fn leaf_plan(root: &str, descriptor: DeletionVectorDescriptorV1) -> DvPlan {
    dv::plan(&descriptor, &TableRoot::parse(root).unwrap(), u64::MAX).unwrap()
}

/// The leaf's stored decode: the header and frame at the plan's ranges of `file`.
fn decode_stored(
    root: &str,
    file: &[u8],
    descriptor: DeletionVectorDescriptorV1,
    positions: &[u64],
) -> crate::error::Result<RoaringTreemap> {
    let plan = leaf_plan(root, descriptor);
    let (header, frame) = match &plan.read {
        dv::DvRead::Stored { header, frame, .. } => (header.clone(), frame.clone()),
        other => panic!("{other:?}"),
    };
    let slice = |r: std::ops::Range<u64>| &file[r.start as usize..r.end as usize];
    dv::decode_stored(
        &plan,
        slice(header),
        slice(frame),
        &axon_bounds(positions),
        "dv",
        &mut || Ok(()),
    )
}

/// Kernel writes every set (both encodings, and the independent fixtures) into one DV file;
/// kernel and Axon decode each from its offset; the results must be identical.
#[test]
fn stored_deletion_vectors_decode_like_kernel() {
    let dir = scratch("stored");
    let (engine, root) = engine_and_root(&dir);
    let mut cases: Vec<(String, Vec<u64>, RawDv)> = Vec::new();
    let mut run_cookies = 0;
    for (name, positions) in corpus() {
        for encoding in [Encoding::Kernel, Encoding::RunOptimized] {
            let treemap = treemap_bytes(&positions, encoding);
            // First bucket's cookie (after the u64 count and u32 key): 12347 means runs.
            let runs =
                treemap.len() >= 16 && u16::from_le_bytes([treemap[12], treemap[13]]) == 12_347;
            assert!(
                !runs || matches!(encoding, Encoding::RunOptimized),
                "{name}"
            );
            run_cookies += usize::from(runs);
            let raw = RawDv {
                treemap,
                cardinality: positions.len() as u64,
            };
            cases.push((format!("{name}/{encoding:?}"), positions.clone(), raw));
        }
    }
    assert!(run_cookies >= 2, "run containers exercised: {run_cookies}");
    for (name, positions, treemap) in independent_fixtures() {
        let raw = RawDv {
            treemap,
            cardinality: positions.len() as u64,
        };
        cases.push((name, positions, raw));
    }

    let mut file = Vec::new();
    let mut writer = StreamingDeletionVectorWriter::new(&mut file);
    let mut written = Vec::new();
    for (name, positions, raw) in cases {
        written.push((name, positions, writer.write_deletion_vector(raw).unwrap()));
    }
    writer.finalize().unwrap();
    std::fs::write(dir.join(UUID_FILE), &file).unwrap();
    let absolute = format!("{root}{UUID_FILE}");
    assert!(written.iter().filter(|w| w.2.offset > 1).count() > 20);

    for (name, positions, w) in written {
        let offset = w.offset as usize;
        assert_eq!(file[0], 1, "version byte");
        let descriptor = DeletionVectorDescriptorV1 {
            storage_type: DvStorageTypeV1::Uuid,
            path_or_inline_dv: UUID_Z85.into(),
            offset: Some(w.offset),
            size_in_bytes: w.size_in_bytes,
            cardinality: w.cardinality,
        };
        let axon: Vec<u64> = decode_stored(&root, &file, descriptor, &positions)
            .unwrap_or_else(|e| panic!("{name}: the leaf refused a kernel-written DV: {e:?}"))
            .into_iter()
            .collect();
        for (storage_type, path) in [
            (DeletionVectorStorageType::PersistedRelative, UUID_Z85),
            (
                DeletionVectorStorageType::PersistedAbsolute,
                absolute.as_str(),
            ),
        ] {
            let kernel = kernel_rows(
                engine.as_ref(),
                &root,
                storage_type,
                path,
                Some(w.offset),
                w.size_in_bytes,
                w.cardinality,
            );
            assert_eq!(axon, kernel, "{name} ({storage_type:?}, offset {offset})");
        }
        assert_eq!(
            axon, positions,
            "{name}: both decoders agree with the written set"
        );
    }
}

/// Inline vectors: kernel's treemap bytes behind the magic, as padded Z85 text.
#[test]
fn inline_deletion_vectors_decode_like_kernel() {
    let dir = scratch("inline");
    let (engine, root) = engine_and_root(&dir);
    let mut cases: Vec<(String, Vec<u64>, Vec<u8>)> = Vec::new();
    for (name, positions) in corpus() {
        for encoding in [Encoding::Kernel, Encoding::RunOptimized] {
            let treemap = treemap_bytes(&positions, encoding);
            cases.push((format!("{name}/{encoding:?}"), positions.clone(), treemap));
        }
    }
    cases.extend(independent_fixtures());
    for (name, positions, treemap) in cases {
        let mut payload = MAGIC.to_le_bytes().to_vec();
        payload.extend_from_slice(&treemap);
        let size = payload.len() as u32;
        let text = z85_encode_padded(&payload);
        let plan = leaf_plan(
            &root,
            DeletionVectorDescriptorV1 {
                storage_type: DvStorageTypeV1::Inline,
                path_or_inline_dv: text.clone(),
                offset: None,
                size_in_bytes: size as i32,
                cardinality: positions.len() as i64,
            },
        );
        let axon: Vec<u64> =
            dv::decode_inline(&plan, &axon_bounds(&positions), "dv", &mut || Ok(()))
                .unwrap_or_else(|e| panic!("{name}: {e:?}"))
                .into_iter()
                .collect();
        let kernel = kernel_rows(
            engine.as_ref(),
            &root,
            DeletionVectorStorageType::Inline,
            &text,
            None,
            size as i32,
            positions.len() as i64,
        );
        assert_eq!(axon, kernel, "{name}");
        assert_eq!(axon, positions, "{name}");
    }
}

/// Treemap payloads built without roaring or kernel: the Java-written RoaringFormatSpec files
/// (with and without run containers) as one bucket, and a hand-assembled portable bitmap with an
/// array and a run container.
fn independent_fixtures() -> Vec<(String, Vec<u64>, Vec<u8>)> {
    let spec: Vec<u64> = (0..100_000)
        .step_by(1_000)
        .chain((300_000..600_000).step_by(3))
        .chain(700_000..800_000)
        .collect();
    let bucket = |key: u32, bitmap: &[u8]| {
        let mut out = 1u64.to_le_bytes().to_vec();
        out.extend_from_slice(&key.to_le_bytes());
        out.extend_from_slice(bitmap);
        out
    };
    let mut out = Vec::new();
    for (file, bytes) in [
        (
            "java-bitmapwithoutruns",
            &include_bytes!("../tests/data/roaring-format-spec/bitmapwithoutruns.bin")[..],
        ),
        (
            "java-bitmapwithruns",
            &include_bytes!("../tests/data/roaring-format-spec/bitmapwithruns.bin")[..],
        ),
    ] {
        out.push((file.to_string(), spec.clone(), bucket(0, bytes)));
        let high: Vec<u64> = spec.iter().map(|p| (2u64 << 32) | p).collect();
        out.push((format!("{file}-bucket-2"), high, bucket(2, bytes)));
    }

    // Portable format with runs (cookie 12347): two containers, no offset header (< 4).
    let mut bitmap = (12_347u32 | (1 << 16)).to_le_bytes().to_vec();
    bitmap.push(0b10); // run bitset: container 1 is a run container
    for (key, cardinality) in [(0u16, 3u16), (1, 6)] {
        bitmap.extend_from_slice(&key.to_le_bytes());
        bitmap.extend_from_slice(&(cardinality - 1).to_le_bytes());
    }
    for v in [1u16, 5, 9] {
        bitmap.extend_from_slice(&v.to_le_bytes()); // array container
    }
    bitmap.extend_from_slice(&2u16.to_le_bytes()); // two runs: 10..=14 and 100..=100
    for (start, length_minus_one) in [(10u16, 4u16), (100, 0)] {
        bitmap.extend_from_slice(&start.to_le_bytes());
        bitmap.extend_from_slice(&length_minus_one.to_le_bytes());
    }
    let hand: Vec<u64> = [1, 5, 9]
        .into_iter()
        .chain((10..=14).map(|v| 65_536 + v))
        .chain([65_636])
        .collect();
    out.push((
        "hand-assembled-array-and-run".into(),
        hand,
        bucket(0, &bitmap),
    ));
    out
}

/// Z85 of `bytes` zero-padded to a multiple of four (the inline encoding Delta writers use;
/// `sizeInBytes` stays the unpadded length).
fn z85_encode_padded(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 85] =
        b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
    let mut padded = bytes.to_vec();
    padded.resize(bytes.len().div_ceil(4) * 4, 0);
    let mut out = String::with_capacity(padded.len() / 4 * 5);
    for chunk in padded.chunks(4) {
        let mut value = u64::from(u32::from_be_bytes(chunk.try_into().unwrap()));
        let mut digits = [0u8; 5];
        for d in digits.iter_mut().rev() {
            *d = ALPHABET[(value % 85) as usize];
            value /= 85;
        }
        out.push_str(std::str::from_utf8(&digits).unwrap());
    }
    out
}
