//! `axon-row-exchange-v1`: the versioned codec of hash-partitioned row exchange parts, and the
//! `HashJoin` operator that reads them.
//!
//! A `ScanToObjects` task with a [`super::OutputKindV3::RowExchange`] sink writes its filtered
//! rows (after deletion vectors, logical reconstruction and the residual filter), routed by
//! `axon-key-hash-v1` over its join keys, as bounded **Arrow IPC stream** parts. A native
//! `HashJoin` task reads one partition of two such sealed stages and joins them.
//!
//! **What a part is.** One Arrow IPC stream (no compression, no dictionaries, the writer's
//! default 64-byte alignment): a schema message, one or more record batches, the end-of-stream
//! marker. The schema is exactly the exchange's fields ([`RowExchangeSpecV3::fields`], with no
//! field metadata) and carries one custom metadata entry, [`ROW_EXCHANGE_HEADER_KEY`], whose value
//! is the canonical JSON of [`RowExchangeHeaderV1`]: the codec name, the schema fingerprint, the
//! part's partition and the full spec. Every row's coerced key hashes to the header's partition.
//! A part has at least one row, and the manifest entry's `rows` is the stream's row count.
//!
//! **Fingerprint.** [`RowExchangeSpecV3::fingerprint`] is SHA-256 of the canonical JSON
//! `{"codec":"axon-row-exchange-v1","spec":<spec>}`. It covers the codec, every field's name,
//! type and nullability, the key columns and the routing (hash, key coercion, partition count),
//! so a join accepts only parts routed exactly as its other input.
//!
//! **Routing.** Both sides of a join carry the same [`RowRoutingV3`]: one version, one hash, one
//! [`JoinKeyTypeV3`] per key column and one partition count. Integer keys of any width coerce to
//! `Int64` and strings stay `Utf8`, so equal SQL values hash equally on both sides (an `int` and a
//! `bigint` key meet in one partition). NULL keys route like any key (to `partition_of([Null])`);
//! whether they match is the join's SQL semantics (they never do), never the hash's.
//!
//! The encoder and decoder live with the executors (`axon-scan-leaf`), which have Arrow; this
//! module fixes the documents and rules both sides check.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::agg_state::{AggInputFieldV3, AggInputTypeV3};
use super::{
    PartitionSchemeV3, PartitioningSpecV3, ValidationErrorV3, MAX_COLUMN_NAME_BYTES_V3,
    MAX_PARTITION_COLUMNS_V3, PARTITIONING_VERSION_V3,
};
use crate::{KeyHashV2, MAX_OUTPUT_PARTITIONS};

/// The codec name every part's header carries.
pub const ROW_EXCHANGE_CODEC_V1: &str = "axon-row-exchange-v1";
/// The Arrow IPC schema metadata key holding a part's [`RowExchangeHeaderV1`].
pub const ROW_EXCHANGE_HEADER_KEY: &str = "axon.row_exchange";
/// The only routing version.
pub const ROW_ROUTING_VERSION_V1: u32 = 1;
/// The most fields one row exchange carries.
pub const MAX_ROW_FIELDS_V3: usize = 256;
/// The most rows of one join output batch (the DataFusion batch size).
pub const MAX_JOIN_BATCH_ROWS_V3: u64 = 1 << 16;

/// A column a row exchange carries: its name, the Arrow type the leaf produces and its
/// nullability (the same shape as an aggregate's input field).
pub type RowFieldV3 = AggInputFieldV3;
/// The column types a row exchange carries.
pub type RowTypeV3 = AggInputTypeV3;

/// The type a join key is coerced to before it is hashed and compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JoinKeyTypeV3 {
    /// `tinyint`, `smallint`, `int` and `bigint` keys, compared as `bigint`.
    Int64,
    /// `string` keys.
    Utf8,
}

impl JoinKeyTypeV3 {
    /// The key type a column of type `t` coerces to, or `None` when it is not a supported join
    /// key (floats, decimals, dates, timestamps, booleans and binary are refused).
    pub fn coerce(t: &RowTypeV3) -> Option<Self> {
        match t {
            RowTypeV3::Int8 | RowTypeV3::Int16 | RowTypeV3::Int32 | RowTypeV3::Int64 => {
                Some(JoinKeyTypeV3::Int64)
            }
            RowTypeV3::Utf8 => Some(JoinKeyTypeV3::Utf8),
            _ => None,
        }
    }
}

/// How rows are routed: identical on both inputs of a join.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowRoutingV3 {
    /// [`ROW_ROUTING_VERSION_V1`]; another key coercion needs another version.
    pub version: u32,
    pub hash: KeyHashV2,
    /// One per key column, in key order.
    pub key_types: Vec<JoinKeyTypeV3>,
    /// 1..=4096.
    pub num_partitions: u32,
}

impl RowRoutingV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        let bad = |reason| Err(ValidationErrorV3::InvalidRowExchangeSpec(reason));
        if self.version != ROW_ROUTING_VERSION_V1 {
            return bad("unsupported routing version");
        }
        if self.key_types.is_empty() || self.key_types.len() > MAX_PARTITION_COLUMNS_V3 {
            return bad("routing needs 1..=32 key columns");
        }
        if !(1..=MAX_OUTPUT_PARTITIONS).contains(&self.num_partitions) {
            return Err(ValidationErrorV3::InvalidPartitionCount(
                self.num_partitions,
            ));
        }
        Ok(())
    }
}

/// What a row exchange carries: the rows' fields and how they are routed. Both the scan's sink
/// and the join's sealed input name its [`Self::fingerprint`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowExchangeSpecV3 {
    /// The scan's output columns in projection order (1..=256, unique names).
    pub fields: Vec<RowFieldV3>,
    /// The key columns, in key order: each a field, each once.
    pub key_columns: Vec<String>,
    pub routing: RowRoutingV3,
}

#[derive(Serialize)]
struct FingerprintDoc<'a> {
    codec: &'a str,
    spec: &'a RowExchangeSpecV3,
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for b in digest.iter() {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    out
}

fn validate_names<'a>(
    names: impl Iterator<Item = &'a String>,
    bad: impl Fn(&'static str) -> ValidationErrorV3,
) -> Result<usize, ValidationErrorV3> {
    let mut seen = std::collections::HashSet::new();
    for name in names {
        if name.is_empty() || name.len() > MAX_COLUMN_NAME_BYTES_V3 {
            return Err(bad("a column name must be 1..=256 bytes"));
        }
        if !seen.insert(name) {
            return Err(bad("duplicate column name"));
        }
    }
    Ok(seen.len())
}

impl RowExchangeSpecV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        let bad = ValidationErrorV3::InvalidRowExchangeSpec;
        self.routing.validate()?;
        let fields = validate_names(self.fields.iter().map(|f| &f.name), bad)?;
        if fields == 0 || fields > MAX_ROW_FIELDS_V3 {
            return Err(bad("a row exchange carries 1..=256 fields"));
        }
        for field in &self.fields {
            field.data_type.validate()?;
        }
        validate_names(self.key_columns.iter(), bad)?;
        if self.key_columns.len() != self.routing.key_types.len() {
            return Err(bad("one key type per key column"));
        }
        for (column, key_type) in self.key_columns.iter().zip(&self.routing.key_types) {
            let field = self
                .field(column)
                .ok_or(bad("a key column is not a field"))?;
            if JoinKeyTypeV3::coerce(&field.data_type) != Some(*key_type) {
                return Err(bad(
                    "a key column's type does not coerce to its key type (integer keys are \
                     Int64, string keys Utf8)",
                ));
            }
        }
        Ok(())
    }

    /// The field `name`.
    pub fn field(&self, name: &str) -> Option<&RowFieldV3> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// The index of field `name`.
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|f| f.name == name)
    }

    /// The schema fingerprint of this exchange's parts: SHA-256 (lowercase hex) of the
    /// canonical JSON `{"codec":"axon-row-exchange-v1","spec":<this spec>}`.
    pub fn fingerprint(&self) -> String {
        let doc = FingerprintDoc {
            codec: ROW_EXCHANGE_CODEC_V1,
            spec: self,
        };
        // Strings, integers, booleans and enums only: serialization cannot fail.
        sha256_hex(&serde_json::to_vec(&doc).unwrap_or_default())
    }

    /// The sink partitioning of this exchange: `axon-key-hash-v1` over the key columns.
    pub fn partitioning(&self) -> PartitioningSpecV3 {
        PartitioningSpecV3 {
            version: PARTITIONING_VERSION_V3,
            scheme: PartitionSchemeV3::Hash {
                hash: self.routing.hash,
                columns: self.key_columns.clone(),
                num_partitions: self.routing.num_partitions,
            },
        }
    }
}

/// The header of one part, held in its Arrow IPC schema metadata under
/// [`ROW_EXCHANGE_HEADER_KEY`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowExchangeHeaderV1 {
    pub codec: String,
    pub schema_fingerprint: String,
    pub partition: u32,
    pub spec: RowExchangeSpecV3,
}

impl RowExchangeHeaderV1 {
    pub fn new(spec: &RowExchangeSpecV3, partition: u32) -> Self {
        Self {
            codec: ROW_EXCHANGE_CODEC_V1.into(),
            schema_fingerprint: spec.fingerprint(),
            partition,
            spec: spec.clone(),
        }
    }

    /// The canonical JSON text (what a part's metadata holds).
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Decodes a header, accepting only its canonical text, and checks it: the codec name, a
    /// valid spec whose fingerprint is the declared one, and a partition below the spec's count.
    pub fn from_json(text: &str) -> Result<Self, String> {
        let header: Self = serde_json::from_str(text).map_err(|e| format!("header: {e}"))?;
        if header.to_json() != text {
            return Err("the header is not in canonical encoding".into());
        }
        if header.codec != ROW_EXCHANGE_CODEC_V1 {
            return Err(format!(
                "codec {:?}, expected {ROW_EXCHANGE_CODEC_V1:?}",
                header.codec
            ));
        }
        header.spec.validate().map_err(|e| e.to_string())?;
        let fingerprint = header.spec.fingerprint();
        if header.schema_fingerprint != fingerprint {
            return Err(format!(
                "the header declares fingerprint {}, its spec's is {fingerprint}",
                header.schema_fingerprint
            ));
        }
        if header.partition >= header.spec.routing.num_partitions {
            return Err(format!(
                "partition {} is outside the spec's {} partitions",
                header.partition, header.spec.routing.num_partitions
            ));
        }
        Ok(header)
    }
}

/// The join type. Only inner equijoins exist; outer, semi and anti joins need a new variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JoinTypeV3 {
    Inner,
}

/// One input of a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum JoinSideV3 {
    Left,
    Right,
}

/// An inner equijoin of two row exchanges: `left` on input port 0, `right` on port 1, equal on
/// their key columns pairwise (both specs carry the same routing, so the same coerced key types
/// and partition count). The output is every left field then every right field, renamed by
/// `output_names`. `build_side` is the input the hash table is built from (the other is
/// streamed).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HashJoinSpecV3 {
    pub join_type: JoinTypeV3,
    pub left: RowExchangeSpecV3,
    pub right: RowExchangeSpecV3,
    pub build_side: JoinSideV3,
    /// One unique name per output column: the left fields' names, then the right fields'.
    pub output_names: Vec<String>,
}

impl HashJoinSpecV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        let bad = |reason| Err(ValidationErrorV3::InvalidJoinOperator(reason));
        self.left.validate()?;
        self.right.validate()?;
        if self.left.routing != self.right.routing {
            return bad("both inputs need the same routing (hash, key types, partition count)");
        }
        let count = self.left.fields.len() + self.right.fields.len();
        if self.output_names.len() != count {
            return bad("one output name per left field and per right field");
        }
        validate_names(
            self.output_names.iter(),
            ValidationErrorV3::InvalidJoinOperator,
        )?;
        Ok(())
    }

    /// The spec of input `side`.
    pub fn side(&self, side: JoinSideV3) -> &RowExchangeSpecV3 {
        match side {
            JoinSideV3::Left => &self.left,
            JoinSideV3::Right => &self.right,
        }
    }

    /// The input port of `side`: 0 left, 1 right.
    pub fn port(side: JoinSideV3) -> u32 {
        match side {
            JoinSideV3::Left => 0,
            JoinSideV3::Right => 1,
        }
    }

    /// The output names of the left key columns: the join output's hash partitioning columns.
    pub fn output_key_columns(&self) -> Vec<String> {
        self.left
            .key_columns
            .iter()
            .filter_map(|k| self.left.index_of(k))
            .filter_map(|i| self.output_names.get(i).cloned())
            .collect()
    }
}

/// Caps of one `HashJoin` task. The join itself runs in DataFusion 56 under a bounded memory
/// pool; DataFusion's hash join does not spill, so a build side over the pool fails typed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HashJoinLimitsV3 {
    /// The largest input part read (the consumer's per-part read budget).
    pub max_part_bytes: u64,
    /// Admission: the build side's exchange bytes in this partition (the sum of its manifest
    /// entries). More is declined before any part is read.
    pub max_build_bytes: u64,
    /// The DataFusion memory pool: the build side's batches, their concatenation and the hash
    /// table. An overage is a typed `LimitExceeded`.
    pub max_pool_bytes: u64,
    /// Rows per DataFusion batch (1..=65,536).
    pub batch_rows: u64,
    /// Output rows of this partition (a many-to-many blow-up is a typed `LimitExceeded`).
    pub max_output_rows: u64,
    /// Output bytes of this partition (Arrow memory of the joined rows).
    pub max_output_bytes: u64,
    /// The output path's accounting bound (a conservative proxy, reserved before every
    /// allocation that grows with the output): the probe part and batches in flight, the joined
    /// batch being encoded, the encoder, the manifest and the receipt.
    pub max_buffered_bytes: u64,
}

impl HashJoinLimitsV3 {
    pub fn validate(&self) -> Result<(), ValidationErrorV3> {
        if self.max_part_bytes == 0
            || self.max_build_bytes == 0
            || self.max_pool_bytes == 0
            || self.max_output_rows == 0
            || self.max_output_bytes == 0
            || self.max_buffered_bytes == 0
        {
            return Err(ValidationErrorV3::InvalidJoinOperator(
                "every join limit must be positive",
            ));
        }
        if !(1..=MAX_JOIN_BATCH_ROWS_V3).contains(&self.batch_rows) {
            return Err(ValidationErrorV3::InvalidJoinOperator(
                "batch_rows must be 1..=65536",
            ));
        }
        Ok(())
    }
}
