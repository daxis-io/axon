use std::sync::Arc;

use arrow_array::RecordBatch;
use delta_kernel::{
    actions::deletion_vector_writer::{KernelDeletionVector, StreamingDeletionVectorWriter},
    checkpoint::CheckpointWriter,
    engine::arrow_data::ArrowEngineData,
    ActionReconciliationIteratorState, Snapshot,
};
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::{path::Path, DynObjectStore};
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use serde_json::{json, Value};
use url::Url;
use uuid::Uuid;

use crate::{
    config::MAX_FILE_BYTES,
    rows::{mix, Layout},
    Config, Mapping, Result,
};

pub(crate) fn dv_id(seed: u64, file: u64) -> Uuid {
    Uuid::from_u128((u128::from(mix(seed)) << 64) | u128::from(file))
}

pub(crate) fn table_ids(config: &Config, rows: u64, files: u64) -> Result<(Uuid, Uuid)> {
    let digest = blake3::hash(&serde_json::to_vec(&(config, rows, files))?);
    let uuid =
        |bytes: &[u8]| uuid::Builder::from_custom_bytes(bytes.try_into().unwrap()).into_uuid();
    let (table, commit) = digest.as_bytes().split_at(16);
    Ok((uuid(table), uuid(commit)))
}

pub(crate) fn header(
    config: &Config,
    layout: &Layout,
    rows: u64,
    files: u64,
) -> Result<[Value; 2]> {
    let (id, _) = table_ids(config, rows, files)?;
    let mut features = vec![];
    let mut props = serde_json::Map::new();
    if config.mapping != Mapping::None {
        features.push("columnMapping");
        props.insert(
            "delta.columnMapping.mode".into(),
            json!(config.mapping.property()),
        );
        props.insert(
            "delta.columnMapping.maxColumnId".into(),
            json!(layout.max_field_id.to_string()),
        );
    }
    if config.delete_percent > 0 {
        features.push("deletionVectors");
        props.insert("delta.enableDeletionVectors".into(), json!("true"));
    }
    let protocol = if features.is_empty() {
        json!({"minReaderVersion": 1, "minWriterVersion": 2})
    } else {
        json!({"minReaderVersion": 3, "minWriterVersion": 7, "readerFeatures": features, "writerFeatures": features})
    };
    Ok([
        json!({"protocol": protocol}),
        json!({"metaData": {
            "id": id.to_string(),
            "format": {"provider": "parquet", "options": {}},
            "schemaString": layout.delta.to_string(),
            "partitionColumns": config.partition_by.iter().map(|p| p.column()).collect::<Vec<_>>(),
            "configuration": props,
        }}),
    ])
}

pub(crate) fn deleted_rows(config: &Config, file: u64, first: u64, rows: u64) -> RoaringTreemap {
    let rate = u64::from(config.delete_percent);
    let count = (first + rows) * rate / 100 - first * rate / 100;
    let mut dv = RoaringTreemap::new();
    if count == 0 {
        return dv;
    }
    if count == 1 {
        dv.insert(mix(config.seed ^ file) % rows);
        return dv;
    }
    // If this file has multiple row groups, these positions force the DV to cross them.
    dv.insert(0);
    dv.insert(rows - 1);
    if is_inline(file) {
        // Runs give inline DVs a bounded representation even on compact files.
        dv.insert_range(1..count - 1);
    } else {
        for rank in 1..count - 1 {
            let lo = rank * rows / count;
            let hi = (rank + 1) * rows / count;
            dv.insert(lo + mix(config.seed ^ first ^ rank) % (hi - lo));
        }
    }
    dv
}

fn is_inline(file: u64) -> bool {
    file % 16 == 1
}

pub(crate) fn encode_dv(
    file: u64,
    bitmap: &RoaringTreemap,
    uuid: &Uuid,
    writer: &mut StreamingDeletionVectorWriter<'_, Vec<u8>>,
) -> Result<Option<(char, Value)>> {
    if bitmap.is_empty() {
        return Ok(None);
    }
    if is_inline(file) {
        let mut compact = bitmap.clone();
        compact.optimize();
        // Delta's portable roaring-array magic, followed by the portable RoaringTreemap.
        let mut bytes = 1_681_511_377_u32.to_le_bytes().to_vec();
        compact.serialize_into(&mut bytes)?;
        let size = bytes.len();
        // Delta's on-disk Z85 form pads the final block, sizeInBytes is unpadded.
        bytes.resize(size.next_multiple_of(4), 0);
        return Ok(Some((
            'i',
            json!({"storageType": "i", "pathOrInlineDv": z85::encode(&bytes), "sizeInBytes": size, "cardinality": bitmap.len()}),
        )));
    }
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes(bitmap.iter());
    let desc = writer.write_deletion_vector(dv)?;
    Ok(Some((
        'u',
        json!({
            "storageType": "u", "pathOrInlineDv": z85::encode(uuid.as_bytes()),
            "offset": desc.offset, "sizeInBytes": desc.size_in_bytes, "cardinality": desc.cardinality,
        }),
    )))
}

pub(crate) const LAST_CHECKPOINT: &str = "_delta_log/_last_checkpoint";

pub(crate) struct Checkpoint {
    pub(crate) path: Path,
    pub(crate) staged_hint_key: Path,
    pub(crate) bytes: Vec<u8>,
    pub(crate) writer: CheckpointWriter,
    pub(crate) state: ActionReconciliationIteratorState,
}

pub(crate) fn checkpoint(
    mut url: Url,
    prefix: &Path,
    store: Arc<DynObjectStore>,
    version: u64,
) -> Result<Checkpoint> {
    // The engine is already bound to the store. Use its key prefix, which may
    // differ from the URL path for path-style cloud URLs.
    url.path_segments_mut()
        .map_err(|()| "invalid checkpoint table URL")?
        .clear()
        .extend(prefix.as_ref().split('/'))
        .push("");
    let engine = DefaultEngineBuilder::new(store).build();
    let snapshot = Snapshot::builder_for(url.as_str())
        .at_version(version)
        .build(&engine)?;
    let writer = Arc::clone(&snapshot).create_checkpoint_writer(&engine)?;
    let location = writer.checkpoint_path()?;
    // The snapshot can canonicalize local aliases, so resolve the staged key from its own root.
    let root = snapshot.table_root();
    let path = Path::from_url_path(
        location
            .path()
            .strip_prefix(root.path())
            .ok_or("checkpoint path is outside the table prefix")?,
    )?;
    let staged_hint_key = Path::from_url_path(root.join(LAST_CHECKPOINT)?.path())?;
    let data = writer.checkpoint_data(&engine)?;
    let state = data.state();
    let mut batches = data.map(|data| -> Result<_> {
        let batch = ArrowEngineData::try_from_engine_data(data?.apply_selection_vector()?)?;
        Ok(RecordBatch::from(*batch))
    });
    let first = batches.next().ok_or("checkpoint has no actions")??;
    let mut parquet = ArrowWriter::try_new(Vec::new(), first.schema(), None)?;
    parquet.write(&first)?;
    for batch in batches {
        parquet.write(&batch?)?;
    }
    let bytes = parquet.into_inner()?;
    if bytes.len() as u64 > MAX_FILE_BYTES {
        return Err("checkpoint Parquet file exceeds 256 MiB".into());
    }
    Ok(Checkpoint {
        path,
        staged_hint_key,
        bytes,
        writer,
        state: Arc::into_inner(state).ok_or("checkpoint reconciliation state is still shared")?,
    })
}
