use std::sync::Arc;

use arrow_array::RecordBatch;
use delta_kernel::{
    actions::deletion_vector_writer::{KernelDeletionVector, StreamingDeletionVectorWriter},
    engine::arrow_data::ArrowEngineData,
    Snapshot,
};
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::{path::Path, DynObjectStore};
use parquet::arrow::ArrowWriter;
use roaring::RoaringTreemap;
use serde_json::{json, Value};
use url::Url;
use uuid::Uuid;

use crate::{
    rows::{mix, Layout},
    Config, Mapping, Result,
};

pub(crate) fn table_id(seed: u64, file: u64) -> Uuid {
    Uuid::from_u128((u128::from(mix(seed)) << 64) | u128::from(file))
}

pub(crate) fn header(config: &Config, layout: &Layout) -> [Value; 2] {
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
    [
        json!({"protocol": protocol}),
        json!({"metaData": {
            "id": table_id(config.seed, u64::MAX).to_string(),
            "format": {"provider": "parquet", "options": {}},
            "schemaString": layout.delta.to_string(),
            "partitionColumns": config.partition_by.iter().map(|p| p.column()).collect::<Vec<_>>(),
            "configuration": props,
        }}),
    ]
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

pub(crate) struct DeletionVector {
    pub(crate) descriptor: Value,
    pub(crate) persisted: Option<(String, Vec<u8>)>,
    pub(crate) kind: char,
}

pub(crate) fn encode_dv(
    config: &Config,
    file: u64,
    bitmap: &RoaringTreemap,
) -> Result<Option<DeletionVector>> {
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
        return Ok(Some(DeletionVector {
            descriptor: json!({"storageType": "i", "pathOrInlineDv": z85::encode(&bytes), "sizeInBytes": size, "cardinality": bitmap.len()}),
            persisted: None,
            kind: 'i',
        }));
    }
    let uuid = table_id(config.seed, file);
    let mut bytes = Vec::new();
    let mut writer = StreamingDeletionVectorWriter::new(&mut bytes);
    let mut dv = KernelDeletionVector::new();
    dv.add_deleted_row_indexes(bitmap.iter());
    let desc = writer.write_deletion_vector(dv)?;
    writer.finalize()?;
    Ok(Some(DeletionVector {
        descriptor: json!({
            "storageType": "u", "pathOrInlineDv": z85::encode(uuid.as_bytes()),
            "offset": desc.offset, "sizeInBytes": desc.size_in_bytes, "cardinality": desc.cardinality,
        }),
        persisted: Some((format!("deletion_vector_{uuid}.bin"), bytes)),
        kind: 'u',
    }))
}

pub(crate) fn checkpoint(
    mut url: Url,
    prefix: &Path,
    store: Arc<DynObjectStore>,
    version: u64,
) -> Result<(Vec<u8>, Vec<u8>)> {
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
    let writer = snapshot.create_checkpoint_writer(&engine)?;
    let mut batches = writer.checkpoint_data(&engine)?.map(|data| -> Result<_> {
        let batch = ArrowEngineData::try_from_engine_data(data?.apply_selection_vector()?)?;
        Ok(RecordBatch::from(*batch))
    });
    let first = batches.next().ok_or("checkpoint has no actions")??;
    let mut actions = first.num_rows();
    let mut parquet = ArrowWriter::try_new(Vec::new(), first.schema(), None)?;
    parquet.write(&first)?;
    for batch in batches {
        let batch = batch?;
        actions += batch.num_rows();
        parquet.write(&batch)?;
    }
    let bytes = parquet.into_inner()?;
    let mut hint = serde_json::to_vec(
        &json!({"version": version, "size": actions, "sizeInBytes": bytes.len()}),
    )?;
    hint.push(b'\n');
    Ok((bytes, hint))
}
