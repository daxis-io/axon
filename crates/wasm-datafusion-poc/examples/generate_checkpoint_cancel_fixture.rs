//! Metadata-only checkpoint for the post-fetch cancellation browser regression.
use bytes::Bytes;
use datafusion::arrow::{
    array::{Array, RecordBatch, RecordBatchReader, StringArray, StructArray, UInt32Array},
    compute::{concat_batches, take},
};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let destination = PathBuf::from(std::env::args().nth(1).ok_or("output directory required")?);
    let seed = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../apps/axon-web/tests/fixtures/canonical-checkpoint-tail/table/_delta_log/00000000000000000005.checkpoint.parquet");
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(Bytes::from(std::fs::read(seed)?))?.build()?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>()?;
    let batch = concat_batches(&schema, batches.iter())?;
    let index = schema.index_of("add")?;
    let add = batch
        .column(index)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let first = (0..batch.num_rows()).find(|i| !add.is_null(*i)).unwrap();
    let headers: Vec<_> = (0..batch.num_rows())
        .filter(|i| add.is_null(*i))
        .map(|i| i as u32)
        .collect();
    let count = 32;
    let indices = UInt32Array::from_iter_values(
        headers
            .iter()
            .copied()
            .chain(std::iter::repeat_n(first as u32, count)),
    );
    let mut columns = batch
        .columns()
        .iter()
        .map(|a| take(a.as_ref(), &indices, None))
        .collect::<Result<Vec<_>, _>>()?;
    let selected = columns[index]
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let mut children = selected.columns().to_vec();
    let path_index = selected
        .fields()
        .iter()
        .position(|f| f.name() == "path")
        .unwrap();
    children[path_index] = Arc::new(StringArray::from_iter((0..indices.len()).map(|i| {
        if i < headers.len() {
            None
        } else {
            Some(format!("cancel-probe-{:06}.parquet", i - headers.len()))
        }
    })));
    columns[index] = Arc::new(StructArray::new(
        selected.fields().clone(),
        children,
        selected.nulls().cloned(),
    ));
    let output = RecordBatch::try_new(schema.clone(), columns)?;
    assert_eq!(output.num_rows(), headers.len() + count);
    let mut checkpoint = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut checkpoint, schema, None)?;
    writer.write(&output)?;
    writer.close()?;
    let check = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(&checkpoint))?;
    assert_eq!(
        check.metadata().file_metadata().num_rows() as usize,
        headers.len() + count
    );
    let hint = serde_json::to_vec(&serde_json::json!({"version":0,"size":output.num_rows()}))?;
    std::fs::create_dir_all(destination.join("table/_delta_log"))?;
    let mut objects = Vec::new();
    for (path, bytes) in [
        (
            "_delta_log/00000000000000000000.checkpoint.parquet",
            checkpoint,
        ),
        ("_delta_log/_last_checkpoint", hint),
    ] {
        let hash = Sha256::digest(&bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        objects
            .push(serde_json::json!({"relative_path":path,"size_bytes":bytes.len(),"sha256":hash}));
        std::fs::write(destination.join("table").join(path), bytes)?;
    }
    std::fs::write(
        destination.join("fixture-manifest.json"),
        serde_json::to_vec_pretty(
            &serde_json::json!({"objects":objects,"expected_files":count,"latest_version":0}),
        )?,
    )?;
    Ok(())
}
