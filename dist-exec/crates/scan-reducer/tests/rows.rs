use arrow_array::{Int64Array, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use axon_scan_reducer::{concatenate_rows, ReduceError};
use axon_scan_task::LeafPayloadV1;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use std::sync::Arc;

#[test]
fn concatenates_streams_and_enforces_cap() {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))]).unwrap();
    let mut data = Vec::new();
    let mut writer = StreamWriter::try_new(&mut data, &schema).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let payload = LeafPayloadV1::ArrowIpc {
        base64: STANDARD.encode(&data),
    };
    let output = concatenate_rows(
        schema.clone(),
        vec![payload.clone(), payload.clone()],
        data.len() * 2,
    )
    .unwrap();
    assert_eq!(output.num_rows(), 4);
    assert!(matches!(
        concatenate_rows(schema, vec![payload], data.len() - 1),
        Err(ReduceError::OutputLimit)
    ));
}
