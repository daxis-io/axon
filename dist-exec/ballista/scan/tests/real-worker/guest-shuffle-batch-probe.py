"""Observe the wide sort's batches before they enter Ballista's writer queue in CI."""
import json
import sys
from pathlib import Path


metadata = json.loads(Path(sys.argv[1]).read_text())
(ballista,) = (package for package in metadata["packages"] if package["name"] == "ballista-core")
path = Path(ballista["manifest_path"]).parent / "src/utils.rs"
source = path.read_text()
channel = "    let (tx, mut rx) = tokio::sync::mpsc::channel::<RecordBatch>(channel_capacity);"
send = "                if tx.send(batch).await.is_err() {"
assert source.count(channel) == source.count(send) == 1, "Ballista shuffle writer probe anchors"
source = source.replace(channel, '''    let trace_wide_batches =
        matches!(std::env::var("AXON_GUEST_TRACE_WIDE_BATCHES").as_deref(), Ok("1"));
''' + channel)
source = source.replace(send, '''                if trace_wide_batches
                    && batch.num_columns() == 2
                    && batch.schema_ref().field(0).name() == "id"
                    && batch.schema_ref().field(1).name() == "v"
                    && batch.column(1).data_type() == &datafusion::arrow::datatypes::DataType::LargeUtf8
                {
                    eprintln!("guest_wide_shuffle_batch_rows={}", batch.num_rows());
                }
''' + send)
path.write_text(source)
