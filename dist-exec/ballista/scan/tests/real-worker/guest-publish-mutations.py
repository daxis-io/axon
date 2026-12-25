"""Apply exactly one temporary CI mutation to the guest."""
import sys
from pathlib import Path

root = Path("dist-exec/ballista/scan/src")
result = root / "guest/result.rs"
guest = root / "guest.rs"
host = root / "host.rs"
mutations = {
    "early-publish": (
        result,
        """    query.finish().await.map_err(query_failure)?;
    let (part, mut budget, mut units) = pending.ok_or("guest_result_encoding")?;
    send_part(part, &mut budget, &mut units, gate).await?;
    let (count, total_bytes) = budget.totals();
    Ok(Summary { count, total_bytes })""",
        """    let (part, mut budget, mut units) = pending.ok_or("guest_result_encoding")?;
    send_part(part, &mut budget, &mut units, gate).await?;
    let (count, total_bytes) = budget.totals();
    publish(gate, Summary { count, total_bytes }).await?;
    query.finish().await.map_err(query_failure)?;
    Ok(Summary { count, total_bytes })""",
    ),
    "reencode": (
        result,
        '        let cutoff = gate.deadline.min(Instant::now() + SEND_TIMEOUT);\n        let reply = tokio::select!',
        '''        let bytes = if failures == 0 {
            bytes.clone()
        } else {
            let mut reader =
                arrow::ipc::reader::StreamReader::try_new(bytes.as_ref(), None).unwrap();
            let mut writer = StreamWriter::try_new(Vec::new(), &reader.schema()).unwrap();
            for batch in &mut reader {
                writer.write(&batch.unwrap()).unwrap();
            }
            Bytes::from(writer.into_inner().unwrap())
        };
        let mut hash = String::new();
        for byte in Sha256::digest(&bytes) {
            write!(&mut hash, "{byte:02x}").unwrap();
        }
        let request = request.header("x-axon-sha256", &hash);
        let cutoff = gate.deadline.min(Instant::now() + SEND_TIMEOUT);
        let reply = tokio::select!''',
    ),
    "skip-debit": (
        result,
        '        *share = share.checked_sub(1).ok_or("guest_upload_units")?;',
        "        *share = share.saturating_sub(0);",
    ),
    "use-first-share": (result, "units.share(failures != 0)", "units.share(false)"),
    "fail-after-publish": (
        guest, "            Ok(summary) => result::publish(&gate, summary).await,",
        """            Ok(summary) => {
                let outcome = result::publish(&gate, summary).await;
                if outcome.is_err() {
                    result::fail(&gate).await;
                }
                outcome
            }""",
    ),
    "omit-compaction": (result, "result_compaction::batch(&slice)?", "Some(slice)"),
    "omit-type-check": (
        result,
        """        let fields = self.schema.fields();
        if fields.len() != batch.num_columns()
            || fields
                .iter()
                .zip(batch.columns())
                .any(|(field, column)| field.data_type() != column.data_type())
        {
            return Err("guest_result_schema_mismatch");
        }
""",
        "",
    ),
    "omit-guest-second-pass": (
        host,
        """    let plan = state
        .optimize(&plan)
        .map_err(|_| rejected("cannot finalize guest result schema"))?;""",
        "    let _ = state;",
    ),
    "large-batches": (host, ".with_batch_size(1024)", ".with_batch_size(8192)"),
    "omit-marker": (result, "const END_BYTES: usize = 8;", "const END_BYTES: usize = 0;"),
}
path, original, mutated = mutations[sys.argv[1]]
text = path.read_text()
assert text.count(original) == 1, f"{sys.argv[1]} mutation anchor"
if sys.argv[1] == "omit-compaction":
    current_part = "result_compaction::batch(&remaining)?"
    assert text.count(current_part) == 1, "omit-compaction current part mutation anchor"
    text = text.replace(current_part, "Some(remaining.clone())")
if sys.argv[1] == "reencode":
    text = text.replace('            .header("x-axon-sha256", &digest);', '            ;')
    text = text.replace('let mut digest = String::with_capacity(64);\n    for byte in Sha256::digest(&bytes) {\n        write!(&mut digest, "{byte:02x}").expect("String writes cannot fail");\n    }\n    ', "")
path.write_text(text.replace(original, mutated))
