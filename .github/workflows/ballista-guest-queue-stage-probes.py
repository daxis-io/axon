"""Apply probes to disposable CI sources after building the uninstrumented oracle."""
from pathlib import Path
import os

cargo = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
scan = Path("dist-exec/ballista/scan")
(ballista,) = cargo.glob("git/checkouts/datafusion-ballista-*/40a6197/ballista/core/src")
(plan,) = cargo.glob("registry/src/*/datafusion-physical-plan-56.0.0/src")
(ipc,) = cargo.glob("registry/src/*/arrow-ipc-60.2.0/src")
changes = {}


def replace(path, before, after):
    contents = changes.get(path, path.read_text())
    assert contents.count(before) == 1, (path, before)
    changes[path] = contents.replace(before, after)


def probe(path, anchor, line, stage, bytes="0", depth="0", indent=8):
    marker = f'queue_probe("{stage}", {bytes}, {depth});'
    end = anchor.index(line)
    replace(path, anchor, anchor[:end] + " " * indent + marker + "\n" + anchor[end:])


p = scan / "src/scan.rs"
probe(p, "            let batches = runner.inner.scan(attempt, task, expected.clone()).await?;", "            let batches", "scan_start", indent=12)
probe(p, "                    if batch.schema() != expected {", "                    if batch", "scan_batch", "batch.get_array_memory_size()", indent=20)

p = plan / "sorts/sort.rs"
anchor = "            let sorted_batches = sort_batch_chunked(&batch, &expressions, batch_size)?;"
replace(p, anchor, f'            queue_probe("sort_start", batch.get_array_memory_size(), 0);\n{anchor}\n            queue_probe("sort_ready", batch.get_array_memory_size(), 0);')

p = plan / "sorts/builder.rs"
anchor = "        Ok(Some(self.finish_record_batch(rows_to_emit, columns)?))"
replace(p, anchor, """        let batch = self.finish_record_batch(rows_to_emit, columns)?;
        queue_probe("merge_ready", batch.get_array_memory_size(), rows_to_emit);
        Ok(Some(batch))""")

p = ballista / "utils.rs"
probe(p, "    let (tx, mut rx) = tokio::sync::mpsc::channel::<RecordBatch>(channel_capacity);", "    let (tx", "writer_channel", depth="channel_capacity", indent=4)
replace(p, "                if tx.send(batch).await.is_err() {", """                queue_probe("queue_send", batch.get_array_memory_size(), tx.max_capacity() - tx.capacity());
                if tx.send(batch).await.is_err() {""")
replace(p, "            writer.write(&compact_sparse_view_columns(batch)?)?;", """            queue_probe("queue_recv", batch.get_array_memory_size(), rx.len());
            let batch = compact_sparse_view_columns(batch)?;
            queue_probe("writer_start", batch.get_array_memory_size(), rx.len());
            writer.write(&batch)?;
            queue_probe("writer_done", batch.get_array_memory_size(), rx.len());""")

p = ipc / "compression.rs"
anchor = "            self.compress(input, output, context)?;"
replace(p, anchor, f'''            if input.len() >= 4 << 20 {{
                queue_probe("compress_start", input.len(), 0);
            }}
{anchor}
            if input.len() >= 4 << 20 {{
                queue_probe("compress_done", input.len(), 0);
            }}''')

p = ballista / "execution_plans/shuffle_reader.rs"
anchor = """        if let Some(batch) = self.reader.next() {
            return Poll::Ready(Some(batch.map_err(|e| e.into())));"""
replace(p, anchor, """        queue_probe("shuffle_read_start", 0, 0);
        if let Some(batch) = self.reader.next() {
            queue_probe("shuffle_read_ready", batch.as_ref().map(RecordBatch::get_array_memory_size).unwrap_or_default(), 0);
            return Poll::Ready(Some(batch.map_err(|e| e.into())));""")

p = scan / "src/guest/result.rs"
anchor = """        };
        let mut offset = 0;
        while offset < batch.num_rows() {"""
replace(p, anchor, anchor.replace("        let mut offset", '        queue_probe("result_read", batch.get_array_memory_size(), 0);\n        let mut offset'))
anchor = "    upload(gate, units, number, bytes).await"
replace(p, anchor, '''    let size = bytes.len();
    queue_probe("upload_start", size, 0);
    let result = upload(gate, units, number, bytes).await;
    queue_probe("upload_done", size, 0);
    result''')

probe_fn = """
fn queue_probe(stage: &str, bytes: usize, depth: usize) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kb = |label: &str| {
        status.lines().find_map(|line| line.strip_prefix(label))
            .and_then(|line| line.split_whitespace().next())
            .unwrap_or("0")
    };
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH).unwrap().as_micros();
    println!("queue_stage={stage} t_us={timestamp} rss_kib={} hwm_kib={} bytes={bytes} depth={depth}",
        kb("VmRSS:"), kb("VmHWM:"));
}
"""
for path, contents in changes.items():
    path.write_text(contents + probe_fn)

p = scan / "tests/real-worker/guest-joined.mjs"
anchor = '            const executor = stdout.match('
replace(p, anchor, r'''            stdout = stdout.replace(/^queue_stage=.*\n/gm, line => {
                process.stdout.write(line);
                return "";
            });
''' + anchor)
p.write_text(changes[p])
