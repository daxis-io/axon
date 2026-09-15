//! Baseline-only probe. Copy into deltalake-core/examples; use its locked datafusion feature.
//! The outer driver verifies fixture and oracle identities before starting this process.
//! These timings include oracle work and are preparation evidence, not qualified latency samples.
use arrow::{
    array::Array,
    datatypes::{DataType, TimeUnit},
    util::display::array_value_to_string,
};
use datafusion::{
    execution::{
        SessionStateBuilder,
        disk_manager::{DiskManagerBuilder, DiskManagerMode},
        memory_pool::{FairSpillPool, MemoryPool, TrackConsumersPool},
        runtime_env::RuntimeEnvBuilder,
    },
    physical_plan::{display::DisplayableExecutionPlan, displayable, execute_stream},
    prelude::SessionContext,
};
use deltalake_core::{DeltaTableBuilder, delta_datafusion::DeltaSessionContext};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{env, error::Error, fs, num::NonZeroUsize, path::Path, sync::Arc, time::Instant};

#[derive(Default, Deserialize, Serialize)]
enum Selection {
    #[default]
    Version,
    Latest,
}

#[derive(Deserialize)]
struct Packet {
    id: String,
    version: u64,
    #[serde(default)]
    selection: Selection,
    sql: String,
    logical_schema: Vec<(String, String)>,
    expected_columns: Vec<String>,
    expected_rows: Vec<Vec<Option<String>>>,
}

fn logical_type(t: &DataType) -> Result<&'static str, Box<dyn Error>> {
    Ok(match t {
        DataType::Int64 => "long",
        DataType::Int32 => "integer",
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "string",
        DataType::Timestamp(TimeUnit::Microsecond, None) => "timestamp_ntz",
        DataType::Dictionary(_, value) => return logical_type(value),
        _ => return Err(format!("undeclared logical type: {t}").into()),
    })
}

fn files_under(root: &Path) -> Result<usize, Box<dyn Error>> {
    let mut count = 0;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        count += if entry.file_type()?.is_dir() {
            files_under(&entry.path())?
        } else {
            1
        };
    }
    Ok(count)
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = env::args().collect();
    if args.len() != 4 {
        return Err(
            "usage: native_table_provider_probe <packet.json> <table-root> <new-spill-root>".into(),
        );
    }
    if fs::metadata(&args[1])?.len() > 32 * 1024 * 1024 {
        return Err("oracle packet exceeds preparation bound".into());
    }
    let packet: Packet = serde_json::from_slice(&fs::read(&args[1])?)?;
    if packet.expected_rows.len() > 100_000
        || packet.expected_columns.is_empty()
        || packet
            .expected_rows
            .iter()
            .any(|r| r.len() != packet.expected_columns.len())
    {
        return Err("invalid or oversized oracle relation".into());
    }
    let spill_root = Path::new(&args[3]);
    fs::create_dir(spill_root)?;
    let start = Instant::now();
    let pool = Arc::new(TrackConsumersPool::new(
        FairSpillPool::new(128 * 1024 * 1024),
        NonZeroUsize::new(10).unwrap(),
    ));
    // Exact Axon production cap: ceil(459408216 * 1.25 / 64MiB) * 64MiB.
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .with_disk_manager_builder(
            DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::Directories(vec![spill_root.to_path_buf()]))
                .with_max_temp_directory_size(603_979_776),
        )
        .build_arc()?;
    let state = DeltaSessionContext::with_runtime_env(runtime.clone()).state();
    let config = state
        .config()
        .clone()
        .with_target_partitions(2)
        .with_batch_size(8192);
    let config_entries = config
        .options()
        .entries()
        .into_iter()
        .map(|e| (e.key, e.value))
        .collect::<Vec<_>>();
    let ctx = SessionContext::new_with_state(
        SessionStateBuilder::new_from_existing(state)
            .with_config(config)
            .build(),
    );
    let setup_ns = start.elapsed().as_nanos();
    let uri = url::Url::from_directory_path(fs::canonicalize(&args[2])?)
        .map_err(|_| "invalid table path")?;
    let builder = DeltaTableBuilder::from_url(uri)?;
    let table = match packet.selection {
        Selection::Version => builder.with_version(packet.version),
        Selection::Latest => builder,
    }
    .load()
    .await?;
    if table.version() != Some(packet.version) {
        return Err("snapshot version mismatch".into());
    }
    let loaded_ns = start.elapsed().as_nanos();
    let provider = table
        .table_provider()
        .with_session(Arc::new(ctx.state()))
        .await?;
    let logical_schema = provider
        .schema()
        .fields()
        .iter()
        .map(|f| Ok((f.name().clone(), logical_type(f.data_type())?.to_string())))
        .collect::<Result<Vec<_>, Box<dyn Error>>>()?;
    if logical_schema != packet.logical_schema {
        return Err(format!("logical schema mismatch: {logical_schema:?}").into());
    }
    ctx.register_table("fixture", provider)?;
    let registered_ns = start.elapsed().as_nanos();
    let frame = ctx.sql(&packet.sql).await?;
    let logical_ns = start.elapsed().as_nanos();
    let plan = frame.create_physical_plan().await?;
    let physical_ns = start.elapsed().as_nanos();
    let schema = plan.schema();
    let columns = schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect::<Vec<_>>();
    if columns != packet.expected_columns {
        return Err("output column mismatch".into());
    }
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    let mut stream = execute_stream(plan.clone(), ctx.task_ctx())?;
    let stream_ns = start.elapsed().as_nanos();
    let mut first_batch_ns = None;
    let mut row_index = 0;
    let mut batch_count = 0;
    while let Some(batch) = stream.try_next().await? {
        first_batch_ns.get_or_insert_with(|| start.elapsed().as_nanos());
        batch_count += 1;
        for r in 0..batch.num_rows() {
            let expected = packet
                .expected_rows
                .get(row_index)
                .ok_or("unexpected extra result row")?;
            for (c, column) in batch.columns().iter().enumerate() {
                let actual = if column.is_null(r) {
                    None
                } else {
                    Some(array_value_to_string(column.as_ref(), r)?)
                };
                if actual != expected[c] {
                    return Err(format!(
                        "oracle mismatch at row {row_index}, column {c}: {actual:?} != {:?}",
                        expected[c]
                    )
                    .into());
                }
            }
            row_index += 1;
        }
    }
    if row_index != packet.expected_rows.len() {
        return Err("missing result rows".into());
    }
    let exhausted_with_oracle_ns = start.elapsed().as_nanos();
    let metrics = DisplayableExecutionPlan::with_metrics(plan.as_ref())
        .indent(true)
        .to_string();
    drop(stream);
    drop(plan);
    drop(frame);
    drop(table);
    ctx.deregister_table("fixture")?;
    drop(ctx);
    let progress = runtime.disk_manager.spilling_progress();
    let reservations = pool.reserved();
    let files = files_under(spill_root)?;
    if reservations != 0
        || progress.current_bytes != 0
        || progress.active_files_count != 0
        || files != 0
    {
        return Err(format!(
            "terminal resources remain: memory={reservations}, spill={progress:?}, files={files}"
        )
        .into());
    }
    println!(
        "{}",
        json!({"status":"passed", "scope":"native table-provider correctness and probe preparation; not qualified performance",
        "id":packet.id,"version":packet.version,"selection":packet.selection,"logical_schema":logical_schema,"output_schema":schema,
        "rows":row_index,"batches":batch_count,"plan":plan_text,"plan_metrics":metrics,"session_config":config_entries,
        "profile":{"operator_bytes":134217728,"spill_bytes":603979776,"target_partitions":2,"batch_size":8192,"runtime_threads":2},
        "timestamps_ns_since_setup_start":{"setup":setup_ns,"loaded_discovery_replay":loaded_ns,"provider_registered":registered_ns,
            "logical_plan":logical_ns,"physical_plan_including_active_file_selection":physical_ns,"stream_created":stream_ns,"first_output_batch":first_batch_ns,
            "exhausted_including_oracle":exhausted_with_oracle_ns,"cleanup":start.elapsed().as_nanos()},
        "terminal":{"operator_reserved_bytes":reservations,"spill_bytes":progress.current_bytes,"spill_handles":progress.active_files_count,"spill_files":files},
        "unavailable":["first_internal_batch","isolated_oracle_free_latency","whole_query_operator_peak","decoder_ownership","metadata_ownership","object_store_request_and_byte_counters"]})
    );
    Ok(())
}
