use axon_dist_datagen::{
    generate, Config, Encoding, Mapping, Partition, Preset, Result, Shape, Skew,
};
use clap::{ArgAction, Parser};
use url::Url;

#[derive(Parser)]
#[command(about = "Generate a deterministic Delta benchmark table and its independent oracle")]
struct Args {
    /// Empty table destination, e.g. file:///tmp/datagen or s3://bucket/unique-prefix
    destination: Url,
    #[arg(long, value_enum, default_value = "smoke-1g")]
    preset: Preset,
    #[arg(long)]
    seed: Option<u64>,
    /// Exact physical rows, before deletion vectors (excludes tombstoned file)
    #[arg(long)]
    rows: Option<u64>,
    /// Approximate total active Parquet bytes
    #[arg(long)]
    target_bytes: Option<u64>,
    /// Exact number of active Parquet files
    #[arg(long)]
    files: Option<u64>,
    #[arg(long)]
    target_file_bytes: Option<u64>,
    #[arg(long)]
    row_group_rows: Option<usize>,
    #[arg(long, value_enum)]
    shape: Option<Shape>,
    /// Parquet compression and dictionary profile
    #[arg(long, value_enum)]
    encoding: Option<Encoding>,
    /// High-entropy payload bytes per physical row
    #[arg(long)]
    payload_bytes: Option<usize>,
    /// Comma-separated partition columns (bucket,region), or 'none'
    #[arg(long, value_delimiter = ',')]
    partition_by: Option<Vec<String>>,
    #[arg(long, value_enum)]
    mapping: Option<Mapping>,
    #[arg(long)]
    delete_percent: Option<u8>,
    #[arg(long, value_enum)]
    skew: Option<Skew>,
    #[arg(long)]
    null_percent: Option<u8>,
    #[arg(long, action = ArgAction::Set)]
    float_edges: Option<bool>,
    #[arg(long, action = ArgAction::Set)]
    remove: Option<bool>,
    #[arg(long, action = ArgAction::Set)]
    checkpoint: Option<bool>,
    #[arg(long)]
    allow_remote: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    let a = Args::parse();
    let preset = Config::from(a.preset);
    let config = Config {
        seed: a.seed.unwrap_or(preset.seed),
        rows: a.rows,
        target_bytes: if a.rows.is_some() {
            a.target_bytes
        } else {
            a.target_bytes.or(preset.target_bytes)
        },
        files: a.files,
        target_file_bytes: a.target_file_bytes.unwrap_or(preset.target_file_bytes),
        row_group_rows: a.row_group_rows.unwrap_or(preset.row_group_rows),
        shape: a.shape.unwrap_or(preset.shape),
        encoding: a.encoding.unwrap_or(preset.encoding),
        payload_bytes: a.payload_bytes.unwrap_or(preset.payload_bytes),
        partition_by: match a.partition_by.as_deref() {
            None => preset.partition_by,
            Some([value]) if value == "none" => vec![],
            Some(values) => values
                .iter()
                .map(|column| match column.as_str() {
                    "bucket" => Ok(Partition::Bucket),
                    "region" => Ok(Partition::Region),
                    _ => Err(format!(
                        "unknown partition column {column:?}, use bucket, region or none"
                    )),
                })
                .collect::<std::result::Result<_, _>>()?,
        },
        mapping: a.mapping.unwrap_or(preset.mapping),
        delete_percent: a.delete_percent.unwrap_or(preset.delete_percent),
        skew: a.skew.unwrap_or(preset.skew),
        null_percent: a.null_percent.unwrap_or(preset.null_percent),
        float_edges: a.float_edges.unwrap_or(preset.float_edges),
        remove: a.remove.unwrap_or(preset.remove),
        checkpoint: a.checkpoint.unwrap_or(preset.checkpoint),
        allow_remote: a.allow_remote,
    };
    let manifest = generate(&a.destination, &config).await?;
    println!(
        "version={} files={} physical_rows={} live_rows={} parquet_bytes={}",
        manifest.snapshot_version,
        manifest.files.len(),
        manifest.physical_rows,
        manifest.live_rows,
        manifest.parquet_bytes,
    );
    Ok(())
}
