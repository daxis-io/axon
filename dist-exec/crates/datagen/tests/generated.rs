use std::{collections::BTreeMap, fs, path::Path, sync::Arc, time::Instant};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use axon_dist_datagen::{generate, Config, Group, Manifest, Mapping, Preset, Shape, MANIFEST_NAME};
use axon_dist_harness::{run_query, HarnessOptions, Metrics};
use axon_scan_coordinator::ScanRequest;
use axon_scan_task::{AggFuncV2, AggSpecV2, PartialAggSpecV2, TaskLimitsV2};
use datafusion::{common::ScalarValue, datasource::MemTable, prelude::SessionContext};
use delta_kernel::{engine::arrow_data::ArrowEngineData, Snapshot};
use delta_kernel_default_engine::{storage::store_from_url, DefaultEngineBuilder};
use url::Url;

fn scan(url: &Url, version: u64) -> Vec<RecordBatch> {
    let engine = Arc::new(DefaultEngineBuilder::new(store_from_url(url).unwrap()).build());
    let snapshot = Snapshot::builder_for(url.as_str())
        .build(engine.as_ref())
        .unwrap();
    assert_eq!(snapshot.version(), version);
    snapshot
        .scan_builder()
        .build()
        .unwrap()
        .execute(engine)
        .unwrap()
        .map(|data| {
            RecordBatch::from(*ArrowEngineData::try_from_engine_data(data.unwrap()).unwrap())
        })
        .collect()
}

fn tiny(preset: Preset) -> Config {
    Config {
        rows: Some(2_000),
        target_bytes: None,
        files: Some(4),
        row_group_rows: 50,
        ..Config::from(preset)
    }
}

fn make_url(path: &Path) -> Url {
    Url::from_directory_path(path.canonicalize().unwrap()).unwrap()
}

#[tokio::test]
async fn kernel_reads_the_matrix() {
    let mut ids = std::collections::BTreeSet::new();
    for preset in [Preset::Smoke1g, Preset::Q10g, Preset::Q100g, Preset::Q1t] {
        let dir = tempfile::tempdir().unwrap();
        let url = make_url(dir.path());
        let config = Config {
            rows: Some(50_000),
            files: Some(6),
            row_group_rows: 2_048,
            ..tiny(preset)
        };
        let manifest = generate(&url, &config).await.unwrap();
        assert_eq!(
            manifest.live_rows,
            50_000 - 500 * u64::from(config.delete_percent)
        );
        for storage in ['i', 'u'] {
            assert_eq!(
                manifest
                    .files
                    .iter()
                    .any(|file| file.dv_storage == Some(storage)),
                config.delete_percent > 0
            );
        }
        let actions =
            fs::read_to_string(dir.path().join("_delta_log/00000000000000000000.json")).unwrap();
        let id = actions
            .lines()
            .filter_map(|line| {
                let action: serde_json::Value = serde_json::from_str(line).unwrap();
                action["metaData"]["id"].as_str().map(str::to_owned)
            })
            .next()
            .unwrap();
        assert!(
            ids.insert(id),
            "presets with the same seed must have distinct IDs"
        );
        if config.delete_percent > 0 {
            let mut offsets = BTreeMap::<String, Vec<u64>>::new();
            for action in actions.lines() {
                let action: serde_json::Value = serde_json::from_str(action).unwrap();
                let dv = &action["add"]["deletionVector"];
                if dv["storageType"] == "u" {
                    offsets
                        .entry(dv["pathOrInlineDv"].as_str().unwrap().into())
                        .or_default()
                        .push(dv["offset"].as_u64().unwrap());
                }
            }
            assert!(offsets.values().any(|v| v == &[1]));
            assert!(offsets
                .values()
                .any(|v| v.len() > 1 && v[0] == 1 && v.windows(2).all(|pair| pair[0] < pair[1])));
        }
        if config.checkpoint {
            let version = manifest.snapshot_version;
            let log = dir.path().join("_delta_log");
            let checkpoint = format!("{version:020}.checkpoint.parquet");
            for name in [&checkpoint, "_last_checkpoint"] {
                fs::rename(log.join(name), dir.path().join(name)).unwrap();
            }
            let count: usize = scan(&url, version).iter().map(RecordBatch::num_rows).sum();
            assert_eq!(count as u64, manifest.live_rows);
            for name in [&checkpoint, "_last_checkpoint"] {
                fs::rename(dir.path().join(name), log.join(name)).unwrap();
            }
            for v in 0..=version {
                fs::remove_file(dir.path().join(format!("_delta_log/{v:020}.json"))).unwrap();
            }
        }
        let batches = scan(&url, manifest.snapshot_version);
        assert_eq!(
            batches
                .iter()
                .map(|batch| batch.num_rows() as u64)
                .sum::<u64>(),
            manifest.live_rows
        );
        assert_eq!(
            batches[0].num_columns(),
            match config.shape {
                Shape::Narrow => 10,
                Shape::Wide => 106,
                Shape::Nested => 13,
            }
        );
        if config.mapping != Mapping::None {
            let f = fs::File::open(dir.path().join(&manifest.files[0].path)).unwrap();
            let reader =
                parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f).unwrap();
            let first = &reader
                .metadata()
                .file_metadata()
                .schema_descr()
                .root_schema()
                .get_fields()[0];
            let info = first.get_basic_info();
            assert_eq!(info.name(), "col-001");
            assert_eq!(info.id(), 1);
        }
        assert_sql_oracle(batches, &manifest).await;
    }
}

async fn assert_sql_oracle(batches: Vec<RecordBatch>, manifest: &Manifest) {
    let context = SessionContext::new();
    context
        .register_table(
            "t",
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
        )
        .unwrap();

    let mut expressions = Vec::new();
    for (name, stats) in &manifest.columns {
        expressions.extend([
            format!("COUNT({name})"),
            format!("COUNT(*) - COUNT({name})"),
        ]);
        if stats.min.is_some() {
            expressions.extend([
                format!("SUM({name})"),
                format!("MIN({name})"),
                format!("MAX({name})"),
            ]);
        }
    }
    let query = format!("SELECT {} FROM t", expressions.join(", "));
    let results = context.sql(&query).await.unwrap().collect().await.unwrap();
    let mut index = 0;
    let mut take = || {
        let value = ScalarValue::try_from_array(results[0].column(index), 0).unwrap();
        index += 1;
        value
    };
    for (name, stats) in &manifest.columns {
        assert_eq!(
            take(),
            ScalarValue::Int64(Some(stats.count as i64)),
            "{name} count"
        );
        assert_eq!(
            take(),
            ScalarValue::Int64(Some(stats.null_count as i64)),
            "{name} null count"
        );
        if stats.min.is_some() {
            for (kind, expected) in [
                ("sum", &stats.sum),
                ("min", &stats.min),
                ("max", &stats.max),
            ] {
                let actual = take();
                let expected = expected.as_deref().unwrap();
                if let ScalarValue::Float64(Some(value)) = actual {
                    assert_eq!(
                        value.to_bits(),
                        expected.parse::<f64>().unwrap().to_bits(),
                        "{name} {kind}"
                    );
                } else {
                    assert_eq!(actual.to_string(), expected, "{name} {kind}");
                }
            }
        }
    }
    // The float-to-text cast preserves the zero's sign independently of numeric equality.
    let edge_counts = context
        .sql(
            "SELECT COUNT(*) FILTER (WHERE isnan(reading)),
                COUNT(*) FILTER (WHERE CAST(reading AS VARCHAR) IN ('-0', '-0.0')),
                SUM(reading) FILTER (WHERE NOT isnan(reading)),
                MIN(reading) FILTER (WHERE NOT isnan(reading)),
                MAX(reading) FILTER (WHERE NOT isnan(reading))
         FROM t",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let reading = &manifest.columns["reading"];
    let batch = &edge_counts[0];
    assert_eq!(i64_value(batch, 0, 0) as u64, reading.nan_count.unwrap());
    assert_eq!(
        i64_value(batch, 1, 0) as u64,
        reading.negative_zero_count.unwrap()
    );
    for (col, expected) in [
        &reading.finite_sum,
        &reading.finite_min,
        &reading.finite_max,
    ]
    .into_iter()
    .enumerate()
    {
        let actual = ScalarValue::try_from_array(batch.column(col + 2), 0).unwrap();
        assert_eq!(
            actual,
            ScalarValue::Float64(expected.as_ref().map(|s| s.parse().unwrap()))
        );
    }
    let buckets = context
        .sql("SELECT bucket, COUNT(*), SUM(id) FROM t GROUP BY bucket")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(integer_groups(&buckets), manifest.group_by_bucket);
    let keys = context
        .sql("SELECT key, COUNT(*), SUM(id) FROM t GROUP BY key")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(integer_groups(&keys), manifest.group_by_key);
    let regions = context
        .sql("SELECT region, COUNT(*), SUM(id) FROM t GROUP BY region")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(region_groups(&regions), manifest.group_by_region);
}

fn region_groups(regions: &[RecordBatch]) -> BTreeMap<String, Group> {
    let mut by_region = BTreeMap::new();
    for batch in regions {
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            by_region.insert(names.value(row).to_string(), group(batch, row));
        }
    }
    by_region
}

fn i64_value(batch: &RecordBatch, col: usize, row: usize) -> i64 {
    batch
        .column(col)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(row)
}

fn group(batch: &RecordBatch, row: usize) -> Group {
    Group {
        count: i64_value(batch, 1, row) as u64,
        sum_id: i64_value(batch, 2, row),
    }
}

fn integer_groups(batches: &[RecordBatch]) -> BTreeMap<i64, Group> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| (i64_value(batch, 0, row), group(batch, row)))
        })
        .collect()
}

fn tree(root: &Path, dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            tree(root, &path, out);
        } else {
            out.insert(
                path.strip_prefix(root)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_string(),
                fs::read(&path).unwrap(),
            );
        }
    }
}

#[tokio::test]
async fn same_seed_is_byte_identical_across_paths() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let config = tiny(Preset::Q100g);
    generate(&make_url(a.path()), &config).await.unwrap();
    generate(
        &make_url(b.path()),
        &Config {
            allow_remote: true,
            ..config.clone()
        },
    )
    .await
    .unwrap();
    assert!(serde_json::to_value(&config)
        .unwrap()
        .get("allow_remote")
        .is_none());
    let mut original = BTreeMap::new();
    let mut repeated = BTreeMap::new();
    tree(a.path(), a.path(), &mut original);
    tree(b.path(), b.path(), &mut repeated);
    assert_eq!(
        original.keys().collect::<Vec<_>>(),
        repeated.keys().collect::<Vec<_>>()
    );
    for (path, bytes) in original {
        assert!(bytes == repeated[&path], "non-deterministic object: {path}");
    }
}

#[tokio::test]
async fn byte_target_and_create_only() {
    let dir = tempfile::tempdir().unwrap();
    let url = make_url(dir.path());
    let config = Config {
        rows: None,
        target_bytes: Some(2 << 20),
        target_file_bytes: 1 << 20,
        ..Config::default()
    };
    let manifest = generate(&url, &config).await.unwrap();
    assert_eq!(manifest.files.len(), 2);
    assert!(
        (1_900_000..=2_300_000).contains(&manifest.parquet_bytes),
        "{}",
        manifest.parquet_bytes
    );
    assert!(generate(&url, &config)
        .await
        .unwrap_err()
        .to_string()
        .contains("not empty"));
    assert!(generate(&url, &Config::from(Preset::Q10g))
        .await
        .unwrap_err()
        .to_string()
        .contains("1 GiB"));
}

#[tokio::test]
async fn qualification_encoding_and_row_group_layout() {
    use parquet::basic::{Compression, Encoding};

    let dir = tempfile::tempdir().unwrap();
    let config = Config {
        target_bytes: Some(8 << 20),
        payload_bytes: 257,
        ..Config::from(Preset::Q10g)
    };
    let manifest = generate(&make_url(dir.path()), &config).await.unwrap();
    assert_eq!(manifest.files.len(), 1);
    let file = fs::File::open(dir.path().join(&manifest.files[0].path)).unwrap();
    let reader =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let metadata = reader.metadata();
    assert!(metadata.num_row_groups() > 1);
    assert_eq!(
        metadata.row_group(0).column(0).compression(),
        Compression::SNAPPY
    );
    assert!(metadata
        .row_group(0)
        .columns()
        .iter()
        .any(|col| col.encodings().any(|e| e == Encoding::RLE_DICTIONARY)));
    for batch in scan(&make_url(dir.path()), manifest.snapshot_version) {
        let payload = batch
            .column_by_name("payload")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap();
        assert!(payload.iter().all(|v| v.unwrap().len() == 257));
    }
}

#[tokio::test]
async fn remote_requires_opt_in_before_store_access() {
    for uri in [
        "s3://never-contact-this-bucket/dist-datagen",
        "abfss://fixtures@acct.dfs.core.windows.net/run",
    ] {
        let url = Url::parse(uri).unwrap();
        assert!(generate(&url, &Config::default())
            .await
            .unwrap_err()
            .to_string()
            .contains("--allow-remote"));
    }
}

async fn grouped_workload(url: &Url, manifest: &Manifest, column: &str) -> Metrics {
    let request = ScanRequest {
        query_id: format!("datagen-grouped-{column}"),
        snapshot_version: Some(manifest.snapshot_version),
        projection: vec!["id".into(), column.into()],
        predicate: None,
        aggregate: Some(PartialAggSpecV2 {
            group_by: vec![column.into()],
            aggs: vec![
                AggSpecV2 {
                    func: AggFuncV2::CountStar,
                    column: None,
                    alias: "n".into(),
                },
                AggSpecV2 {
                    func: AggFuncV2::Sum,
                    column: Some("id".into()),
                    alias: "s".into(),
                },
            ],
        }),
        limits: TaskLimitsV2 {
            max_buffered_bytes: 64 << 20,
            max_groups: 10_000,
            max_output_bytes: 256 << 20,
            deadline_ms: 60_000,
            max_distinct_values: 1 << 20,
        },
        output_partitions: None,
        target_task_bytes: 1,
    };
    let (actual, metrics) = run_query(url.as_str(), request, HarnessOptions::default())
        .await
        .unwrap();
    match column {
        "bucket" => assert_eq!(integer_groups(&[actual]), manifest.group_by_bucket),
        "key" => assert_eq!(integer_groups(&[actual]), manifest.group_by_key),
        "region" => assert_eq!(region_groups(&[actual]), manifest.group_by_region),
        _ => unreachable!(),
    }
    assert!(
        metrics.tasks as usize > manifest.files.len(),
        "files must split across row-group tasks"
    );
    metrics
}

fn generate_with_cli(dir: &Path, args: &[&str]) -> Manifest {
    let status = std::process::Command::new(env!("CARGO_BIN_EXE_axon-dist-datagen"))
        .arg(make_url(dir).as_str())
        .args(args)
        .status()
        .expect("start the datagen binary");
    assert!(status.success(), "datagen exited with {status}");
    serde_json::from_slice(&fs::read(dir.join(MANIFEST_NAME)).unwrap()).unwrap()
}

#[tokio::test]
async fn harness_matches_manifest_with_partition_and_dvs() {
    let dir = tempfile::tempdir().unwrap();
    let manifest = generate_with_cli(
        dir.path(),
        &[
            "--rows",
            "2000",
            "--files",
            "4",
            "--row-group-rows",
            "50",
            "--partition-by",
            "region",
            "--delete-percent",
            "20",
        ],
    );
    assert_eq!(manifest.live_rows, 1600);
    for column in ["bucket", "key", "region"] {
        grouped_workload(&make_url(dir.path()), &manifest, column).await;
    }
}

#[tokio::test]
#[ignore = "run through scripts/smoke.sh with an explicit local fixture"]
async fn run_smoke() {
    let dir = std::env::var_os("AXON_DATAGEN_SMOKE_DIR").expect("run scripts/smoke.sh");
    let dir = Path::new(&dir);
    let generation = Instant::now();
    let manifest = generate_with_cli(dir, &["--preset", "smoke-1g"]);
    println!("generation_wall_ms={}", generation.elapsed().as_millis());
    for (column, groups) in [
        ("bucket", manifest.group_by_bucket.len()),
        ("key", manifest.group_by_key.len()),
        ("region", manifest.group_by_region.len()),
    ] {
        let start = Instant::now();
        let metrics = grouped_workload(&make_url(dir), &manifest, column).await;
        let wall = start.elapsed();
        let seconds = wall.as_secs_f64();
        println!(
            "workload=grouped column={column} oracle=match groups={groups} live_rows={} tasks={} bytes_fetched={} peak_task_buffered={} wall_ms={} live_rows_per_sec={:.0} logical_parquet_mib_per_sec={:.2} fetched_mib_per_sec={:.2}",
            manifest.live_rows, metrics.tasks, metrics.bytes_fetched,
            metrics.peak_buffered_bytes, wall.as_millis(), manifest.live_rows as f64 / seconds,
            manifest.parquet_bytes as f64 / (1 << 20) as f64 / seconds,
            metrics.bytes_fetched as f64 / (1 << 20) as f64 / seconds,
        );
    }
}
