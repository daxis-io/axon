use deltalake::arrow::array::Int64Array;
use deltalake::arrow::datatypes::{DataType, Field, Schema};
use deltalake::arrow::record_batch::RecordBatch;
use deltalake::DeltaTable;
use native_query_runtime::{
    execute_managed_delta_fixture, execute_managed_delta_snapshots, ManagedDeltaFixtureRequest,
    ManagedDeltaSnapshotsRequest, ScopedS3Storage, MANAGED_DELTA_FIXTURE_SQL,
};
use object_store::{path::Path, ObjectStoreExt};
use query_contract::QueryErrorCode;
use serde_json::{json, Value};
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;

#[test]
fn actor_snapshot_workload_rejects_changed_selection_before_storage() {
    let legacy = request("s3://managed/org/workspace/table");
    let mut actor = ManagedDeltaSnapshotsRequest {
        protocol_version: 2,
        query_id: "actor_attempt".into(),
        table_uri: legacy.table_uri,
        snapshot_versions: [0, 1],
        storage: legacy.storage,
    };
    actor.snapshot_versions = [1, 0];
    assert_eq!(
        execute_managed_delta_snapshots(actor.clone())
            .unwrap_err()
            .code,
        QueryErrorCode::InvalidRequest
    );
    actor.snapshot_versions = [0, 1];
    actor.protocol_version = 1;
    assert_eq!(
        execute_managed_delta_snapshots(actor.clone())
            .unwrap_err()
            .code,
        QueryErrorCode::InvalidRequest
    );
    let mut value = serde_json::to_value(actor).unwrap();
    value["sql"] = serde_json::json!("select 1");
    assert!(serde_json::from_value::<ManagedDeltaSnapshotsRequest>(value).is_err());
}

#[test]
fn executor_reports_one_typed_error_and_never_echoes_invalid_input() {
    let base = request("s3://managed/org/workspace/table");
    let mut input = serde_json::to_value(base).unwrap();
    input["storage"]["session_token"] = json!("test-session-token");
    input["storage"]["allow_http"] = json!("not-a-boolean-secret");
    let response = run_executor(&input);
    assert_eq!(response["protocol_version"], 1);
    assert_eq!(response["status"], "error");
    assert_eq!(response["code"], "invalid_request");
    assert!(!response.to_string().contains("not-a-boolean-secret"));

    input["storage"]["allow_http"] = json!(true);
    let unsupported = json!({
        "protocol_version": 2, "query_id": "actor-attempt",
        "table_uri": input["table_uri"], "snapshot_versions": [0, 1],
        "storage": input["storage"], "sql": "SELECT 1",
    });
    let response = run_executor(&unsupported);
    assert_eq!(response["protocol_version"], 2);
    assert_eq!(response["code"], "invalid_request");
}

fn request(table_uri: &str) -> ManagedDeltaFixtureRequest {
    ManagedDeltaFixtureRequest {
        protocol_version: 1,
        query_id: "attempt-1".to_owned(),
        table_uri: table_uri.to_owned(),
        snapshot_version: 0,
        storage: ScopedS3Storage {
            bucket: "managed".to_owned(),
            prefix: "org/workspace/".to_owned(),
            endpoint: "http://127.0.0.1:9000".to_owned(),
            region: "us-east-1".to_owned(),
            access_key_id: "test-access".to_owned(),
            secret_access_key: "test-secret".to_owned(),
            session_token: None,
            allow_http: true,
        },
    }
}

#[test]
fn managed_fixture_has_one_fixed_read_only_query() {
    assert_eq!(
        MANAGED_DELTA_FIXTURE_SQL,
        "SELECT COUNT(*) AS row_count, SUM(amount) AS total_amount FROM axon_table"
    );
}

#[test]
fn managed_fixture_rejects_a_table_outside_its_scoped_bucket_and_prefix() {
    let error = execute_managed_delta_fixture(request("s3://other/org/workspace/table"))
        .expect_err("storage scope must reject a different bucket");

    assert_eq!(error.code, QueryErrorCode::SecurityPolicyViolation);
}

#[test]
fn managed_fixture_does_not_treat_a_prefix_string_as_a_directory_prefix() {
    let error = request("s3://managed/org/workspace-other/table")
        .storage
        .validate_table_uri("s3://managed/org/workspace-other/table")
        .expect_err("a sibling prefix must not inherit this scope");

    assert_eq!(error.code, QueryErrorCode::SecurityPolicyViolation);
}

#[test]
fn managed_fixture_rejects_empty_scope_and_authority_overrides() {
    let mut request = request("s3://managed/org/workspace/table");
    for table in [
        "s3://managed:9000/org/workspace/table",
        "s3://user:secret@managed/org/workspace/table",
        "s3://managed/org/workspace/%2e%2e/private",
        "s3://managed/org/workspace/table%20copy",
        "s3://managed/org/workspace/a%2Fb",
        "s3://managed/org/workspace/orders~v2",
        "s3://managed/org/workspace/a[b]",
    ] {
        assert_eq!(
            request.storage.validate_table_uri(table).unwrap_err().code,
            QueryErrorCode::SecurityPolicyViolation,
        );
    }
    request.storage.prefix = "/".to_owned();
    assert!(request
        .storage
        .validate_table_uri(&request.table_uri)
        .is_err());
}

#[test]
fn managed_fixture_allows_http_only_for_loopback_minio() {
    let mut request = request("s3://managed/org/workspace/table");
    request.storage.endpoint = "http://storage.example.test:9000".to_owned();

    let error = request
        .storage
        .validate_table_uri(&request.table_uri)
        .expect_err("plain HTTP must be limited to a local MinIO endpoint");

    assert_eq!(error.code, QueryErrorCode::SecurityPolicyViolation);
}

#[tokio::test]
#[ignore = "requires AXON_MANAGED_MINIO_ENDPOINT and disposable MinIO credentials"]
async fn managed_executor_checks_real_minio_snapshots_faults_and_shared_budget() {
    let endpoint = std::env::var("AXON_MANAGED_MINIO_ENDPOINT").expect("MinIO endpoint");
    let access_key_id = std::env::var("AXON_MANAGED_MINIO_ACCESS_KEY").expect("MinIO access key");
    let secret_access_key =
        std::env::var("AXON_MANAGED_MINIO_SECRET_KEY").expect("MinIO secret key");
    let storage = ScopedS3Storage {
        bucket: "managed".to_owned(),
        prefix: "org/workspace/".to_owned(),
        endpoint,
        region: "us-east-1".to_owned(),
        access_key_id,
        secret_access_key,
        session_token: None,
        allow_http: true,
    };
    let fixture = tempfile::tempdir().unwrap();
    let table = DeltaTable::try_from_url(
        deltalake::ensure_table_uri(fixture.path().to_str().unwrap()).unwrap(),
    )
    .await
    .unwrap()
    .write(vec![batch(&[1, 2], &[10, 20])])
    .await
    .expect("create version zero with committed data")
    .write(vec![batch(&[3], &[30])])
    .await
    .expect("append version one");
    let active_path = table
        .snapshot()
        .expect("committed snapshot")
        .log_data()
        .iter()
        .next()
        .expect("active Parquet file")
        .path()
        .into_owned();
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name(&storage.bucket)
        .with_region(&storage.region)
        .with_endpoint(&storage.endpoint)
        .with_access_key_id(&storage.access_key_id)
        .with_secret_access_key(&storage.secret_access_key)
        .with_allow_http(true)
        .build()
        .expect("test S3 store");
    let prefix = format!(
        "org/workspace/axon-metered-{}",
        fixture.path().file_name().unwrap().to_str().unwrap()
    );
    let table_uri = format!("s3://managed/{prefix}");
    for dir in ["", "_delta_log/"] {
        for entry in std::fs::read_dir(fixture.path().join(dir)).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_file() {
                let path = Path::from(format!(
                    "{prefix}/{dir}{}",
                    entry.file_name().to_str().unwrap()
                ));
                store
                    .put(&path, std::fs::read(entry.path()).unwrap().into())
                    .await
                    .unwrap();
            }
        }
    }
    let actor = serde_json::to_value(ManagedDeltaSnapshotsRequest {
        protocol_version: 2,
        query_id: "minio-pair".to_owned(),
        table_uri: table_uri.to_owned(),
        snapshot_versions: [0, 1],
        storage,
    })
    .unwrap();
    let check_singles = || {
        for (version, count, total) in [(0, 2, 30), (1, 3, 60)] {
            let input = json!({
                "protocol_version": 1, "query_id": "minio-single",
                "table_uri": table_uri, "snapshot_version": version, "storage": actor["storage"],
            });
            assert_eq!(
                run_executor(&input),
                json!({
                    "status": "ok", "protocol_version": 1, "query_id": "minio-single",
                    "snapshot_version": version, "row_count": count, "total_amount": total,
                })
            );
        }
    };
    check_singles();
    let result = run_executor(&actor);
    assert_eq!(result["status"], "ok", "{result}");
    assert_eq!(
        result["snapshots"],
        json!([
            {"version": 0, "row_count": 2, "total_amount": 30},
            {"version": 1, "row_count": 3, "total_amount": 60},
        ])
    );
    assert!(result["read_budget_charged_bytes"].as_u64().unwrap() > 0);

    let log = "_delta_log/00000000000000000000.json";
    let mut padded_log = std::fs::read(fixture.path().join(log)).unwrap();
    let newline = padded_log.iter().position(|&byte| byte == b'\n').unwrap();
    padded_log.splice(
        newline..newline,
        std::iter::repeat_n(b' ', 20 * 1024 * 1024),
    );
    let log_object = Path::from(format!("{prefix}/{log}"));
    store.put(&log_object, padded_log.into()).await.unwrap();
    check_singles();
    let failure = run_executor(&actor);
    assert_eq!(failure["status"], "error", "{failure}");
    assert_eq!(failure["code"], "resource_exhausted", "{failure}");
    assert!(
        failure["message"]
            .as_str()
            .unwrap()
            .contains("storage-read budget exceeded"),
        "{failure}"
    );
    store
        .put(
            &log_object,
            std::fs::read(fixture.path().join(log)).unwrap().into(),
        )
        .await
        .unwrap();

    let parquet = Path::from(format!("{prefix}/{active_path}"));
    store.put(&parquet, vec![0; 512].into()).await.unwrap();
    let corrupt = run_executor(&actor);
    assert_eq!(corrupt["status"], "error", "corrupt Parquet must fail");
    assert_eq!(corrupt["code"], "object_store_protocol", "{corrupt}");
    store.delete(&parquet).await.unwrap();
    let missing = run_executor(&actor);
    assert_eq!(missing["code"], "object_store_protocol", "{missing}");
}

fn run_executor(input: &Value) -> Value {
    let credentials: Vec<&str> = ["access_key_id", "secret_access_key", "session_token"]
        .into_iter()
        .filter_map(|field| input["storage"][field].as_str())
        .collect();
    run_executor_bytes(&serde_json::to_vec(input).unwrap(), &credentials)
}

/// Runs the executor on raw stdin and checks it wrote exactly one JSON line and nothing else.
fn run_executor_bytes(input: &[u8], credentials: &[&str]) -> Value {
    let mut child = Command::new(env!("CARGO_BIN_EXE_axon-managed-delta-executor"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let input = input.to_vec();
    // The executor stops reading after 1 MiB + 1 bytes, so a longer write may see a closed pipe.
    let writer = std::thread::spawn(move || {
        let _ = stdin.write_all(&input);
    });
    let output = child.wait_with_output().unwrap();
    writer.join().unwrap();
    assert!(output.status.success());
    // The executor's panic hook prints only a fixed marker, so this shows nothing sensitive.
    assert!(
        output.stderr.is_empty(),
        "executor wrote to stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = std::str::from_utf8(&output.stdout).unwrap();
    assert!(stdout.ends_with('\n'));
    assert_eq!(stdout.bytes().filter(|&byte| byte == b'\n').count(), 1);
    for credential in credentials.iter().filter(|value| !value.is_empty()) {
        assert!(
            !stdout.contains(credential),
            "executor exposed a storage credential"
        );
    }
    serde_json::from_str(stdout).unwrap()
}

#[test]
fn executor_answers_malformed_stdin_with_one_typed_response() {
    let credentials = ["AKIDEXAMPLE7", "secret-example-7", "session-token-7"];
    let mut valid = serde_json::to_value(request("s3://managed/org/workspace/table")).unwrap();
    valid["storage"]["access_key_id"] = json!(credentials[0]);
    valid["storage"]["secret_access_key"] = json!(credentials[1]);
    valid["storage"]["session_token"] = json!(credentials[2]);
    let valid_bytes = serde_json::to_vec(&valid).unwrap();
    let mut actor = valid.clone();
    actor["protocol_version"] = json!(2);
    actor["snapshot_versions"] = json!([0, 1]);
    actor.as_object_mut().unwrap().remove("snapshot_version");
    let actor_bytes = serde_json::to_vec(&actor).unwrap();

    let mut oversized = valid_bytes.clone();
    oversized.resize(1024 * 1024 + 1, b' ');
    let mut concatenated = valid_bytes.clone();
    concatenated.extend_from_slice(&valid_bytes);
    let mut trailing = actor_bytes.clone();
    trailing.extend_from_slice(b" trailing garbage");
    let mut unknown = valid.clone();
    unknown["protocol_version"] = json!(3);
    let mut overflowing = valid.clone();
    overflowing["protocol_version"] = json!(256);

    for (name, input, protocol_version) in [
        ("empty", Vec::new(), 1),
        ("oversized", oversized, 1),
        ("concatenated", concatenated, 1),
        ("trailing garbage", trailing, 1),
        ("unknown protocol", serde_json::to_vec(&unknown).unwrap(), 1),
        (
            "overflowing protocol",
            serde_json::to_vec(&overflowing).unwrap(),
            1,
        ),
    ] {
        let response = run_executor_bytes(&input, &credentials);
        assert_eq!(response["status"], "error", "{name}: {response}");
        assert_eq!(response["code"], "invalid_request", "{name}: {response}");
        assert_eq!(
            response["protocol_version"], protocol_version,
            "{name}: {response}"
        );
    }
    let oversized = run_executor_bytes(&vec![b' '; 2 * 1024 * 1024], &credentials);
    assert!(oversized["message"].as_str().unwrap().contains("1 MiB"));
}

fn batch(ids: &[i64], amounts: &[i64]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int64Array::from(amounts.to_vec())),
        ],
    )
    .expect("valid fixture batch")
}
