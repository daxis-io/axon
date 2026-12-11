//! The native executor starts with exactly the environment the hosted configuration produces:
//! `crates/front-door/worker/tools/hosted-native-env.mjs` fills `wrangler.hosted.toml`'s vars as
//! the hosted phase would, runs the Worker's own `NativeExecutor` class against a fake container
//! and prints the environment it starts the container with. This test starts the real binary with
//! that environment (only `LISTEN_ADDR` and the temporary directory changed) and checks that it
//! accepts it: a table prefix it allows without `ALLOW_ROOT_PREFIX`, and a usable output
//! configuration (`POST /v3/tasks` not disabled). No request touches a store: the stores' hosts
//! are placeholders and nothing here may reach a hosted account.
use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn hosted_native_env() -> serde_json::Map<String, serde_json::Value> {
    let tool = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../front-door/worker/tools/hosted-native-env.mjs"
    );
    let output = Command::new("node")
        .arg(tool)
        .output()
        .expect("node is required to evaluate the front door Worker's hosted environment");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn the_hosted_native_environment_starts_the_executor() {
    let env = hosted_native_env();
    // What the Worker gives the native executor: read-only control keys, a tier table prefix.
    assert_eq!(env["CONTROL_AWS_ACCESS_KEY_ID"], "control-ro-key");
    assert!(env.get("ALLOW_ROOT_PREFIX").is_none());
    assert!(env.get("COORDINATOR_SECRET").is_none());

    let work = tempfile::tempdir().unwrap();
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon-native-executor"));
    command
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("TMPDIR", work.path())
        .env("LISTEN_ADDR", format!("127.0.0.1:{port}"))
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (key, value) in &env {
        command.env(key, value.as_str().expect("string values"));
    }
    let mut executor = command.spawn().unwrap();
    let started = Instant::now();
    let up = loop {
        if let Some(status) = executor.try_wait().unwrap() {
            let mut stderr = String::new();
            executor
                .stderr
                .take()
                .unwrap()
                .read_to_string(&mut stderr)
                .unwrap();
            panic!("the executor refused the hosted environment ({status}): {stderr}");
        }
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break true;
        }
        if started.elapsed() > Duration::from_secs(60) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    executor.kill().unwrap();
    executor.wait().unwrap();
    let mut stderr = String::new();
    executor
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(up, "the executor did not listen: {stderr}");
    assert!(
        !stderr.contains("disabled"),
        "the hosted output configuration must be usable: {stderr}"
    );
    for secret in ["leaf-secret", "control-ro-secret", "exchange-rw-secret"] {
        assert!(!stderr.contains(secret), "printed {secret}: {stderr}");
    }
}

/// The same environment with the bucket root as the table prefix (what the hosted configuration
/// held before) is refused at startup: the regression this test guards.
#[test]
fn a_bucket_root_table_prefix_is_refused_without_allow_root_prefix() {
    let mut env = hosted_native_env();
    env.insert(
        "TABLE_URI_PREFIX".into(),
        "r2://axon-dist-bench-fixtures/".into(),
    );
    let work = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon-native-executor"));
    command
        .env_clear()
        .env("TMPDIR", work.path())
        .env("LISTEN_ADDR", "127.0.0.1:0");
    for (key, value) in &env {
        command.env(key, value.as_str().unwrap());
    }
    let output = command.output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid TABLE_URI_PREFIX"));
}
