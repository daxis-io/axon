#![cfg(unix)]

mod support;

use axon_object_commit::checksum::sha256_hex;
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::{collections::BTreeMap, net::SocketAddr, path::Path, process::Stdio, time::Duration};
use support::{hosted_fixture, private_dir, write_profile, QUERY_BEARER};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn receiver(file: &Path, sha: &str, config: &BTreeMap<&str, String>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_axon-orders-revenue"));
    command
        .arg("--authorized-handoff")
        .arg(file)
        .arg(sha)
        .env_clear()
        .envs(config)
        .kill_on_drop(true)
        .stdout(Stdio::piped());
    command
}

async fn start(mut command: Command) -> Result<(Child, String)> {
    let mut child = command.spawn()?;
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut address = String::new();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut address)).await??;
    let address: SocketAddr = address.trim().parse()?;
    assert!(address.ip().is_loopback());
    Ok((
        child,
        format!("http://{address}/private/v1/count-readiness"),
    ))
}

#[tokio::test]
async fn count_readiness_binds_paired_receiver_processes() -> Result<()> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .build()?;
    let dirs = [private_dir()?, private_dir()?];
    let launches = [Uuid::new_v4().to_string(), Uuid::new_v4().to_string()];
    let bearers = ["d".repeat(64), "e".repeat(64)];
    let mut processes = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        let (mut profile, config) = hosted_fixture(dir.path())?;
        let query_bearer_sha = profile["bearer_sha256"].as_str().unwrap().to_owned();
        profile["readiness"] = json!({
            "launch_id": launches[i],
            "bearer_sha256": query_bearer_sha,
        });
        let file = dir.path().join("profile.json");
        let rejected_sha = write_profile(&file, &profile)?;
        let rejected = tokio::time::timeout(
            Duration::from_secs(10),
            receiver(&file, &rejected_sha, &config).output(),
        )
        .await??;
        assert!(!rejected.status.success());
        assert!(rejected.stdout.is_empty());
        let stderr = String::from_utf8(rejected.stderr)?;
        assert!(
            stderr.contains("invalid COUNT readiness startup configuration"),
            "{stderr}"
        );
        // The existing local test store can initialize its control directory before refusal.
        let control = dir.path().join("control");
        if control.exists() {
            assert!(std::fs::read_dir(control)?.next().is_none());
        }
        assert!(!dir.path().join("missing-source").exists());
        assert!(!dir
            .path()
            .join(format!(".{query_bearer_sha}.used"))
            .exists());

        profile["readiness"]["bearer_sha256"] = json!(sha256_hex(bearers[i].as_bytes()));
        let sha = write_profile(&file, &profile)?;
        let (process, endpoint) = start(receiver(&file, &sha, &config)).await?;
        processes.push((file, sha, config, process, endpoint));
    }
    assert_ne!(processes[0].3.id(), processes[1].3.id());

    let send = |endpoint: &str, bearer: Option<&str>, body: &Value| {
        let request = client.post(endpoint).json(body);
        match bearer {
            Some(bearer) => request.bearer_auth(bearer).send(),
            None => request.send(),
        }
    };
    let mut boots = Vec::new();
    for (i, (file, sha, config, process, endpoint)) in processes.iter_mut().enumerate() {
        let ask = json!({"role": "coordinator", "launch_id": launches[i]});
        let response = send(endpoint, Some(&bearers[i]), &ask).await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[reqwest::header::CACHE_CONTROL],
            "no-store"
        );
        let boot: Value = response.json().await?;
        assert_eq!(boot["launch"], ask);
        assert_eq!(boot["profile_sha256"], *sha);
        let boot_id = Uuid::parse_str(boot["boot_id"].as_str().unwrap())?;
        let repeat: Value = send(endpoint, Some(&bearers[i]), &ask)
            .await?
            .json()
            .await?;
        assert_eq!(boot, repeat);
        for bearer in [None, Some(QUERY_BEARER), Some(bearers[1 - i].as_str())] {
            let response = send(endpoint, bearer, &ask).await?;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
        }
        let crossed = json!({"role": "coordinator", "launch_id": launches[1 - i]});
        assert_eq!(
            send(endpoint, Some(&bearers[i]), &crossed).await?.status(),
            StatusCode::FORBIDDEN,
        );
        for invalid in [
            json!({"role": "executor", "launch_id": launches[i]}),
            json!({"role": "coordinator"}),
            json!({"launch_id": launches[i]}),
            json!({"role": "coordinator", "launch_id": launches[i], "boot_id": boot["boot_id"]}),
            json!({"role": "coordinator", "launch_id": "z".repeat(256)}),
        ] {
            assert_eq!(
                send(endpoint, Some(&bearers[i]), &invalid).await?.status(),
                StatusCode::UNPROCESSABLE_ENTITY,
            );
        }

        let pid = process.id().unwrap();
        process.kill().await?;
        let (restarted, endpoint) = start(receiver(file, sha, config)).await?;
        let next: Value = send(&endpoint, Some(&bearers[i]), &ask)
            .await?
            .json()
            .await?;
        assert_eq!(next["launch"], ask);
        assert_eq!(next["profile_sha256"], *sha);
        let next_id = Uuid::parse_str(next["boot_id"].as_str().unwrap())?;
        assert_ne!(next_id, boot_id);
        println!(
            "launch {} profile {sha}: PID {pid} boot {boot_id}; PID {} boot {next_id} after restart",
            launches[i],
            restarted.id().unwrap()
        );
        boots.push(boot_id);
    }
    assert_ne!(boots[0], boots[1]);
    Ok(())
}
