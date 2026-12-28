//! `axon-front-door`: the coordinator service and its STOP control.
//!
//! - `serve`: the coordinator (`POST /v1/queries`), configured from the environment.
//! - `stop --owner NAME --reason TEXT`: sets `<OUTPUT_URI_PREFIX>_ops/stop.json`, then cancels
//!   (by CAS) the record of every execution with a running marker, and only then acknowledges:
//!   an acknowledged STOP is never followed by a publication. It exits non-zero (the STOP stays
//!   set) when an execution could not be confirmed closed.
//! - `resume`: clears it. `status`: prints it.
//!
//! A configuration that reaches anything but loopback endpoints and local stores is **hosted**:
//! every command refuses it unless `--allow-hosted`, `--spend-cap-usd`, `--stop-owner`,
//! `--bucket-allowlist` and the account id in the environment are all present (see
//! `axon_front_door::hosted`). Secrets come from the environment only and are never printed.
use std::sync::Arc;

use axon_front_door::deploy::{self, Reach};
use axon_front_door::hosted::{check_hosted, HostedGuardInput, HostedTarget};
use axon_front_door::{app, FrontDoor};
use axon_object_commit::StopRecordV1;
use clap::{Args, Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(about = "dist-exec coordinator front door and STOP control")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum Target {
    Cloudflare,
    AwsVm,
}

/// The hosted guard: required (all of it) whenever the configuration is not local.
#[derive(Args, Clone)]
struct Hosted {
    #[arg(long)]
    allow_hosted: bool,
    #[arg(long, value_enum)]
    hosted_target: Option<Target>,
    /// The hosted spend cap in USD: required for a hosted configuration (no default; $50 is the
    /// approved figure for the first hosted phase). It also caps the coordinator's global ledger.
    #[arg(long)]
    spend_cap_usd: Option<f64>,
    /// Who may set and clear STOP (free text, recorded).
    #[arg(long)]
    stop_owner: Option<String>,
    #[arg(long, value_delimiter = ',')]
    bucket_allowlist: Vec<String>,
}

#[derive(Subcommand)]
enum Command {
    /// Serve the coordinator.
    Serve {
        #[arg(long, hide = true)]
        private_export_bound: bool,
        #[command(flatten)]
        hosted: Hosted,
    },
    /// Refuse new queries and fence publication until resume. Executors refuse writes
    /// once they observe STOP. A dispatched write may still land after acknowledgement.
    /// Provider completion has no enforced deadline (quiesced_by is null).
    Stop {
        /// Emit one JSON acknowledgement on stdout.
        #[arg(long)]
        json: bool,
        #[arg(long)]
        owner: String,
        #[arg(long, default_value = "operator stop")]
        reason: String,
        #[command(flatten)]
        hosted: Hosted,
    },
    /// Clear the STOP record.
    Resume {
        #[command(flatten)]
        hosted: Hosted,
    },
    /// Print the STOP record.
    Status {
        #[command(flatten)]
        hosted: Hosted,
    },
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

/// Refuses a hosted reach unless every guard is present; `Some(guard)` for a hosted run.
fn guard(reach: &Reach, hosted: &Hosted) -> Result<Option<axon_front_door::HostedGuard>, String> {
    if !reach.is_hosted() {
        return Ok(None);
    }
    let target = match hosted.hosted_target {
        Some(Target::Cloudflare) => HostedTarget::Cloudflare,
        Some(Target::AwsVm) => HostedTarget::AwsVm,
        None => {
            return Err(format!(
                "refusing: this configuration is hosted ({}); --hosted-target and every hosted \
                 guard are required",
                reach.hosted.join("; ")
            ))
        }
    };
    let input = HostedGuardInput {
        allow_hosted: hosted.allow_hosted,
        spend_cap_usd: hosted.spend_cap_usd,
        stop_owner: hosted.stop_owner.clone(),
        account_id: env(target.account_env()),
        bucket_allowlist: hosted.bucket_allowlist.clone(),
        buckets_in_use: reach.buckets.clone(),
    };
    match check_hosted(target, &input) {
        Ok(g) => {
            eprintln!(
                "hosted guard passed: target={:?} account={} spend_cap_usd={} stop_owner={} \
                 buckets={}",
                g.target,
                g.account,
                g.spend_cap_usd,
                g.stop_owner,
                g.buckets.join(",")
            );
            Ok(Some(g))
        }
        Err(missing) => Err(format!(
            "refusing: this configuration is hosted ({}); missing: {}",
            reach.hosted.join("; "),
            missing.join("; ")
        )),
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    // Stores are built from the AWS_* settings the classification reads; refuse any other.
    let unapplied = deploy::unapplied_aws_settings(std::env::vars());
    if !unapplied.is_empty() {
        return Err(format!(
            "refusing: unsupported AWS_* settings (they would change the store's effective \
             configuration unclassified): {}",
            unapplied.join(", ")
        )
        .into());
    }
    match cli.command {
        Command::Serve {
            hosted,
            private_export_bound,
        } => {
            let tenants = std::env::var_os("AXON_TENANTS")
                .map(|raw| {
                    raw.into_string()
                        .map_err(|_| "invalid AXON_TENANTS encoding")
                })
                .transpose()?;
            if private_export_bound && tenants.is_some() {
                return Err("AXON_TENANTS is incompatible with private export".into());
            }
            let (mut config, reach, private_export) = if private_export_bound {
                let deadline: u64 = env("PRIVATE_EXPORT_DEADLINE_MS")
                    .ok_or("missing private export launch deadline")?
                    .parse()?;
                let remaining = deadline.saturating_sub(now_ms());
                if remaining == 0 || remaining > 900_000 {
                    return Err("invalid private export launch deadline".into());
                }
                // A separate OS thread enforces process exit even if a Tokio task is stuck.
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(remaining));
                    std::process::exit(0);
                });
                let (config, reach, profile) = deploy::for_private_export(&env, deadline)?;
                (config, reach, Some(profile))
            } else {
                let (config, reach) = deploy::from_env(&env)?;
                (config, reach, None)
            };
            if let Some(g) = guard(&reach, &hosted)? {
                // The hosted spend cap bounds the global ledger; the stop owner is recorded.
                config.guard.global.max_usd = config.guard.global.max_usd.min(g.spend_cap_usd);
                config.stop_owner = Some(g.stop_owner);
            } else {
                config.stop_owner = hosted.stop_owner.clone();
            }
            axon_front_door::synthetic::freeze(&mut config).await?;
            let listen = env("LISTEN_ADDR").unwrap_or_else(|| "127.0.0.1:8090".into());
            let (max_running, max_queued, stop_poll) =
                (config.max_running, config.max_queued, config.stop_poll);
            let recover = match std::env::var_os("AXON_TENANT_RECOVERY") {
                None => false,
                Some(v) if v == "1" && tenants.is_some() => true,
                _ => return Err("AXON_TENANT_RECOVERY requires 1 and a tenant policy".into()),
            };
            let door = match tenants {
                Some(policy) => FrontDoor::with_tenant_options(
                    config,
                    &policy,
                    &env("LEAF_SHARED_SECRET").ok_or("missing leaf credential")?,
                    recover,
                )?,
                None => FrontDoor::with_private_export(config, private_export),
            };
            let listener = tokio::net::TcpListener::bind(&listen).await?;
            eprintln!(
                "axon-front-door listening on {} (max_running={} max_queued={} stop poll {} ms; \
                 secrets from the environment, never logged)",
                listener.local_addr()?,
                max_running,
                max_queued,
                stop_poll.as_millis()
            );
            tokio::spawn(door.clone().watch_stop());
            let shutdown = async {
                #[cfg(unix)]
                {
                    let mut term =
                        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                            .expect("SIGTERM handler");
                    tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
                }
                #[cfg(not(unix))]
                {
                    let _ = tokio::signal::ctrl_c().await;
                }
            };
            axum::serve(listener, app(Arc::clone(&door)))
                .with_graceful_shutdown(shutdown)
                .await?;
            // Shutting down: nothing this process started may publish afterwards.
            let n = door.cancel_all("stopped: the coordinator is shutting down");
            if n > 0 {
                eprintln!("shutdown: cancelled {n} running executions");
            }
            Ok(())
        }
        Command::Stop {
            json,
            owner,
            reason,
            hosted,
        } => {
            let (root, store, reach) = deploy::output_only(&env)?;
            guard(&reach, &hosted)?;
            let record = StopRecordV1::new_install(owner, reason, now_ms());
            axon_object_commit::set_stop(store.as_ref(), &root, &record).await?;
            eprintln!("STOP set: {}", record.describe());
            // The fence: every execution marked running is closed before the acknowledgement.
            let report = axon_object_commit::fence_running(
                store.as_ref(),
                &root,
                &axon_object_commit::clock::SystemClock,
                &format!("stopped: {}", record.describe()),
            )
            .await?;
            eprintln!(
                "fenced: {} cancelled, {} already terminal, {} tombstoned before start",
                report.cancelled.len(),
                report.terminal.len(),
                report.tombstoned.len()
            );
            if !report.is_complete() {
                for (id, why) in &report.failed {
                    eprintln!("not confirmed closed: {id}: {why}");
                }
                return Err(format!(
                    "STOP is set but {} executions could not be confirmed closed; run stop again",
                    report.failed.len()
                )
                .into());
            }
            if !record.is_current_install(store.as_ref(), &root).await? {
                return Err(
                    "STOP changed during the fence; run stop again to acknowledge it".into(),
                );
            }
            let ack = serde_json::json!({
                "acknowledged_at_ms": now_ms(), "quiesced_by": null, "publication_fenced": true,
                "fence": report,
            });
            if json {
                println!("{ack}");
            } else {
                println!("STOP acknowledged: {ack}");
            }
            Ok(())
        }
        Command::Resume { hosted } => {
            let (root, store, reach) = deploy::output_only(&env)?;
            guard(&reach, &hosted)?;
            axon_object_commit::clear_stop(store.as_ref(), &root).await?;
            println!("STOP cleared");
            Ok(())
        }
        Command::Status { hosted } => {
            let (root, store, reach) = deploy::output_only(&env)?;
            guard(&reach, &hosted)?;
            match axon_object_commit::read_stop(store.as_ref(), &root).await? {
                Some(record) => println!("stopped: {}", record.describe()),
                None => println!("running"),
            }
            Ok(())
        }
    }
}
