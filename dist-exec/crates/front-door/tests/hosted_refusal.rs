//! The binary refuses a hosted configuration unless every hosted guard is present, before it
//! serves or touches a store, and never prints a secret or a full account id. The all-guards
//! path is never run here (it would be a hosted run).
use std::process::Command;

const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";

fn hosted_env(cmd: &mut Command) -> &mut Command {
    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/config");
    cmd.env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("COORDINATOR_SECRET", "coordinator-secret-value")
        .env("LEAF_SHARED_SECRET", "leaf-secret-value")
        .env("TABLES", "fact=r2://bench-tables/fact/")
        .env("OUTPUT_URI_PREFIX", "r2://bench-out/run-1/")
        .env(
            "AWS_ENDPOINT",
            format!("https://{ACCOUNT}.r2.cloudflarestorage.com"),
        )
        .env("AWS_REGION", "auto")
        .env("AWS_ACCESS_KEY_ID", "placeholder-read-key")
        .env("AWS_SECRET_ACCESS_KEY", "placeholder-read-secret")
        .env(
            "OUTPUT_AWS_ENDPOINT",
            format!("https://{ACCOUNT}.r2.cloudflarestorage.com"),
        )
        .env("OUTPUT_AWS_ACCESS_KEY_ID", "placeholder-out-key")
        .env("OUTPUT_AWS_SECRET_ACCESS_KEY", "placeholder-out-secret")
        .env("LEAF_ENDPOINTS", "https://axon-scan-leaf.example.invalid")
        .env(
            "NATIVE_ENDPOINTS",
            "https://axon-front-door.example.invalid/native",
        )
        .env("PRICING_CONFIG", format!("{config}/pricing.json"))
        .env(
            "SPEND_GUARD_CONFIG",
            format!("{config}/spend-guard.hosted.json"),
        )
        // A port nothing else uses; a refusal never binds it.
        .env("LISTEN_ADDR", "127.0.0.1:1")
}

fn run(args: &[&str], account: Option<&str>) -> (bool, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon-front-door"));
    hosted_env(&mut cmd).args(args);
    if let Some(account) = account {
        cmd.env("CLOUDFLARE_ACCOUNT_ID", account);
    }
    let output = cmd.output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status.success(), text)
}

const ALL: [&str; 9] = [
    "--hosted-target",
    "cloudflare",
    "--allow-hosted",
    "--spend-cap-usd",
    "25",
    "--stop-owner",
    "ops-oncall",
    "--bucket-allowlist",
    "bench-tables,bench-out",
];

/// `ALL` without the flag at `index` (and its value).
fn without(index: usize) -> Vec<&'static str> {
    let width = if ALL[index] == "--allow-hosted" { 1 } else { 2 };
    let mut args = ALL.to_vec();
    args.drain(index..index + width);
    args
}

#[test]
fn every_command_refuses_a_hosted_configuration_without_every_guard() {
    for command in ["serve", "stop", "resume", "status"] {
        let mut base = vec![command];
        if command == "stop" {
            base.extend(["--owner", "ops-oncall"]);
        }
        // Nothing at all.
        let (ok, text) = run(&base, Some(ACCOUNT));
        assert!(!ok, "{command}: {text}");
        assert!(
            text.contains("refusing: this configuration is hosted"),
            "{command}: {text}"
        );
        // Each guard missing in turn (flags), and the account id missing from the environment.
        // The spend cap has no default: omitted, it is missing like the others.
        for index in [2, 3, 5, 7] {
            let mut args = base.clone();
            args.extend(without(index));
            let (ok, text) = run(&args, Some(ACCOUNT));
            assert!(!ok, "{command} without {}: {text}", ALL[index]);
            assert!(
                text.contains("missing:"),
                "{command} without {}: {text}",
                ALL[index]
            );
            if index == 3 {
                assert!(
                    text.contains("explicit positive spend cap"),
                    "{command}: no silent default: {text}"
                );
            }
        }
        for bad in ["0", "NaN", "inf"] {
            let mut args = base.clone();
            let mut capped = ALL.to_vec();
            capped[4] = bad;
            args.extend(capped);
            let (ok, text) = run(&args, Some(ACCOUNT));
            assert!(
                !ok && text.contains("spend cap"),
                "{command} cap {bad}: {text}"
            );
        }
        let mut args = base.clone();
        args.extend(ALL);
        let (ok, text) = run(&args, None);
        assert!(
            !ok && text.contains("CLOUDFLARE_ACCOUNT_ID"),
            "{command}: {text}"
        );
        // A bucket outside the allowlist.
        let mut args = base.clone();
        let mut narrow = ALL.to_vec();
        narrow[8] = "bench-tables";
        args.extend(narrow);
        let (ok, text) = run(&args, Some(ACCOUNT));
        assert!(!ok && text.contains("bench-out"), "{command}: {text}");
        // Never a secret, never the full account id.
        for (_, text) in [run(&base, Some(ACCOUNT)), run(&args, Some(ACCOUNT))] {
            for secret in [
                "coordinator-secret-value",
                "leaf-secret-value",
                "placeholder-read-secret",
                "placeholder-out-secret",
                ACCOUNT,
            ] {
                assert!(!text.contains(secret), "{command} printed {secret}: {text}");
            }
        }
    }
}

/// A `file:///` output with a real control bucket is hosted: STOP, resume and status write or
/// read that bucket, so they need the guard (classified from the store the command would use).
#[test]
fn a_file_output_with_a_real_control_bucket_needs_the_guard() {
    for command in ["stop", "resume", "status"] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon-front-door"));
        cmd.env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("OUTPUT_URI_PREFIX", "file:///tmp/axon-front-door-refusal/")
            .env("CONTROL_BUCKET", "axon-dist-bench-control")
            .env(
                "CONTROL_AWS_ENDPOINT",
                format!("https://{ACCOUNT}.r2.cloudflarestorage.com"),
            )
            .env("CONTROL_AWS_ACCESS_KEY_ID", "placeholder-control-key")
            .env(
                "CONTROL_AWS_SECRET_ACCESS_KEY",
                "placeholder-control-secret",
            )
            .env("CLOUDFLARE_ACCOUNT_ID", ACCOUNT)
            .arg(command);
        if command == "stop" {
            cmd.args(["--owner", "ops-oncall"]);
        }
        let output = cmd.output().unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.status.success(), "{command}: {text}");
        assert!(
            text.contains("refusing: this configuration is hosted")
                && text.contains("control store axon-dist-bench-control"),
            "{command}: {text}"
        );
        assert!(!text.contains(ACCOUNT) && !text.contains("placeholder-control-secret"));
    }
}

/// `AWS_ENDPOINT_URL_S3` wins over `AWS_ENDPOINT` when the store is built, so a loopback
/// `AWS_ENDPOINT` next to a real `AWS_ENDPOINT_URL_S3` reaches the real one: hosted.
#[test]
fn an_aws_endpoint_url_s3_override_is_classified_hosted() {
    let mut serve = Command::new(env!("CARGO_BIN_EXE_axon-front-door"));
    hosted_env(&mut serve)
        .env(
            "AWS_ENDPOINT_URL_S3",
            format!("https://{ACCOUNT}.r2.cloudflarestorage.com"),
        )
        .env("AWS_ENDPOINT", "http://127.0.0.1:9/s3")
        .env("OUTPUT_AWS_ENDPOINT", "http://127.0.0.1:9/s3")
        .env("LEAF_ENDPOINTS", "http://127.0.0.1:9/leaf")
        .env("NATIVE_ENDPOINTS", "http://127.0.0.1:9/native")
        .arg("serve");
    let output = serve.output().unwrap();
    let text = String::from_utf8_lossy(&output.stderr).to_string();
    assert!(!output.status.success(), "{text}");
    assert!(
        text.contains("refusing: this configuration is hosted") && text.contains("table store"),
        "{text}"
    );
    assert!(!text.contains("output store"), "{text}");
    assert!(!text.contains(ACCOUNT), "{text}");
}
