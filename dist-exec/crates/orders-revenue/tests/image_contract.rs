//! File-content contract checks for the private COUNT receiver image and its PR workflow. They
//! read tracked files only (no git, bash, engine or PATH), so default `cargo test` can run them.
//! The gate script's behaviour is in the explicit `image_gate` suite (feature `gate-suite`).
use std::path::{Path, PathBuf};

fn manifest() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: PathBuf) -> String {
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn the_dockerfile_pins_bases_runs_non_root_and_bakes_in_no_secret() {
    let text = read(manifest().join("Dockerfile"));
    let executor = read(manifest().join("../native-executor/Dockerfile"));
    for from in executor.lines().filter(|l| l.starts_with("FROM ")) {
        let pin = from.split_whitespace().nth(1).unwrap();
        assert!(
            text.contains(pin),
            "base pin {pin} differs from the executor image"
        );
    }
    for required in [
        "cargo build --locked --release -p axon-orders-revenue",
        "ARG SOURCE_COMMIT",
        "^[0-9a-f]{40}$",
        "org.opencontainers.image.revision=\"$SOURCE_COMMIT\"",
        "USER receiver",
        "ENTRYPOINT [\"axon-orders-revenue\", \"--authorized-handoff\"]",
    ] {
        assert!(text.contains(required), "Dockerfile lacks {required:?}");
    }
    for line in text.lines().filter(|l| !l.trim_start().starts_with('#')) {
        let upper = line.to_ascii_uppercase();
        assert!(
            !line.starts_with("EXPOSE") && !line.starts_with("CMD"),
            "{line}"
        );
        assert!(
            !upper.contains("SECRET") && !upper.contains("TOKEN") && !upper.contains("PASSWORD"),
            "{line}"
        );
        assert!(
            !upper.starts_with("ENV ") || !upper.contains("PROXY"),
            "{line}"
        );
    }
    let rules = |text: String| -> Vec<String> {
        text.lines()
            .filter(|l| !l.starts_with('#'))
            .map(String::from)
            .collect()
    };
    assert_eq!(
        rules(read(manifest().join("Dockerfile.dockerignore"))),
        rules(read(manifest().join("../../.dockerignore"))),
        "keep the two dockerignore files in sync"
    );
}

#[test]
fn the_pr_workflow_builds_without_publishing_and_the_tag_workflow_is_unchanged() {
    let text = read(manifest().join("../../../.github/workflows/count-receiver-image.yml"));
    for required in [
        "pull_request:",
        "permissions:\n  contents: read\n",
        "runs-on: ubuntu-24.04",
        "docker/setup-buildx-action@v3",
        "image-gate.sh",
        "cargo test --locked -p axon-orders-revenue --features gate-suite --test image_gate",
        "toolchain: 1.95.0",
        "--min-free-gib 20",
        "persist-credentials: false",
        "ref: ${{ github.event.pull_request.head.sha }}",
    ] {
        assert!(text.contains(required), "workflow lacks {required:?}");
    }
    for line in text.lines().filter(|l| !l.trim_start().starts_with('#')) {
        let upper = line.to_ascii_uppercase();
        for forbidden in [
            "--PUSH",
            "LOGIN",
            "SECRETS.",
            "PACKAGES:",
            "CLOUDFLARE",
            "WRANGLER",
            "GHCR",
            "TAGS:",
        ] {
            assert!(!upper.contains(forbidden), "{forbidden}: {line}");
        }
    }
    let tags = read(manifest().join("../../../.github/workflows/dist-exec-images.yml"));
    assert!(!tags.contains("orders-revenue") && !tags.contains("count-receiver"));
}

#[test]
fn the_workflow_invokes_the_script_by_a_direct_path_that_exists() {
    let text = read(manifest().join("../../../.github/workflows/count-receiver-image.yml"));
    let call = "dist-exec/crates/orders-revenue/scripts/image-gate.sh";
    assert!(
        text.contains(&format!("{call} \\")),
        "workflow call changed"
    );
    assert!(manifest().join("../../..").join(call).is_file());
}

#[test]
fn the_guest_smoke_is_offline_unpublished_and_never_pushes() {
    let text = read(manifest().join("scripts/guest-smoke.sh"));
    for required in [
        "--network none",
        "--read-only",
        "--entrypoint /usr/local/bin/axon-count-receiver-supervisor",
        "/usr/local/bin/axon-count-receiver-exec",
        // The engine is configurable (`engine=docker`), so the stop is `"$engine" stop -t <grace>`:
        // a SIGTERM to PID 1 with a bounded grace period before the engine's own kill.
        "\"$engine\" stop -t 60",
        "inspect -f '{{.State.ExitCode}}'",
        "--cap-drop ALL",
    ] {
        assert!(text.contains(required), "guest smoke lacks {required:?}");
    }
    // Publishing and networking are judged on the engine invocation only: a `-p` in `mkdir -p` is
    // not a published port. The run must have no network but none, no published ports and no
    // all-ports flag, whatever line-continuation layout the script uses.
    let runs: Vec<Vec<String>> = engine_invocations(&text)
        .into_iter()
        .filter(|argv| argv.iter().any(|token| token == "run"))
        .collect();
    assert_eq!(runs.len(), 1, "the smoke starts exactly one container");
    assert_no_publishing(&runs[0]);
    assert!(
        runs[0].iter().any(|token| token == "--read-only"),
        "the smoke run is not read-only"
    );
    for argv in engine_invocations(&text) {
        for forbidden in ["push", "login"] {
            assert!(
                !argv.iter().any(|token| token == forbidden),
                "an engine invocation uses {forbidden}: {argv:?}"
            );
        }
    }
    // Whole-script words that have no business in a no-push smoke, outside comments.
    for line in text.lines().filter(|l| !l.trim_start().starts_with('#')) {
        let lower = line.to_ascii_lowercase();
        for forbidden in ["--publish", "secret", "wrangler", "cloudflare", "deploy"] {
            assert!(!lower.contains(forbidden), "{forbidden}: {line}");
        }
    }
}

/// The shutdown proof reads the profile in a privileged process and fails closed. Its failure paths
/// (a nonzero byte, a short or long file, a missing or non-regular path, and a failing read, stat or
/// comparison) are exercised by the helper's own self-test, run here.
#[test]
fn the_profile_zero_check_fails_closed_on_every_failure_path() {
    let status = std::process::Command::new("bash")
        .arg(manifest().join("scripts/profile-zero-check.sh"))
        .arg("--self-test")
        .status()
        .expect("bash runs the profile zero-check self-test");
    assert!(status.success(), "the profile zero-check self-test failed");
    let smoke = read(manifest().join("scripts/guest-smoke.sh"));
    assert!(
        smoke.contains("PRIV=sudo profile_zeroed \"$ctl/profile.json\" \"$profile_bytes\""),
        "the smoke's shutdown proof must go through the privileged zero check"
    );
    assert!(
        !smoke.contains("tr -d '\\000'"),
        "the smoke must not read the profile through the caller's shell"
    );
}

/// The engine invocations in a script: each line that calls `"$engine"`, with its backslash
/// continuations joined, split into argv tokens. Other shell commands (mkdir, awk, sort) are not
/// included, so their flags are never read as engine flags.
fn engine_invocations(text: &str) -> Vec<Vec<String>> {
    let mut commands = Vec::new();
    let mut pending = String::new();
    let mut open = false;
    for line in text.lines().filter(|l| !l.trim_start().starts_with('#')) {
        if !open {
            if !line.contains("\"$engine\" ") {
                continue;
            }
            open = true;
        }
        let trimmed = line.trim_end();
        let continued = trimmed.ends_with('\\');
        pending.push_str(trimmed.trim_end_matches('\\'));
        pending.push(' ');
        if continued {
            continue;
        }
        commands.push(pending.split_whitespace().map(str::to_owned).collect());
        pending.clear();
        open = false;
    }
    commands
}

/// Fails if an engine run argv publishes any port or uses a host or all-ports network.
fn assert_no_publishing(argv: &[String]) {
    let network = argv
        .iter()
        .position(|token| token == "--network")
        .and_then(|index| argv.get(index + 1));
    assert_eq!(
        network.map(String::as_str),
        Some("none"),
        "the run is not on --network none: {argv:?}"
    );
    for token in argv {
        let publish = token == "-p"
            || token == "-P"
            || token.starts_with("--publish")
            || (token.starts_with("-p") && !token.starts_with("--"));
        assert!(!publish, "the run publishes a port: {token} in {argv:?}");
        assert!(
            !token.starts_with("--net=") && !token.starts_with("--network="),
            "the run sets a network inline: {token}"
        );
    }
}

/// A bounded fake-engine contract: the checks above see a real publish flag in an engine run, and
/// they ignore `-p` in ordinary shell commands. Nothing here runs an engine.
#[test]
fn the_publish_check_reads_engine_runs_and_ignores_shell_flags() {
    let sample = "mkdir -p \"$evidence\"\n\"$engine\" run -d --network none \\\n  -p 8080:80 --read-only image\n";
    let commands = engine_invocations(sample);
    assert_eq!(commands.len(), 1, "one engine invocation: {commands:?}");
    let run = &commands[0];
    assert!(
        run.iter().any(|token| token == "-p"),
        "the publish flag is seen: {run:?}"
    );
    let caught = std::panic::catch_unwind(|| assert_no_publishing(run));
    assert!(caught.is_err(), "a published port must fail the check");

    let shell_only = "mkdir -p \"$evidence\"\nsudo find \"$ctl\" -printf '%p'\n";
    assert!(engine_invocations(shell_only).is_empty());
}
