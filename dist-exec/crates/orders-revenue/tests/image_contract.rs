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
    for line in text.lines().filter(|l| !l.trim_start().starts_with('#')) {
        let lower = line.to_ascii_lowercase();
        for forbidden in [
            "--publish",
            " -p ",
            " -p=",
            "push",
            "login",
            "secret",
            "wrangler",
            "cloudflare",
            "deploy",
        ] {
            assert!(!lower.contains(forbidden), "{forbidden}: {line}");
        }
    }
}
