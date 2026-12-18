//! Contract checks for the private COUNT receiver image, its PR gate and the gate script (run
//! against a stub container engine: no real engine, registry or network is used).
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

fn manifest() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: PathBuf) -> String {
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";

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
fn the_gate_script_is_executable() {
    let mode = std::fs::metadata(manifest().join("scripts/image-gate.sh"))
        .unwrap()
        .permissions()
        .mode();
    assert_ne!(
        mode & 0o111,
        0,
        "image-gate.sh must be executable (mode {mode:o})"
    );
    // CI runs it directly, so the committed (index) mode must be 100755 too.
    let out = Command::new("git")
        .args(["ls-files", "-s", "--", "scripts/image-gate.sh"])
        .current_dir(manifest())
        .output()
        .unwrap();
    let listed = String::from_utf8(out.stdout).unwrap();
    assert!(listed.starts_with("100755 "), "index mode: {listed:?}");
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

const STUB_ENGINE: &str = r#"#!/usr/bin/env bash
echo "$*" >> "$STUB_DIR/calls"
case "$1 $2" in
  "buildx build") exit 0 ;;
  "image inspect")
    case "$4" in
      *'.Os}}/'*) echo "${STUB_PLATFORM:-linux/amd64}" ;;
      *revision*) echo "$STUB_COMMIT" ;;
      *.Config.User*) echo receiver ;;
      *Entrypoint*) echo '["axon-orders-revenue","--authorized-handoff"]nullnull' ;;
      *.Config.Env*) echo '["PATH=/usr/bin"]' ;;
      *) echo sha256:stub ;;
    esac ;;
  run*)
    if [[ "$*" == *--entrypoint* ]]; then exit 0; fi
    [[ -z "${STUB_ACCEPTS:-}" ]] || exit 0
    [[ "$*" == *HTTPS_PROXY* ]] && echo "authorized handoff requires direct loopback transport" >&2 \
      || echo "No such file or directory (os error 2)" >&2
    exit 1 ;;
  *) exit 1 ;;
esac
"#;

/// Runs a copy of the gate inside a throwaway git checkout. `commit` is the --commit argument;
/// `None` means the checkout's real HEAD. `dirty` edits a tracked file first.
fn gate(
    extra: &[(&str, &str)],
    commit: Option<&str>,
    dirty: bool,
) -> (i32, String, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    let scripts = repo.join("dist-exec/crates/orders-revenue/scripts");
    std::fs::create_dir_all(&scripts).unwrap();
    std::fs::copy(
        manifest().join("scripts/image-gate.sh"),
        scripts.join("image-gate.sh"),
    )
    .unwrap();
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    std::fs::write(repo.join("tracked.txt"), "x\n").unwrap();
    git(&["init", "-q"]);
    git(&["add", "."]);
    git(&["commit", "-q", "-m", "x"]);
    let head = git(&["rev-parse", "HEAD"]);
    if dirty {
        std::fs::write(repo.join("tracked.txt"), "changed\n").unwrap();
    }
    let engine = dir.path().join("engine");
    std::fs::write(&engine, STUB_ENGINE).unwrap();
    std::fs::set_permissions(&engine, std::fs::Permissions::from_mode(0o755)).unwrap();
    let commit = commit.unwrap_or(&head);
    let mut cmd = Command::new("bash");
    cmd.arg(scripts.join("image-gate.sh"))
        .args(["--engine"])
        .arg(&engine)
        .args(["--commit", commit, "--receipt"])
        .arg(dir.path().join("receipt.json"))
        .env_clear()
        .env("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin")
        .env("STUB_DIR", dir.path())
        .env("STUB_COMMIT", commit);
    for (k, v) in extra {
        cmd.env(k, v);
    }
    let out = cmd.output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.code().unwrap_or(-1), text, dir)
}

#[test]
fn the_gate_builds_amd64_locally_smoke_tests_and_never_publishes() {
    let (code, text, dir) = gate(&[], None, false);
    assert_eq!(code, 0, "{text}");
    assert!(
        text.contains("ok: missing staging profile") && text.contains("ok: proxy variable set")
    );
    let receipt: serde_json::Value =
        serde_json::from_str(&read(dir.path().join("receipt.json"))).unwrap();
    let calls = read(dir.path().join("calls"));
    assert!(
        calls.contains("buildx build --platform linux/amd64"),
        "{calls}"
    );
    assert!(
        calls.contains("--load")
            && calls.contains(&format!(
                "SOURCE_COMMIT={}",
                receipt["commit"].as_str().unwrap()
            ))
    );
    assert!(calls.contains("--network none"), "{calls}");
    for forbidden in ["push", "login", "tag ", "copy"] {
        assert!(!calls.contains(forbidden), "{forbidden}: {calls}");
    }
    assert_eq!(receipt["platform"], "linux/amd64");
    assert_eq!(receipt["published"], false);
}

#[test]
fn the_gate_fails_on_a_wrong_platform_a_bad_commit_a_missing_engine_or_a_receiver_that_starts() {
    let (code, text, _) = gate(&[("STUB_PLATFORM", "linux/arm64")], None, false);
    assert_eq!(code, 1, "{text}");
    assert!(text.contains("expected linux/amd64"), "{text}");
    let (code, text, _) = gate(&[("STUB_ACCEPTS", "1")], None, false);
    assert_eq!(code, 1, "{text}");
    assert!(text.contains("expected a refusal"), "{text}");
    let (code, _, _) = gate(&[], Some("main"), false);
    assert_eq!(code, 2);
    // A well-formed sha that is not the checkout's HEAD (e.g. a PR head vs a merge checkout).
    let (code, text, dir) = gate(&[], Some(COMMIT), false);
    assert_eq!(code, 2, "{text}");
    assert!(
        text.contains("checkout HEAD") && !dir.path().join("calls").exists(),
        "{text}"
    );
    let (code, text, dir) = gate(&[], None, true);
    assert_eq!(code, 2, "{text}");
    assert!(
        text.contains("tracked changes") && !dir.path().join("calls").exists(),
        "{text}"
    );
    let head = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(manifest())
        .output()
        .unwrap();
    let head = String::from_utf8(head.stdout).unwrap().trim().to_string();
    let out = Command::new("bash")
        .arg(manifest().join("scripts/image-gate.sh"))
        .args(["--engine", "no-such-engine", "--commit", &head])
        .env_clear()
        .env("PATH", "/usr/bin:/bin:/usr/local/bin:/opt/homebrew/bin")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3));
}
