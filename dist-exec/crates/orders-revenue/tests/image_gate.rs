//! Explicit image-gate suite (feature `gate-suite`; not part of default `cargo test`). It needs
//! git, bash and the caller's tool PATH, and checks the checkout's committed file mode, so CI runs
//! it deliberately: `cargo test --locked -p axon-orders-revenue --features gate-suite --test image_gate`.
//! The container engine is a stub: no real engine, registry or network is used.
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

const STUB_ENGINE: &str = r#"#!/usr/bin/env bash
echo "$*" >> "$STUB_DIR/calls"
case "$1 $2" in
  "buildx build")
    # The build context is the last argument: record what the engine could see of it.
    ctx=${@: -1}
    (cd "$ctx" && find . -type f | sort) > "$STUB_DIR/context-files"
    echo "$ctx" > "$STUB_DIR/context-dir"
    cp "$ctx/crates/orders-revenue/Dockerfile" "$STUB_DIR/context-dockerfile"
    cp "$ctx/marker.txt" "$STUB_DIR/context-marker"
    exit 0 ;;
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
    # The opt-in binaries refuse as their real code does (no network, no socket, no profile).
    case "$*" in
      *"/usr/local/bin/axon-count-loopback"*)
        echo 'Error: "COUNT staging is disabled"' >&2; exit 1 ;;
      *"/usr/local/bin/axon-count-receiver-supervisor"*)
        case "$*" in
          *" ABC "*) echo "refusing: profile sha256 must be 64 lowercase hex digits" >&2 ;;
          *"0.0.0.0:9"*) echo "refusing: forwarder listen must be loopback with an explicit nonzero port" >&2 ;;
          *) echo "usage: axon-count-receiver-supervisor <profile-sha256> <launch-id> <forwarder-listen>" >&2 ;;
        esac
        exit 1 ;;
      *"/usr/local/bin/axon-count-receiver-exec"*)
        if [[ "$*" == *readiness* ]]; then
          echo "refusing: readiness input must be one 64-digit lowercase hex bearer" >&2; exit 2
        fi
        n=$(wc -c | tr -d ' ')
        if [[ "$n" -gt 65536 ]]; then echo "refusing: profile input exceeds 65536 bytes" >&2; exit 2; fi
        echo "refusing: supervisor control socket unavailable: No such file or directory" >&2; exit 2 ;;
    esac
    if [[ "$*" == *--entrypoint* ]]; then exit 0; fi
    [[ -z "${STUB_ACCEPTS:-}" ]] || exit 0
    # An engine failure, not a receiver diagnostic.
    [[ -z "${STUB_ENGINE_ERROR:-}" ]] || { echo "docker: Error response from daemon: boom" >&2; exit 125; }
    if [[ "$*" == *HTTPS_PROXY* ]]; then
      echo "Error: \"authorized handoff requires direct loopback transport\"" >&2
    elif [[ "$*" == *0000000000000000000000000000000000000000000000000000000000000000* ]]; then
      echo "Error: Os { code: 2, kind: NotFound, message: \"No such file or directory\" }" >&2
    else
      echo "Error: Error(\"EOF while parsing a value\", line: 1, column: 0)" >&2
    fi
    exit 1 ;;
  *) exit 1 ;;
esac
"#;

struct Gate {
    code: i32,
    text: String,
    dir: tempfile::TempDir,
}

#[derive(Default)]
struct Setup<'a> {
    /// --commit argument; `None` = the checkout's real HEAD.
    commit: Option<&'a str>,
    /// Edit a tracked file first.
    dirty: bool,
    /// Add untracked and ignored files first.
    inject: bool,
    /// Add a local info/attributes export-ignore and a replacement commit for HEAD.
    adversarial: bool,
    /// Run from a linked worktree (separate git dir and common dir).
    linked_worktree: bool,
    extra_env: Vec<(&'a str, &'a str)>,
    extra_args: Vec<&'a str>,
}

const TRACKED_DOCKERFILE_MARKER: &str = "committed Dockerfile\n";

/// Runs a copy of the gate inside a throwaway git checkout laid out like the real one (the
/// receiver Dockerfile and ignore files are committed; `.cargo/config.toml` is tracked), with
/// the caller's PATH and a stub engine.
fn gate(setup: Setup) -> Gate {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    let exec = repo.join("dist-exec");
    let scripts = exec.join("crates/orders-revenue/scripts");
    std::fs::create_dir_all(&scripts).unwrap();
    std::fs::create_dir_all(exec.join(".cargo")).unwrap();
    std::fs::write(exec.join(".cargo/config.toml"), "# tracked\n").unwrap();
    std::fs::write(exec.join("marker.txt"), "committed marker\n").unwrap();
    std::fs::write(repo.join(".gitignore"), "ignored.txt\n").unwrap();
    for name in ["Dockerfile", "Dockerfile.dockerignore"] {
        std::fs::copy(
            manifest().join(name),
            exec.join("crates/orders-revenue").join(name),
        )
        .unwrap();
    }
    std::fs::write(
        exec.join("crates/orders-revenue/Dockerfile"),
        format!(
            "{TRACKED_DOCKERFILE_MARKER}{}",
            read(manifest().join("Dockerfile"))
        ),
    )
    .unwrap();
    std::fs::copy(
        manifest().join("../../.dockerignore"),
        exec.join(".dockerignore"),
    )
    .unwrap();
    std::fs::copy(
        manifest().join("scripts/image-gate.sh"),
        scripts.join("image-gate.sh"),
    )
    .unwrap();
    std::fs::write(repo.join("tracked.txt"), "x\n").unwrap();
    let git_in = |cwd: &Path, args: &[&str]| {
        let out = Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .current_dir(cwd)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    };
    let git = |args: &[&str]| git_in(&repo, args);
    git(&["init", "-q"]);
    git(&["add", "."]);
    git(&["commit", "-q", "-m", "x"]);
    let head = git(&["rev-parse", "HEAD"]);
    let mut checkout = repo.clone();
    let mut host_env: Vec<(String, String)> = Vec::new();
    if setup.linked_worktree {
        git(&["branch", "other"]);
        checkout = dir.path().join("linked");
        git(&["worktree", "add", "-q", checkout.to_str().unwrap(), "other"]);
    }
    if setup.adversarial {
        // Local-only metadata that a naive `git archive` in this repository would honour.
        let common = git(&["rev-parse", "--path-format=absolute", "--git-common-dir"]);
        std::fs::create_dir_all(format!("{common}/info")).unwrap();
        std::fs::write(
            format!("{common}/info/attributes"),
            "* export-ignore\nmarker.txt export-ignore\nDockerfile export-ignore\n",
        )
        .unwrap();
        // A replacement for the HEAD commit whose tree carries tampered build inputs.
        std::fs::write(exec.join("marker.txt"), "TAMPERED marker\n").unwrap();
        std::fs::write(
            exec.join("crates/orders-revenue/Dockerfile"),
            "FROM scratch # TAMPERED\n",
        )
        .unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-q", "-m", "tampered"]);
        let evil = git(&["rev-parse", "HEAD"]);
        git(&["reset", "-q", "--hard", &head]);
        git(&["replace", "-f", &head, &evil]);
        // Config-driven attribute files: a global/system core.attributesFile and the XDG default
        // that a `git archive` run with the caller's environment would honour.
        let attrs = dir.path().join("host-attributes");
        std::fs::write(&attrs, "* export-ignore\n").unwrap();
        let config = dir.path().join("host-gitconfig");
        std::fs::write(
            &config,
            format!("[core]\n\tattributesFile = {}\n", attrs.display()),
        )
        .unwrap();
        std::fs::create_dir_all(dir.path().join("xdg/git")).unwrap();
        std::fs::write(dir.path().join("xdg/git/attributes"), "* export-ignore\n").unwrap();
        host_env = vec![
            ("GIT_CONFIG_GLOBAL".into(), config.display().to_string()),
            ("GIT_CONFIG_SYSTEM".into(), config.display().to_string()),
            ("HOME".into(), dir.path().display().to_string()),
            (
                "XDG_CONFIG_HOME".into(),
                dir.path().join("xdg").display().to_string(),
            ),
        ];
    }
    if setup.dirty {
        std::fs::write(checkout.join("tracked.txt"), "changed\n").unwrap();
    }
    let exec = checkout.join("dist-exec");
    if setup.inject {
        std::fs::write(exec.join("untracked.txt"), "u\n").unwrap();
        std::fs::write(exec.join("ignored.txt"), "i\n").unwrap();
        std::fs::write(
            exec.join(".cargo/injected.toml"),
            "[build]\nrustflags=['-Cevil']\n",
        )
        .unwrap();
    }
    let engine = dir.path().join("engine");
    std::fs::write(&engine, STUB_ENGINE).unwrap();
    std::fs::set_permissions(&engine, std::fs::Permissions::from_mode(0o755)).unwrap();
    let commit = setup.commit.unwrap_or(&head);
    let mut cmd = Command::new("bash");
    cmd.arg(exec.join("crates/orders-revenue/scripts/image-gate.sh"))
        .arg("--engine")
        .arg(&engine)
        .args(["--commit", commit, "--receipt"])
        .arg(dir.path().join("receipt.json"))
        .args(&setup.extra_args)
        .env("STUB_DIR", dir.path())
        .env("STUB_COMMIT", commit);
    for (k, v) in &host_env {
        cmd.env(k, v);
    }
    for (k, v) in &setup.extra_env {
        cmd.env(k, v);
    }
    let out = cmd.output().unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    Gate {
        code: out.status.code().unwrap_or(-1),
        text,
        dir,
    }
}

#[test]
fn the_gate_builds_amd64_locally_smoke_tests_and_never_publishes() {
    let g = gate(Setup::default());
    assert_eq!(g.code, 0, "{}", g.text);
    assert!(
        g.text.contains("ok: missing staging profile") && g.text.contains("ok: proxy variable set")
    );
    assert!(g.text.contains("ok: wrong arity"), "{}", g.text);
    let receipt: serde_json::Value =
        serde_json::from_str(&read(g.dir.path().join("receipt.json"))).unwrap();
    let calls = read(g.dir.path().join("calls"));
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
fn the_build_context_is_the_committed_tree_only_and_is_cleaned_up() {
    let g = gate(Setup {
        inject: true,
        ..Default::default()
    });
    assert_eq!(g.code, 0, "{}", g.text);
    let files = read(g.dir.path().join("context-files"));
    // Tracked files are present (including tracked dotfiles the build needs).
    for kept in [
        "./.cargo/config.toml",
        "./.dockerignore",
        "./crates/orders-revenue/Dockerfile",
        "./crates/orders-revenue/Dockerfile.dockerignore",
    ] {
        assert!(files.lines().any(|l| l == kept), "missing {kept}: {files}");
    }
    // Untracked and ignored files the engine could otherwise pick up are absent.
    for leaked in ["untracked.txt", "ignored.txt", "injected.toml"] {
        assert!(
            !files.contains(leaked),
            "{leaked} reached the context: {files}"
        );
    }
    // The context is a private temp dir (not the checkout), removed afterwards.
    let ctx = PathBuf::from(read(g.dir.path().join("context-dir")).trim());
    assert!(
        !ctx.starts_with(g.dir.path().join("repo")),
        "{}",
        ctx.display()
    );
    assert!(!ctx.exists(), "temp context left behind: {}", ctx.display());
    let calls = read(g.dir.path().join("calls"));
    assert!(
        calls.contains(&format!(
            "-f {}/crates/orders-revenue/Dockerfile",
            ctx.display()
        )),
        "{calls}"
    );
}

#[test]
fn the_gate_fails_on_a_wrong_platform_a_receiver_that_starts_or_an_engine_failure() {
    let g = gate(Setup {
        extra_env: vec![("STUB_PLATFORM", "linux/arm64")],
        ..Default::default()
    });
    assert_eq!(g.code, 1, "{}", g.text);
    assert!(g.text.contains("expected linux/amd64"), "{}", g.text);
    let g = gate(Setup {
        extra_env: vec![("STUB_ACCEPTS", "1")],
        ..Default::default()
    });
    assert_eq!(g.code, 1, "{}", g.text);
    assert!(g.text.contains("expected a refusal"), "{}", g.text);
    // A docker failure is not a receiver diagnostic and must not satisfy the smoke checks.
    let g = gate(Setup {
        extra_env: vec![("STUB_ENGINE_ERROR", "1")],
        ..Default::default()
    });
    assert_eq!(g.code, 1, "{}", g.text);
    assert!(g.text.contains("missing 'No such file'"), "{}", g.text);
}

#[test]
fn the_gate_refuses_a_mislabeled_or_dirty_checkout_a_bad_sha_and_a_missing_engine() {
    let g = gate(Setup {
        commit: Some("main"),
        ..Default::default()
    });
    assert_eq!(g.code, 2, "{}", g.text);
    // A well-formed sha that is not the checkout's HEAD (e.g. a PR head vs a merge checkout).
    let g = gate(Setup {
        commit: Some(COMMIT),
        ..Default::default()
    });
    assert_eq!(g.code, 2, "{}", g.text);
    assert!(
        g.text.contains("checkout HEAD") && !g.dir.path().join("calls").exists(),
        "{}",
        g.text
    );
    let g = gate(Setup {
        dirty: true,
        ..Default::default()
    });
    assert_eq!(g.code, 2, "{}", g.text);
    assert!(
        g.text.contains("tracked changes") && !g.dir.path().join("calls").exists(),
        "{}",
        g.text
    );
    let out = Command::new("bash")
        .arg(manifest().join("scripts/image-gate.sh"))
        .args(["--engine", "no-such-engine", "--commit", COMMIT])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3));
}

#[test]
fn local_attributes_and_replacement_objects_cannot_change_the_build_inputs() {
    for linked_worktree in [false, true] {
        let g = gate(Setup {
            adversarial: true,
            linked_worktree,
            ..Default::default()
        });
        assert_eq!(g.code, 0, "linked={linked_worktree}: {}", g.text);
        // The build inputs are the original commit's: not export-ignored, not the replacement.
        assert_eq!(
            read(g.dir.path().join("context-marker")),
            "committed marker\n"
        );
        let dockerfile = read(g.dir.path().join("context-dockerfile"));
        assert!(
            dockerfile.starts_with(TRACKED_DOCKERFILE_MARKER),
            "{dockerfile}"
        );
        assert!(!dockerfile.contains("TAMPERED"));
        let files = read(g.dir.path().join("context-files"));
        assert!(
            files.contains("./crates/orders-revenue/Dockerfile.dockerignore"),
            "{files}"
        );
        let receipt: serde_json::Value =
            serde_json::from_str(&read(g.dir.path().join("receipt.json"))).unwrap();
        assert_eq!(receipt["tree"].as_str().unwrap().len(), 40);
    }
}

#[test]
fn the_baseline_gate_runs_from_a_linked_worktree_and_checks_free_disk_before_building() {
    let g = gate(Setup {
        linked_worktree: true,
        inject: true,
        ..Default::default()
    });
    assert_eq!(g.code, 0, "{}", g.text);
    let g = gate(Setup {
        extra_args: vec!["--min-free-gib", "999999999"],
        ..Default::default()
    });
    assert_eq!(g.code, 4, "{}", g.text);
    assert!(
        g.text.contains("GiB free") && !g.dir.path().join("calls").exists(),
        "{}",
        g.text
    );
}
