//! Static checks of the image pipeline, which this PR never runs: the GitHub Actions workflow
//! that builds and publishes both images to GHCR, and the guarded script that copies them to
//! Cloudflare's registry (its refusal paths and its dry run only; no registry is contacted).
use std::path::{Path, PathBuf};
use std::process::Command;

fn manifest() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn workflow() -> String {
    let path = manifest().join("../../../.github/workflows/dist-exec-images.yml");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

#[test]
fn the_images_workflow_is_tag_triggered_least_privilege_and_amd64() {
    let text = workflow();
    let lines: Vec<&str> = text.lines().map(str::trim_end).collect();
    // Trigger: tags dist-images/* only (no branch, PR or schedule trigger).
    let on = lines
        .iter()
        .position(|l| *l == "on:")
        .expect("an `on:` block");
    let jobs = lines.iter().position(|l| *l == "permissions:").unwrap();
    let trigger: Vec<&str> = lines[on + 1..jobs]
        .iter()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .collect();
    assert_eq!(
        trigger,
        ["push:", "tags:", "- 'dist-images/*'"],
        "{trigger:?}"
    );
    // Permissions: exactly contents read and packages write.
    let permissions: Vec<&str> = lines[jobs + 1..]
        .iter()
        .take_while(|l| l.starts_with("  "))
        .map(|l| l.trim())
        .collect();
    assert_eq!(permissions, ["contents: read", "packages: write"]);
    // No secret but the built-in GITHUB_TOKEN, and nothing Cloudflare.
    for (i, line) in lines.iter().enumerate() {
        if let Some(at) = line.find("secrets.") {
            assert!(
                line[at..].starts_with("secrets.GITHUB_TOKEN"),
                "line {}: {line}",
                i + 1
            );
        }
        let upper = line.to_ascii_uppercase();
        if !line.trim_start().starts_with('#') {
            assert!(
                !upper.contains("CLOUDFLARE") && !upper.contains("WRANGLER"),
                "line {}: {line}",
                i + 1
            );
        }
    }
    for required in [
        "runs-on: ubuntu-24.04",
        "timeout-minutes: 90",
        "docker/setup-buildx-action@v3",
        "registry: ghcr.io",
        "password: ${{ secrets.GITHUB_TOKEN }}",
        "--platform linux/amd64",
        "--push .",
        "IMAGE: ghcr.io/daxis-io/${{ matrix.image }}",
        "-t \"$IMAGE:$GITHUB_SHA\"",
        "image: axon-native-executor",
        "image: axon-front-door",
        "crate: native-executor",
        "crate: front-door",
        "actions/upload-artifact@v4",
        "df -h /",
        "persist-credentials: false",
    ] {
        assert!(text.contains(required), "the workflow lacks {required:?}");
    }
    // Both Dockerfiles it builds exist.
    for krate in ["native-executor", "front-door"] {
        assert!(manifest().join(format!("../{krate}/Dockerfile")).is_file());
    }
}

fn script() -> PathBuf {
    manifest().join("scripts/publish-images-to-cloudflare.sh")
}

const ACCOUNT: &str = "0123456789abcdef0123456789abcdef";
const COMMIT: &str = "eefc322509ffbf89207eea0a9ef075e97e6ef511";

/// Runs the script with a minimal environment (no registry tools on PATH, no logins).
fn run(args: &[&str], account: Option<&str>) -> (i32, String) {
    let mut cmd = Command::new("bash");
    cmd.arg(script())
        .args(args)
        .env_clear()
        .env("PATH", "/usr/bin:/bin");
    if let Some(account) = account {
        cmd.env("CLOUDFLARE_ACCOUNT_ID", account);
    }
    let out = cmd.output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

#[test]
fn the_publish_script_refuses_without_every_hosted_guard() {
    let all = [
        "--allow-hosted",
        "--spend-cap-usd",
        "50",
        "--stop-owner",
        "ops on-call (Ethan)",
        "--bucket-allowlist",
        "axon-dist-bench-fixtures,axon-dist-bench-exchange,axon-dist-bench-control",
        "--commit",
        COMMIT,
        "--dry-run",
    ];
    // Nothing at all: every guard listed.
    let (code, text) = run(&[], None);
    assert_eq!(code, 2, "{text}");
    for guard in [
        "--allow-hosted",
        "spend cap",
        "stop owner",
        "CLOUDFLARE_ACCOUNT_ID",
        "--commit",
        "bucket allowlist",
    ] {
        assert!(text.contains(guard), "{guard}: {text}");
    }
    // Each guard missing in turn.
    let without = |skip: &[usize]| -> Vec<&str> {
        all.iter()
            .enumerate()
            .filter(|(i, _)| !skip.contains(i))
            .map(|(_, a)| *a)
            .collect()
    };
    for (skip, guard) in [
        (vec![0], "--allow-hosted"),
        (vec![1, 2], "spend cap"),
        (vec![3, 4], "stop owner"),
        (vec![5, 6], "bucket allowlist"),
        (vec![7, 8], "--commit"),
    ] {
        let (code, text) = run(&without(&skip), Some(ACCOUNT));
        assert_eq!(code, 2, "without {guard}: {text}");
        assert!(text.contains(guard) && text.contains("refusing"), "{text}");
    }
    let (code, text) = run(&all, None);
    assert_eq!(code, 2);
    assert!(text.contains("CLOUDFLARE_ACCOUNT_ID"), "{text}");
    for bad_cap in ["0", "nan", "inf", "x"] {
        let mut args = all.to_vec();
        args[2] = bad_cap;
        assert_eq!(run(&args, Some(ACCOUNT)).0, 2, "cap {bad_cap}");
    }
    for bad_account in [
        "5818",
        "not-hex-not-hex-not-hex-not-hex!",
        &ACCOUNT.to_uppercase(),
    ] {
        assert_eq!(run(&all, Some(bad_account)).0, 2, "{bad_account}");
    }
    // Every guard present, dry run: the plan, the account masked, no registry contacted.
    let (code, text) = run(&all, Some(ACCOUNT));
    assert_eq!(code, 0, "{text}");
    assert!(text.contains("dry run: no registry contacted"), "{text}");
    assert!(text.contains("0123…<32 chars>"), "{text}");
    assert!(!text.contains(ACCOUNT), "the account id is masked: {text}");
    assert!(text.contains(&format!(
        "ghcr.io/daxis-io/axon-native-executor:{COMMIT} (by digest) -> registry.cloudflare.com/<ACCOUNT_ID>/axon-native-executor:q-eefc322509ff-"
    )));
    assert!(text.contains("axon-front-door"));
    // Without --dry-run and without the registry tools, it still stops before any login.
    let (code, text) = run(&all[..9], Some(ACCOUNT));
    assert_eq!(code, 3, "{text}");
    assert!(text.contains("crane is required"), "{text}");
}

#[test]
fn the_publish_script_never_prints_or_persists_a_credential() {
    let text = std::fs::read_to_string(script()).unwrap();
    // Passwords only travel through stdin; logins live in a temporary DOCKER_CONFIG.
    assert!(text.contains("--password-stdin"));
    assert!(text.contains("--push --pull --expiration-minutes 15 --json"));
    assert!(text.contains("gh auth token |"));
    assert!(
        text.contains("DOCKER_CONFIG=$(mktemp -d)") && text.contains("rm -rf \"$DOCKER_CONFIG\"")
    );
    assert!(text.contains("set +x"));
    assert!(
        text.contains("crane copy \"ghcr.io/daxis-io/$name@$digest\""),
        "copies by digest"
    );
    assert!(
        text.contains("if [[ \"$copied\" != \"$digest\" ]]"),
        "verifies the copy"
    );
    for (i, line) in text.lines().enumerate() {
        let l = line.trim_start();
        if l.starts_with('#') {
            continue;
        }
        assert!(
            !(l.starts_with("echo") && (l.contains("password") || l.contains("$creds"))),
            "line {}: {line}",
            i + 1
        );
    }
}

/// A stub registry (crane, gh and wrangler) whose Cloudflare credentials carry only the
/// permissions requested: copying needs push, reading the copied digest back needs pull.
const STUB_CRANE: &str = r#"#!/usr/bin/env bash
echo "crane $*" >> "$STUB_DIR/calls"
login() { cat "$STUB_DIR/login-$1" 2>/dev/null; }
case "$1" in
  auth)
    reg=$3; cat > "$STUB_DIR/login-$reg" ;;
  digest)
    ref=$2
    if [[ "$ref" == registry.cloudflare.com/* ]]; then
      if [[ "$(login registry.cloudflare.com)" != *pull* ]]; then
        echo "GET https://$ref: UNAUTHORIZED: authentication required (no pull permission)" >&2; exit 1
      fi
      name=${ref##*/}; name=${name%%:*}
      cat "$STUB_DIR/copied-$name"
    else
      echo "sha256:$(printf '%064d' 7)"
    fi ;;
  config) echo '{"os":"linux","architecture":"amd64"}' ;;
  copy)
    dst=$3
    if [[ "$(login registry.cloudflare.com)" != *push* ]]; then
      echo "PUT https://$dst: DENIED: no push permission" >&2; exit 1
    fi
    if [[ -n "${STUB_COPY_FAIL:-}" ]]; then echo "PUT https://$dst: 500 Internal Server Error" >&2; exit 1; fi
    echo "copying to $dst" >&2
    name=${dst##*/}; name=${name%%:*}
    echo "sha256:$(printf '%064d' 7)" > "$STUB_DIR/copied-$name" ;;
  *) echo "stub crane: unexpected $*" >&2; exit 1 ;;
esac
"#;

const STUB_GH: &str = r#"#!/usr/bin/env bash
case "$*" in
  "api user --jq .login") echo bot ;;
  "auth token") echo gho_stub_token_secret ;;
  *) exit 1 ;;
esac
"#;

const STUB_WRANGLER: &str = r#"#!/usr/bin/env bash
echo "wrangler $*" >> "$STUB_DIR/calls"
perms=
[[ " $* " == *" --push "* ]] && perms="${perms}push-"
[[ " $* " == *" --pull "* ]] && perms="${perms}pull-"
printf '{"username":"v1","password":"pw-%ssecret"}\n' "$perms"
"#;

fn stub_registry() -> tempfile::TempDir {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("bin")).unwrap();
    for (name, body) in [
        ("crane", STUB_CRANE),
        ("gh", STUB_GH),
        ("wrangler", STUB_WRANGLER),
    ] {
        let path = dir.path().join("bin").join(name);
        std::fs::write(&path, body).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    dir
}

fn publish_with_stubs(dir: &Path, extra: &[(&str, &str)]) -> (i32, String) {
    let receipt = dir.join("receipt.json");
    let mut cmd = Command::new("bash");
    cmd.arg(script())
        .args([
            "--allow-hosted",
            "--spend-cap-usd",
            "50",
            "--stop-owner",
            "ops on-call",
            "--bucket-allowlist",
            "axon-dist-bench-fixtures,axon-dist-bench-exchange,axon-dist-bench-control",
            "--commit",
            COMMIT,
            "--tag",
            "q-test",
            "--receipt",
        ])
        .arg(&receipt)
        .env_clear()
        .env(
            "PATH",
            format!("{}:/usr/bin:/bin", dir.join("bin").display()),
        )
        .env("STUB_DIR", dir)
        .env("AXON_WRANGLER", dir.join("bin/wrangler"))
        .env("CLOUDFLARE_ACCOUNT_ID", ACCOUNT);
    for (k, v) in extra {
        cmd.env(k, v);
    }
    let out = cmd.output().unwrap();
    (
        out.status.code().unwrap_or(-1),
        format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        ),
    )
}

#[test]
fn the_publish_script_verifies_with_pull_and_push_credentials_and_masks_the_account() {
    let dir = stub_registry();
    let (code, text) = publish_with_stubs(dir.path(), &[]);
    assert_eq!(code, 0, "{text}");
    let calls = std::fs::read_to_string(dir.path().join("calls")).unwrap();
    assert!(
        calls.contains("credentials registry.cloudflare.com --push --pull --expiration-minutes 15"),
        "{calls}"
    );
    for name in ["axon-native-executor", "axon-front-door"] {
        assert!(
            text.contains(&format!("verified: {name} sha256:")),
            "{text}"
        );
    }
    let receipt = std::fs::read_to_string(dir.path().join("receipt.json")).unwrap();
    assert!(receipt.contains("axon-dist-bench-control"), "{receipt}");
    for leak in [ACCOUNT, "pw-", "gho_stub_token_secret"] {
        assert!(!text.contains(leak), "printed {leak}: {text}");
        assert!(!receipt.contains(leak), "persisted {leak}: {receipt}");
    }
    assert!(
        text.contains("registry.cloudflare.com/<ACCOUNT_ID>/"),
        "{text}"
    );
}

#[test]
fn a_failed_registry_call_never_prints_the_account_id() {
    let dir = stub_registry();
    let (code, text) = publish_with_stubs(dir.path(), &[("STUB_COPY_FAIL", "1")]);
    assert_ne!(code, 0, "{text}");
    assert!(text.contains("500 Internal Server Error"), "{text}");
    assert!(!text.contains(ACCOUNT), "{text}");
    assert!(text.contains("<ACCOUNT_ID>"), "{text}");
    assert!(!dir.path().join("receipt.json").exists());
}
