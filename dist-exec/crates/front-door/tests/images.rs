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
        (vec![5, 6], "--commit"),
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
    let (code, text) = run(&all[..7], Some(ACCOUNT));
    assert_eq!(code, 3, "{text}");
    assert!(text.contains("crane is required"), "{text}");
}

#[test]
fn the_publish_script_never_prints_or_persists_a_credential() {
    let text = std::fs::read_to_string(script()).unwrap();
    // Passwords only travel through stdin; logins live in a temporary DOCKER_CONFIG.
    assert!(text.contains("--password-stdin"));
    assert!(text.contains("--expiration-minutes 15 --json"));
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
