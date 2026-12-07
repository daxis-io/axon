//! bench-local.sh's work directory: the run creates its own new directory inside
//! BENCH_WORK_DIR and the teardown removes only that one, never what was there before, and the
//! report is kept outside it.
use std::path::Path;
use std::process::Command;

fn scripts() -> &'static Path {
    Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/scripts"))
}

/// Sources work-dir.sh with BENCH_WORK_DIR=`parent` (and BENCH_OUT when given); returns the
/// run directory and the report directory, or the error text.
fn work_dir(parent: &Path, out: Option<&Path>) -> Result<(String, String), String> {
    let mut command = Command::new("bash");
    command
        .arg("-c")
        .arg(format!(
            ". '{}' && bench_work_dir && printf '%s\\n%s\\n' \"$BENCH_RUN_DIR\" \"$BENCH_RUN_OUT\"",
            scripts().join("work-dir.sh").display()
        ))
        .env("BENCH_WORK_DIR", parent);
    if let Some(out) = out {
        command.env("BENCH_OUT", out);
    }
    let output = command.output().unwrap();
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into());
    }
    let text = String::from_utf8(output.stdout).unwrap();
    let mut lines = text.lines();
    Ok((
        lines.next().unwrap().to_string(),
        lines.next().unwrap().to_string(),
    ))
}

fn teardown(dir: &str) -> (bool, String) {
    let output = Command::new("bash")
        .arg(scripts().join("teardown-local.sh"))
        .arg(dir)
        .output()
        .unwrap();
    (
        output.status.success(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

#[test]
fn a_run_uses_its_own_directory_and_the_teardown_keeps_everything_else() {
    let parent = tempfile::tempdir().unwrap();
    std::fs::write(parent.path().join("keep.txt"), "pre-existing").unwrap();
    std::fs::create_dir(parent.path().join("earlier-results")).unwrap();
    let (run, out) = work_dir(parent.path(), None).unwrap();
    assert!(
        run.starts_with(&parent.path().display().to_string()),
        "{run}"
    );
    assert_ne!(Path::new(&run), parent.path(), "a new subdirectory");
    assert!(
        !out.starts_with(&format!("{run}/")),
        "the report is outside the run: {out}"
    );
    std::fs::write(Path::new(&out).join("scorecard.md"), "report").unwrap();
    std::fs::create_dir(Path::new(&run).join("logs")).unwrap();
    let (ok, text) = teardown(&run);
    assert!(ok, "{text}");
    assert!(!Path::new(&run).exists(), "the run directory is removed");
    assert!(
        parent.path().join("keep.txt").exists(),
        "pre-existing contents stay"
    );
    assert!(parent.path().join("earlier-results").exists());
    assert!(
        Path::new(&out).join("scorecard.md").exists(),
        "the report stays"
    );
    // The parent itself carries no marker: a teardown of it is refused, nothing deleted.
    let (ok, text) = teardown(&parent.path().display().to_string());
    assert!(!ok && text.contains("not a bench work directory"), "{text}");
    assert!(parent.path().join("keep.txt").exists());
}

#[test]
fn two_runs_never_share_a_directory_and_reports_default_beside_them() {
    let parent = tempfile::tempdir().unwrap();
    let (a, a_out) = work_dir(parent.path(), None).unwrap();
    let (b, b_out) = work_dir(parent.path(), None).unwrap();
    assert_ne!(a, b);
    assert_eq!(a_out, format!("{a}-out"));
    assert_eq!(b_out, format!("{b}-out"));
    // An explicit report directory is used as given.
    let explicit = parent.path().join("reports");
    let (_, out) = work_dir(parent.path(), Some(&explicit)).unwrap();
    assert_eq!(out, explicit.display().to_string());
    assert!(explicit.is_dir());
}

fn keep_evidence(scorecard: &Path) -> bool {
    Command::new("bash")
        .arg("-c")
        .arg(format!(
            ". '{}' && ! bench_matrix_passed '{}'",
            scripts().join("work-dir.sh").display(),
            scorecard.display()
        ))
        .status()
        .unwrap()
        .success()
}

#[test]
fn a_mismatch_or_a_retained_run_keeps_the_runs_state() {
    let dir = tempfile::tempdir().unwrap();
    let card = |name: &str, value: serde_json::Value| {
        let path = dir.path().join(name);
        std::fs::write(&path, value.to_string()).unwrap();
        path
    };
    let clean = card(
        "clean.json",
        serde_json::json!({"verdict": {"all_identical": true, "failures": 0},
            "retained_for_reconciliation": [], "stopped": null}),
    );
    assert!(!keep_evidence(&clean), "a clean run keeps nothing");
    for (name, value) in [
        (
            "mismatch.json",
            serde_json::json!({"verdict": {"all_identical": false, "failures": 1},
            "retained_for_reconciliation": []}),
        ),
        (
            "retained.json",
            serde_json::json!({"verdict": {"all_identical": true, "failures": 0},
            "retained_for_reconciliation": ["bench-W1-c1-r0-0-x"]}),
        ),
        (
            "stopped.json",
            serde_json::json!({"verdict": {"all_identical": true, "failures": 0},
            "retained_for_reconciliation": [], "stopped": "spend cap"}),
        ),
    ] {
        assert!(keep_evidence(&card(name, value)), "{name}");
    }
    assert!(
        keep_evidence(&dir.path().join("missing.json")),
        "no scorecard"
    );
    std::fs::write(dir.path().join("broken.json"), "{").unwrap();
    assert!(keep_evidence(&dir.path().join("broken.json")));
    // The teardown then stops the processes but keeps the run directory.
    let (run, _) = work_dir(dir.path(), None).unwrap();
    std::fs::create_dir(Path::new(&run).join("state")).unwrap();
    let output = Command::new("bash")
        .arg(scripts().join("teardown-local.sh"))
        .arg(&run)
        .env("BENCH_KEEP_WORK", "1")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(Path::new(&run).join("state").exists(), "evidence kept");
}

#[test]
fn rehearsal_failure_marks_a_clean_matrix_scorecard_for_retention() {
    let dir = tempfile::tempdir().unwrap();
    let (run, out) = work_dir(dir.path(), None).unwrap();
    let card = Path::new(&out).join("scorecard.json");
    std::fs::write(&card, r#"{"verdict":{"all_identical":true,"failures":0}}"#).unwrap();
    let status = Command::new("bash")
        .args([
            "-c",
            ". \"$1\" && bench_record_failure \"$2\" \"$3\"",
            "test",
        ])
        .arg(scripts().join("work-dir.sh"))
        .args([&run, &out])
        .status()
        .unwrap();
    assert!(status.success());
    assert!(keep_evidence(&card));
    let doc: serde_json::Value = serde_json::from_slice(&std::fs::read(card).unwrap()).unwrap();
    assert_eq!(doc["evidence_dir"], run);
    assert_eq!(doc["qualification_passed"], false);
    assert_eq!(doc["verdict"]["all_identical"], true);
}
