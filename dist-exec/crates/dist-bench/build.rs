use std::path::Path;
use std::process::Command;

const INPUTS: &[&str] = &["dist-exec", ".cargo", "rust-toolchain.toml"];

fn git(dir: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8(output.stdout).ok())
        .flatten()
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut revision = "unknown".to_owned();
    let mut state = "unverified";
    if let Some(root) = git(here, &["rev-parse", "--show-toplevel"]) {
        let root = Path::new(root.trim_end());
        // A package archive unpacked inside some other checkout is not that checkout's source.
        if root.join("dist-exec/crates/dist-bench") == here {
            let branch = git(root, &["symbolic-ref", "-q", "HEAD"]).unwrap_or_default();
            for name in ["HEAD", "index", "packed-refs", branch.trim_end()] {
                if !name.is_empty() {
                    if let Some(path) = git(
                        root,
                        &["rev-parse", "--path-format=absolute", "--git-path", name],
                    ) {
                        let path = path.trim_end();
                        if Path::new(path).exists() {
                            println!("cargo:rerun-if-changed={path}");
                        }
                    }
                }
            }
            if let Some(commit) = git(root, &["rev-parse", "HEAD"]) {
                revision = commit.trim_end().into();
            }
            if let Some(files) = git(root, &[&["ls-files", "-z", "--"][..], INPUTS].concat()) {
                // Watch tracked files, not ignored Worker builds or node_modules.
                for file in files.split_terminator('\0') {
                    println!("cargo:rerun-if-changed={}", root.join(file).display());
                }
                if let Some(status) = git(
                    root,
                    &[
                        &[
                            "--no-optional-locks",
                            "status",
                            "--porcelain",
                            "--untracked-files=no",
                            "--",
                        ][..],
                        INPUTS,
                    ]
                    .concat(),
                ) {
                    state = if status.is_empty() { "clean" } else { "dirty" };
                }
            }
        }
    }
    println!("cargo:rustc-env=AXON_BENCH_REVISION={revision}");
    println!("cargo:rustc-env=AXON_BENCH_TRACKED_TREE={state}");
}
