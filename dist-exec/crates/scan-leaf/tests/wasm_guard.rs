//! `std::time::Instant` / `SystemTime` panic on wasm32-unknown-unknown. Only `src/native.rs`
//! (feature `native`, a compile error on wasm32) may use them. `scripts/check-wasm.sh` checks the
//! linked wasm; this test keeps the source honest on every native `cargo test`.
use std::path::Path;

const WASM_REACHABLE: &[(&str, &str)] = &[
    ("agg.rs", include_str!("../src/agg.rs")),
    ("clock.rs", include_str!("../src/clock.rs")),
    ("dictionary.rs", include_str!("../src/dictionary.rs")),
    ("dv.rs", include_str!("../src/dv.rs")),
    ("error.rs", include_str!("../src/error.rs")),
    ("exec.rs", include_str!("../src/exec.rs")),
    (
        "export/agg_state.rs",
        include_str!("../src/export/agg_state.rs"),
    ),
    ("export/commit.rs", include_str!("../src/export/commit.rs")),
    (
        "export/encoder.rs",
        include_str!("../src/export/encoder.rs"),
    ),
    (
        "export/inspect.rs",
        include_str!("../src/export/inspect.rs"),
    ),
    ("export/mod.rs", include_str!("../src/export/mod.rs")),
    ("export/probe.rs", include_str!("../src/export/probe.rs")),
    (
        "export/row_exchange.rs",
        include_str!("../src/export/row_exchange.rs"),
    ),
    ("export/schema.rs", include_str!("../src/export/schema.rs")),
    (
        "export/sorted_run.rs",
        include_str!("../src/export/sorted_run.rs"),
    ),
    ("filter.rs", include_str!("../src/filter.rs")),
    ("io.rs", include_str!("../src/io.rs")),
    ("lib.rs", include_str!("../src/lib.rs")),
    ("plan.rs", include_str!("../src/plan.rs")),
    ("schema.rs", include_str!("../src/schema.rs")),
    ("supplied.rs", include_str!("../src/supplied.rs")),
];

#[test]
fn no_wall_clock_in_wasm_reachable_sources() {
    let forbidden = [
        concat!("std::", "time"),
        concat!("Instant", "::now"),
        concat!("System", "Time"),
        concat!("Utc", "::now"),
        concat!("Local", "::now"),
    ];
    for (name, source) in WASM_REACHABLE {
        // Comments may explain the rule; code may not break it.
        let code: String = source
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        for f in forbidden {
            assert!(!code.contains(f), "src/{name} uses {f}");
        }
    }
}

#[test]
fn every_source_file_is_guarded() {
    fn walk(dir: &Path, prefix: &str) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let name = format!("{prefix}{}", entry.file_name().into_string().unwrap());
            if entry.file_type().unwrap().is_dir() {
                walk(&entry.path(), &format!("{name}/"));
                continue;
            }
            // Never built for wasm32: `native.rs` (feature `native`) and the kernel differential
            // tests (`cfg(all(test, not(target_arch = "wasm32")))`).
            if name == "native.rs" || name == "dv_kernel_diff.rs" {
                continue;
            }
            assert!(
                WASM_REACHABLE.iter().any(|(n, _)| *n == name),
                "add src/{name} to WASM_REACHABLE"
            );
        }
    }
    walk(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), "");
}
