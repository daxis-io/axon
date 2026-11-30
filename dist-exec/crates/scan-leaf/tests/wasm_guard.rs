//! `std::time::Instant` / `SystemTime` panic on wasm32-unknown-unknown. Only `src/native.rs`
//! (feature `native`, a compile error on wasm32) may use them. `scripts/check-wasm.sh` checks the
//! linked wasm; this test keeps the source honest on every native `cargo test`.
use std::path::Path;

const WASM_REACHABLE: &[(&str, &str)] = &[
    ("agg.rs", include_str!("../src/agg.rs")),
    ("clock.rs", include_str!("../src/clock.rs")),
    ("dv.rs", include_str!("../src/dv.rs")),
    ("error.rs", include_str!("../src/error.rs")),
    ("exec.rs", include_str!("../src/exec.rs")),
    ("filter.rs", include_str!("../src/filter.rs")),
    ("io.rs", include_str!("../src/io.rs")),
    ("lib.rs", include_str!("../src/lib.rs")),
    ("location.rs", include_str!("../src/location.rs")),
    ("plan.rs", include_str!("../src/plan.rs")),
    ("schema.rs", include_str!("../src/schema.rs")),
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
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for entry in std::fs::read_dir(src).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if name == "native.rs" {
            continue;
        }
        assert!(
            WASM_REACHABLE.iter().any(|(n, _)| *n == name),
            "add src/{name} to WASM_REACHABLE"
        );
    }
}
