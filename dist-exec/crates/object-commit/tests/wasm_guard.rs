//! The core must stay wasm32-clean: nothing outside the `native` feature may read wall-clock
//! time (`std::time` panics on wasm32-unknown-unknown) or depend on Tokio.
use std::fs;
use std::path::Path;

#[test]
fn core_sources_use_no_wall_clock_or_tokio() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for entry in fs::read_dir(&src).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if name == "native.rs" {
            continue; // compiled only with feature `native`
        }
        let text = fs::read_to_string(&path).unwrap();
        // clock.rs holds SystemClock behind `#[cfg(feature = "native")]`; check what precedes it.
        let core = match name.as_str() {
            "clock.rs" => text.split("#[cfg(feature = \"native\")]").next().unwrap(),
            _ => text.as_str(),
        };
        // Comments may mention what they avoid.
        let core: String = core
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        for forbidden in ["std::time", "Instant::now", "SystemTime", "tokio"] {
            assert!(!core.contains(forbidden), "{name} uses {forbidden}");
        }
    }
    let lib = fs::read_to_string(src.join("lib.rs")).unwrap();
    assert!(lib.contains("#[cfg(feature = \"native\")]\npub mod native;"));
}
