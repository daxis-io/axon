//! Lints `wrangler.private.toml`: the private recipient has no storage or control binding, no
//! public host, and selects the private entry point. Text checks keep the file reviewable without a
//! TOML dependency.
const CONFIG: &str = include_str!("../wrangler.private.toml");

/// The non-comment lines, so a warning in the header cannot satisfy or trip a check.
fn settings() -> Vec<&'static str> {
    CONFIG
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect()
}

#[test]
fn the_private_recipient_binds_no_storage_control_or_service() {
    let settings = settings();
    for forbidden in [
        "r2_buckets",
        "binding = \"TABLES\"",
        "binding = \"OUTPUT\"",
        "binding = \"CONTROL\"",
        "STOP_STATUS",
        "[[services]]",
        "[[d1_databases]]",
        "[[kv_namespaces]]",
        "[[durable_objects",
        "[triggers]",
        "TABLE_URI_PREFIX",
        "OUTPUT_URI_PREFIX",
        "SCAN_ONLY",
    ] {
        assert!(
            settings.iter().all(|line| !line.contains(forbidden)),
            "private recipient config must not contain {forbidden}"
        );
    }
}

#[test]
fn the_private_recipient_has_no_public_route() {
    let settings = settings();
    assert!(
        settings.iter().all(|line| !line.starts_with("routes")
            && !line.starts_with("[[routes")
            && !line.starts_with("route")
            && !line.starts_with("zone_id")
            && !line.starts_with("custom_domain")),
        "private recipient config must not declare a public route or domain"
    );
    assert!(settings.contains(&"workers_dev = false"));
    assert!(settings.contains(&"preview_urls = false"));
}

#[test]
fn the_private_recipient_selects_the_private_entry_point_and_no_public_secret() {
    let settings = settings();
    assert!(settings.contains(&"RECIPIENT_MODE = \"private_supplied\""));
    assert!(
        settings
            .iter()
            .all(|line| !line.contains("LEAF_SHARED_SECRET")),
        "the public shared secret must not be configured on the private recipient"
    );
}
