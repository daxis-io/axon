//! Static checks of the hosted shape, which this PR never deploys or builds: the wrangler
//! configurations hold placeholders only (no account ids, no secrets, no routes), their
//! Durable Object and Containers classes are consistent, the Worker module exports them, and
//! the container images are pinned by digest, run as a non-root user and bake in no secret.
use std::path::{Path, PathBuf};

fn crates() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

const HOSTED_CONFIGS: [&str; 2] = [
    "front-door/worker/wrangler.hosted.toml",
    "scan-leaf-worker/wrangler.hosted.toml",
];

/// Strings that look like real identifiers or credentials.
fn looks_real(value: &str) -> Option<&'static str> {
    let hex_run = |n: usize| {
        value
            .as_bytes()
            .windows(n)
            .any(|w| w.iter().all(u8::is_ascii_hexdigit))
    };
    if hex_run(32) {
        return Some("a 32-hex run (a Cloudflare account, zone or key id)");
    }
    if value.contains("AKIA") || value.contains("ASIA") {
        return Some("an AWS access key id");
    }
    if value
        .split(|c: char| !c.is_ascii_digit())
        .any(|run| run.len() == 12)
    {
        return Some("a 12-digit run (an AWS account id)");
    }
    None
}

fn strings(value: &toml::Value, path: String, out: &mut Vec<(String, String)>) {
    match value {
        toml::Value::String(s) => out.push((path, s.clone())),
        toml::Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                strings(item, format!("{path}[{i}]"), out);
            }
        }
        toml::Value::Table(table) => {
            for (k, v) in table {
                strings(v, format!("{path}.{k}"), out);
            }
        }
        _ => {}
    }
}

#[test]
fn hosted_wrangler_configs_hold_placeholders_only() {
    for name in HOSTED_CONFIGS {
        let path = crates().join(name);
        let text = read(&path);
        assert!(
            text.starts_with("# HOSTED SHAPE - PLACEHOLDERS ONLY. NOT DEPLOYED IN THIS PR."),
            "{name}: banner"
        );
        let config: toml::Table = toml::from_str(&text).unwrap_or_else(|e| panic!("{name}: {e}"));
        for forbidden in [
            "account_id",
            "route",
            "routes",
            "zone_id",
            "zone_name",
            "custom_domain",
        ] {
            assert!(!config.contains_key(forbidden), "{name}: {forbidden}");
        }
        assert_eq!(
            config.get("workers_dev").and_then(toml::Value::as_bool),
            Some(false),
            "{name}: no workers.dev route either"
        );
        assert!(config.get("compatibility_date").is_some(), "{name}");
        // No secret in [vars]: names that are credentials are secrets, never vars.
        if let Some(vars) = config.get("vars").and_then(toml::Value::as_table) {
            for key in vars.keys() {
                let upper = key.to_ascii_uppercase();
                for word in ["SECRET", "TOKEN", "PASSWORD", "ACCESS_KEY", "API_KEY"] {
                    assert!(
                        !upper.contains(word),
                        "{name}: [vars] {key} is a credential"
                    );
                }
            }
        }
        let mut values = Vec::new();
        strings(
            &toml::Value::Table(config.clone()),
            String::new(),
            &mut values,
        );
        for (at, value) in &values {
            assert!(
                looks_real(value).is_none(),
                "{name}{at} = {value:?}: {:?}",
                looks_real(value)
            );
        }
        // Every bucket is one of the bench buckets; the control bucket is bound as CONTROL.
        let mut bindings = std::collections::BTreeMap::new();
        for bucket in config
            .get("r2_buckets")
            .and_then(toml::Value::as_array)
            .into_iter()
            .flatten()
        {
            let b = bucket["bucket_name"].as_str().unwrap();
            assert!(BUCKETS.contains(&b), "{name}: bucket {b}");
            bindings.insert(
                bucket["binding"].as_str().unwrap().to_string(),
                b.to_string(),
            );
        }
        if name == HOSTED_CONFIGS[0] {
            assert_eq!(
                bindings.get("CONTROL").map(String::as_str),
                Some("axon-dist-bench-control"),
                "{name}: only the trusted front door has a raw control binding"
            );
            assert_eq!(
                config["vars"]["CONTROL_BUCKET"].as_str(),
                Some("axon-dist-bench-control")
            );
        } else {
            assert_eq!(bindings.len(), 2);
            assert!(!bindings
                .values()
                .any(|bucket| bucket == "axon-dist-bench-control"));
            assert!(!bindings.contains_key("CONTROL"));
            assert!(!config["vars"].as_table().unwrap().contains_key("SCAN_ONLY"));
            assert!(!config["build"]["command"]
                .as_str()
                .unwrap()
                .contains("local-stop"));
        }
        if let Some(tables) = bindings.get("TABLES") {
            assert_eq!(tables, "axon-dist-bench-fixtures", "{name}");
        }
        if let Some(output) = bindings.get("OUTPUT") {
            assert_eq!(output, "axon-dist-bench-exchange", "{name}");
        }
        // Every URI-like var names a bench bucket or is a placeholder; hosts are placeholders.
        for (at, value) in &values {
            if value.contains("://") && at.starts_with(".vars") {
                let known = value.split(',').all(|v| {
                    v.contains('<') || BUCKETS.iter().any(|b| v.contains(&format!("://{b}/")))
                });
                assert!(known, "{name}{at} = {value:?}");
                if value.starts_with("https://") {
                    assert!(value.contains('<'), "{name}{at}: hosts are placeholders");
                }
            }
        }
    }
}

#[test]
fn hosted_scan_can_call_only_the_named_stop_service_with_a_matching_root() {
    let [door, scan] = HOSTED_CONFIGS
        .map(|path| toml::from_str::<toml::Table>(&read(&crates().join(path))).unwrap());
    let services = scan["services"].as_array().unwrap();
    assert_eq!(services.len(), 1);
    assert_eq!(services[0]["binding"].as_str(), Some("STOP_STATUS"));
    assert_eq!(services[0]["service"], door["name"]);
    assert_eq!(services[0]["entrypoint"].as_str(), Some("StopStatus"));
    assert_eq!(
        scan["vars"]["OUTPUT_URI_PREFIX"],
        door["vars"]["OUTPUT_URI_PREFIX"]
    );
}

#[test]
fn private_configs_have_no_public_ingress_and_reach_each_other_only_by_service_binding() {
    let hosted: toml::Table = toml::from_str(&read(
        &crates().join("front-door/worker/wrangler.hosted.toml"),
    ))
    .unwrap();
    assert_eq!(hosted["main"].as_str(), Some("src/index.js"));
    assert!(hosted.get("services").is_none());
    assert!(hosted["vars"].get("PRIVATE_M3").is_none());

    let [door, leaf] = [
        "front-door/worker/wrangler.private.toml",
        "scan-leaf-worker/wrangler.private.toml",
    ]
    .map(|path| {
        let text = read(&crates().join(path));
        assert!(
            text.starts_with("# HOSTED SHAPE - PLACEHOLDERS ONLY. NOT DEPLOYED IN THIS PR."),
            "{path}: banner"
        );
        toml::from_str::<toml::Table>(&text).unwrap_or_else(|e| panic!("{path}: {e}"))
    });
    for (name, config) in [("door", &door), ("leaf", &leaf)] {
        for forbidden in [
            "account_id",
            "route",
            "routes",
            "zone_id",
            "zone_name",
            "custom_domain",
        ] {
            assert!(!config.contains_key(forbidden), "{name}: {forbidden}");
        }
        assert_eq!(config["workers_dev"].as_bool(), Some(false), "{name}");
        assert_eq!(config["preview_urls"].as_bool(), Some(false), "{name}");
        let mut values = Vec::new();
        strings(
            &toml::Value::Table(config.clone()),
            String::new(),
            &mut values,
        );
        for (at, value) in &values {
            assert!(looks_real(value).is_none(), "{name}{at} = {value:?}");
        }
    }
    assert_eq!(door["main"].as_str(), Some("src/index.private.js"));
    let door_vars = door["vars"].as_table().unwrap();
    assert_eq!(
        door_vars["PRIVATE_M3"].as_str(),
        Some("<SET_TO_1_FOR_PRIVATE_M3>")
    );
    // The private entry pins both endpoints itself: no deployment var can select a target.
    assert!(!door_vars.contains_key("LEAF_ENDPOINTS"));
    assert!(!door_vars.contains_key("NATIVE_ENDPOINTS"));
    let door_services = door["services"].as_array().unwrap();
    assert_eq!(door_services.len(), 1);
    assert_eq!(door_services[0]["binding"].as_str(), Some("LEAF"));
    assert_eq!(door_services[0]["service"], leaf["name"]);
    assert!(door_services[0].get("entrypoint").is_none());
    let leaf_services = leaf["services"].as_array().unwrap();
    assert_eq!(leaf_services.len(), 1);
    assert_eq!(leaf_services[0]["binding"].as_str(), Some("STOP_STATUS"));
    assert_eq!(leaf_services[0]["service"], door["name"]);
    assert_eq!(leaf_services[0]["entrypoint"].as_str(), Some("StopStatus"));
    assert_eq!(
        leaf["vars"]["OUTPUT_URI_PREFIX"],
        door["vars"]["OUTPUT_URI_PREFIX"]
    );
    assert_eq!(
        leaf["vars"]["TABLE_URI_PREFIX"], door["vars"]["TABLE_URI_PREFIX"],
        "one tier for both Workers"
    );
    let native = door["containers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["class_name"].as_str() == Some("NativeExecutor"))
        .unwrap();
    assert_eq!(
        door_vars["NATIVE_INSTANCES"].as_str(),
        Some(
            native["max_instances"]
                .as_integer()
                .unwrap()
                .to_string()
                .as_str()
        ),
        "NATIVE_INSTANCES equals the native max_instances"
    );
    assert_eq!(
        door["containers"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["class_name"].as_str() == Some("CoordinatorContainer"))
            .unwrap()["max_instances"]
            .as_integer(),
        Some(1)
    );
    // The scan Worker still has no control-bucket binding.
    assert!(leaf["r2_buckets"]
        .as_array()
        .unwrap()
        .iter()
        .all(|b| b["bucket_name"].as_str() != Some("axon-dist-bench-control")));
}

/// The hosted phase's buckets (agreed names, not account-specific): fixtures (read-only for
/// executors), exchange (data and results), control (records and STOP, apart from data).
const BUCKETS: [&str; 3] = [
    "axon-dist-bench-fixtures",
    "axon-dist-bench-exchange",
    "axon-dist-bench-control",
];

#[test]
fn durable_objects_containers_and_migrations_are_consistent() {
    let path = crates().join("front-door/worker/wrangler.hosted.toml");
    let config: toml::Table = toml::from_str(&read(&path)).unwrap();
    let bindings: Vec<(String, String)> = config["durable_objects"]["bindings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| {
            (
                b["name"].as_str().unwrap().to_string(),
                b["class_name"].as_str().unwrap().to_string(),
            )
        })
        .collect();
    let classes: Vec<&str> = bindings.iter().map(|(_, c)| c.as_str()).collect();
    assert_eq!(
        classes,
        ["Execution", "CoordinatorContainer", "NativeExecutor"],
        "one Execution DO per execution, the coordinator and the native executor service"
    );
    let migrated: Vec<&str> = config["migrations"].as_array().unwrap()[0]["new_sqlite_classes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c.as_str().unwrap())
        .collect();
    for class in &classes {
        assert!(migrated.contains(class), "{class} has no migration");
    }
    let entry = read(&crates().join("front-door/worker/src/index.js"));
    let shared = read(&crates().join("front-door/worker/src/shared.js"));
    for class in &classes {
        assert!(
            entry.contains(&format!("export class {class} ")),
            "the Worker exports {class}"
        );
    }
    let worker_dir = crates().join("front-door/worker");
    for container in config["containers"].as_array().unwrap() {
        let class = container["class_name"].as_str().unwrap();
        assert!(classes.contains(&class), "container {class} has a binding");
        // Hosted images are managed-registry references from the publish receipt, never a
        // Dockerfile (which would build on the deploying machine).
        let image = container["image"].as_str().unwrap();
        let name = if class == "CoordinatorContainer" {
            "axon-front-door"
        } else {
            "axon-native-executor"
        };
        assert_eq!(
            image,
            format!("registry.cloudflare.com/<ACCOUNT_ID>/{name}:<IMAGE_TAG>"),
            "{class}"
        );
        assert!(container.get("image_build_context").is_none(), "{class}");
        let _ = &worker_dir;
        // Explicit sizes and a fixed scheduling policy.
        let instance = container["instance_type"].as_str().unwrap();
        let expected = if class == "CoordinatorContainer" {
            "standard-1"
        } else {
            "standard-2"
        };
        assert_eq!(instance, expected, "{class}: instance_type");
        assert_eq!(
            container["scheduling_policy"].as_str(),
            Some("default"),
            "{class}"
        );
        let max = container["max_instances"].as_integer().unwrap();
        // Small: the coordinator is one instance (a global ledger), executors at most two.
        let expected = if class == "CoordinatorContainer" {
            1
        } else {
            2
        };
        assert_eq!(max, expected, "{class}: max_instances");
    }
    // Idle containers stop soon (scale to zero); the hosted spend cap defaults to $50.
    let vars = config["vars"].as_table().unwrap();
    let idle: u64 = vars["CONTAINER_IDLE_TIMEOUT_MS"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=600_000).contains(&idle), "idle timeout {idle} ms");
    assert!(
        shared.contains("setInactivityTimeout"),
        "the documented inactivity timeout"
    );
    assert_eq!(
        vars["NATIVE_INSTANCES"].as_str(),
        Some("2"),
        "NATIVE_INSTANCES equals the native max_instances"
    );
    // The approved spend cap is passed explicitly (the coordinator has no default); nothing
    // billable runs until ALLOW_HOSTED is flipped to "1" in the hosted phase.
    assert_eq!(vars["SPEND_CAP_USD"].as_str(), Some("50"));
    assert!(
        vars["ALLOW_HOSTED"].as_str().unwrap().starts_with('<'),
        "ALLOW_HOSTED is a placeholder until the hosted phase"
    );
    assert_eq!(
        vars["BUCKET_ALLOWLIST"].as_str(),
        Some("axon-dist-bench-fixtures,axon-dist-bench-exchange,axon-dist-bench-control")
    );
    assert!(!shared.contains("?? \"50\""), "no silent spend cap default");
    // The native executors read their tables under the tier prefix, never the bucket root.
    let table_prefix = vars["TABLE_URI_PREFIX"].as_str().unwrap();
    assert!(
        table_prefix.starts_with("r2://axon-dist-bench-fixtures/")
            && table_prefix.len() > "r2://axon-dist-bench-fixtures/".len(),
        "{table_prefix}"
    );
    let leaf: toml::Value = read(&crates().join("scan-leaf-worker/wrangler.hosted.toml"))
        .parse()
        .unwrap();
    assert_eq!(
        leaf["vars"]["TABLE_URI_PREFIX"].as_str(),
        Some(table_prefix)
    );
    assert!(!vars.contains_key("ALLOW_ROOT_PREFIX"));
    assert_eq!(
        vars["CONTROL_BUCKET"].as_str(),
        Some("axon-dist-bench-control")
    );
    assert!(
        shared.contains("container.destroy()"),
        "the idle alarm stops the container"
    );
    assert!(
        shared.contains("\"--allow-hosted\""),
        "the coordinator starts with every hosted guard"
    );
    // The hosted bundle cannot contain a stand-in path: no local flag, no loopback targets, no
    // import of the local entry. Only src/local.js (wrangler dev) holds them.
    assert_eq!(config["main"].as_str(), Some("src/index.js"));
    // The Node suite resolves and inspects the complete hosted module graph with esbuild.
    let hosted = read(&crates().join("front-door/worker/src/hosted.js"));
    assert!(entry.contains(r#"import { hosted } from "./hosted.js""#));
    assert!(hosted.contains("gate: hostedRefusal") && hosted.contains("local: false"));
    let local = read(&crates().join("front-door/worker/src/local.js"));
    assert!(
        local.contains("LOCAL_CONTAINER_STUBS !== \"1\"") && local.contains("isLoopback(target)")
    );
}

/// The Dockerfiles of both images.
const DOCKERFILES: [&str; 2] = ["native-executor/Dockerfile", "front-door/Dockerfile"];

#[test]
fn container_images_are_pinned_non_root_and_secret_free() {
    for name in DOCKERFILES {
        let text = read(&crates().join(name));
        let lines: Vec<&str> = text
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty() && !l.starts_with('#'))
            .collect();
        let froms: Vec<&str> = lines
            .iter()
            .filter(|l| l.to_ascii_uppercase().starts_with("FROM "))
            .copied()
            .collect();
        assert!(froms.len() >= 2, "{name}: a build and a runtime stage");
        for from in &froms {
            let image = from.split_whitespace().nth(1).unwrap();
            let (_, digest) = image
                .split_once("@sha256:")
                .unwrap_or_else(|| panic!("{name}: {from} is not pinned by digest"));
            assert!(
                digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
                "{name}: {from}"
            );
        }
        // The runtime stage (after the last FROM) runs as a named non-root user.
        let last_from = lines
            .iter()
            .rposition(|l| l.to_ascii_uppercase().starts_with("FROM "))
            .unwrap();
        let users: Vec<&str> = lines[last_from..]
            .iter()
            .filter_map(|l| l.strip_prefix("USER "))
            .collect();
        assert_eq!(users.len(), 1, "{name}: one USER in the runtime stage");
        let user = users[0].trim();
        assert!(
            !["root", "0", "0:0"].contains(&user),
            "{name}: runs as root"
        );
        assert!(
            lines[last_from..]
                .iter()
                .any(|l| l.contains("useradd -r -u 1000")),
            "{name}: creates its user"
        );
        // No secret baked in: no credential-named ENV or ARG, no secret files, no remote ADD.
        for line in &lines {
            let upper = line.to_ascii_uppercase();
            if upper.starts_with("ENV ") || upper.starts_with("ARG ") {
                for word in ["SECRET", "TOKEN", "PASSWORD", "ACCESS_KEY", "API_KEY"] {
                    assert!(!upper.contains(word), "{name}: {line}");
                }
            }
            assert!(!upper.starts_with("ADD HTTP"), "{name}: {line}");
            assert!(!line.contains(".dev.vars"), "{name}: {line}");
            assert!(
                looks_real(line).is_none() || upper.starts_with("FROM "),
                "{name}: {line}"
            );
        }
        assert!(
            lines.last().unwrap().starts_with("ENTRYPOINT [\""),
            "{name}: exec-form entrypoint"
        );
        // The build context excludes build output, dependencies and local secrets.
        let ignore = read(&crates().join(format!("{name}.dockerignore")));
        for rule in [
            "target/",
            "**/node_modules/",
            "**/.wrangler/",
            "**/.dev.vars",
        ] {
            assert!(ignore.lines().any(|l| l.trim() == rule), "{name}: {rule}");
        }
    }
    assert_eq!(
        read(&crates().join("front-door/Dockerfile.dockerignore")),
        read(&crates().join("native-executor/Dockerfile.dockerignore")),
        "one context, one ignore list"
    );
}

#[test]
fn the_lint_catches_what_it_should() {
    assert!(
        looks_real("https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com").is_some()
    );
    assert!(looks_real("AKIAIOSFODNN7EXAMPLE").is_some());
    assert!(looks_real("arn:aws:iam::123456789012:role/x").is_some());
    assert!(looks_real("https://<ACCOUNT_ID>.r2.cloudflarestorage.com").is_none());
    assert!(looks_real("16777216").is_none());
}
