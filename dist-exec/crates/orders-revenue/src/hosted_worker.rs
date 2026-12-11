//! The hosted route: the same typed producer against the #177 front door's public interface.
//! A private, pinned profile names the front door, the R2 S3 endpoint and buckets, and up to
//! four preprovisioned synthetic snapshots. Every table URI and endpoint comes from the profile,
//! never from a query or the environment. Nothing is sent before the profile, the credentials
//! and (for a non-loopback profile) the hosted guard all pass.
use super::*;
use axon_front_door::budget::SpendGuardV1;
use axon_front_door::hosted::{check_hosted, HostedGuardInput, HostedTarget};

pub(super) const PROFILE_TAG: &str = "orders_revenue_v1/hosted-worker/1";
pub(super) const NOT_AUTHORIZED: Refusal = Refusal("HOSTED_NOT_AUTHORIZED");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SealedFixture {
    pub table_uri: String,
    pub delta_version: u64,
    pub active_snapshot_sha256: String,
    pub manifest_sha256: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Profile {
    pub profile: String,
    pub front_door: String,
    pub s3_endpoint: String,
    pub output_uri_prefix: String,
    pub control_bucket: String,
    pub account_id: Option<String>,
    pub coordinator_secret: String,
    pub exchange_read_key: String,
    pub exchange_read_secret: String,
    pub control_read_key: String,
    pub control_read_secret: String,
    pub cleanup_ttl_hours: u32,
    pub expires_at_ms: u64,
    pub safeguards_revision: String,
    pub bucket_allowlist: Vec<String>,
    pub spend_cap_usd: f64,
    pub stop_owner: String,
    pub budget: SpendGuardV1,
    pub fixtures: BTreeMap<String, SealedFixture>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Reach {
    /// Every endpoint on loopback: the reproducible dry run. No hosted account is reachable.
    LoopbackDryRun,
    /// Every endpoint public: needs the hosted guard.
    Hosted,
}

pub(super) struct HostedWorker {
    pub profile: Profile,
    pub profile_sha256: String,
    pub reach: Reach,
}

const INVALID: &str = "invalid hosted profile";
/// The Miniflare S3 path a loopback dry run serves R2 through (`wrangler dev`'s local R2).
const LOCAL_R2_S3: &str = "/cdn-cgi/local/r2/s3";
/// A bare origin (`scheme://host[:port]`, optionally the local R2 path), and whether it is
/// loopback. Credentials in the URL, queries, fragments and other paths are refused.
fn origin(text: &str, local_path: Option<&str>) -> Result<bool> {
    let url = reqwest::Url::parse(text).map_err(|_| INVALID)?;
    let loopback = axon_front_door::hosted::is_loopback_url(text);
    let scheme_ok = if loopback {
        url.scheme() == "http"
    } else {
        url.scheme() == "https"
    };
    let path_ok = url.path() == "/" || (loopback && Some(url.path()) == local_path);
    if !scheme_ok
        || !path_ok
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(INVALID.into());
    }
    Ok(loopback)
}

impl Profile {
    fn validate(&self) -> Result<Reach> {
        let door = origin(&self.front_door, None)?;
        let s3 = origin(&self.s3_endpoint, Some(LOCAL_R2_S3))?;
        let output = axon_front_door::hosted::bucket_of(&self.output_uri_prefix);
        if self.profile != PROFILE_TAG
            || door != s3
            || output.is_none()
            || !self
                .output_uri_prefix
                .strip_prefix(&format!(
                    "r2://{}/synthetic-orders-v1/",
                    output.as_deref().unwrap_or_default()
                ))
                .and_then(|id| id.strip_suffix('/'))
                .is_some_and(axon_object_commit::synthetic::digest)
            || OutputRootV3::parse(&self.output_uri_prefix).is_err()
            || self.control_bucket.is_empty()
            || !(1..=4).contains(&self.fixtures.len())
        {
            return Err(INVALID.into());
        }
        if !door
            && !r2_account(&self.s3_endpoint)
                .is_some_and(|a| a.len() == 32 && a.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Err(INVALID.into());
        }
        use axon_object_commit::synthetic::{digest, NAMESPACE};
        for (snapshot, fixture) in &self.fixtures {
            let bucket = axon_front_door::hosted::bucket_of(&fixture.table_uri).ok_or(INVALID)?;
            let prefix = format!("{NAMESPACE}{}/{snapshot}/", fixture.manifest_sha256);
            if !digest(snapshot)
                || !digest(&fixture.active_snapshot_sha256)
                || !digest(&fixture.manifest_sha256)
                || fixture.delta_version > 15
                || fixture.table_uri != format!("r2://{bucket}/{prefix}")
                || bucket != self.fixtures_bucket()
                || Some(bucket.as_str()) == output.as_deref()
                || bucket == self.control_bucket
                || Some(self.control_bucket.as_str()) == output.as_deref()
            {
                return Err(INVALID.into());
            }
        }
        if self.safeguards_revision != "9a55ba5e8723fff2979837a4a79af7c3a3404362"
            || !(1..=24).contains(&self.cleanup_ttl_hours)
            || !(1..=u64::from(self.cleanup_ttl_hours) * 3_600_000)
                .contains(&self.expires_at_ms.saturating_sub(now_ms()))
            || !(1..=8 << 20).contains(&self.budget.per_execution.max_scan_bytes)
            || !(1..=128).contains(&self.budget.per_execution.max_tasks)
            || self.budget.per_execution.max_parts == 0
            || self.budget.per_execution.max_object_ops == 0
            || self.budget.per_execution.max_retries != 0
            || self.budget.per_execution.max_cpu_seconds <= 0.0
            || self.budget.per_execution.max_wall_seconds < 0.001
            || self.budget.per_execution.max_usd <= 0.0
            || self.budget.version != 1
            || self.budget.global.window_ms == 0
            || self.budget.global.max_executions == 0
            || self.budget.global.max_scan_bytes == 0
            || self.budget.global.max_usd <= 0.0
            || self.budget.global.max_usd > self.spend_cap_usd
            || self.budget.per_execution.max_usd > self.budget.global.max_usd
            || self.coordinator_secret.len() < 32
            || [
                &self.exchange_read_key,
                &self.exchange_read_secret,
                &self.control_read_key,
                &self.control_read_secret,
            ]
            .iter()
            .any(|v| v.trim().is_empty())
            || self.control_read_key == self.exchange_read_key
        {
            return Err(NOT_AUTHORIZED.into());
        }
        Ok(if door {
            Reach::LoopbackDryRun
        } else {
            Reach::Hosted
        })
    }

    fn fixtures_bucket(&self) -> String {
        let fixture = self.fixtures.values().next().expect("validated");
        axon_front_door::hosted::bucket_of(&fixture.table_uri).unwrap_or_default()
    }

    /// Every bucket the route reads.
    fn buckets(&self) -> Vec<String> {
        let mut buckets = vec![
            self.fixtures_bucket(),
            axon_front_door::hosted::bucket_of(&self.output_uri_prefix).expect("validated"),
            self.control_bucket.clone(),
        ];
        buckets.dedup();
        buckets
    }
}

/// The account in an R2 S3 endpoint host (`<account>.r2.cloudflarestorage.com`).
fn r2_account(endpoint: &str) -> Option<String> {
    let url = reqwest::Url::parse(endpoint).ok()?;
    url.host_str()?
        .strip_suffix(".r2.cloudflarestorage.com")
        .map(str::to_string)
}

impl HostedWorker {
    pub fn load(path: &str, expected_sha: &str, allow_hosted: bool) -> Result<Self> {
        let meta = std::fs::symlink_metadata(path)?;
        #[cfg(unix)]
        let exact_mode = {
            use std::os::unix::fs::PermissionsExt;
            meta.permissions().mode() & 0o7777 == 0o600
        };
        #[cfg(not(unix))]
        let exact_mode = false;
        if !local_worker::private_file(&meta) || !exact_mode || meta.len() > 65536 {
            return Err("expected a private hosted profile".into());
        }
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(65537)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 65536 || sha256_hex(&bytes) != expected_sha {
            return Err(MISMATCH.into());
        }
        let profile: Profile = serde_json::from_slice(&bytes)?;
        let reach = profile.validate()?;
        // A loopback dry run is held to the same cap, owner and allowlist; it reaches no account,
        // so only a hosted profile needs the explicit flag and the account id.
        let hosted = reach == Reach::Hosted;
        let account = if hosted {
            profile.account_id.clone()
        } else {
            Some("0".repeat(32))
        };
        let guard = HostedGuardInput {
            allow_hosted: allow_hosted || !hosted,
            spend_cap_usd: Some(profile.spend_cap_usd),
            stop_owner: Some(profile.stop_owner.clone()).filter(|o| !o.contains('<')),
            account_id: account.clone(),
            bucket_allowlist: profile.bucket_allowlist.clone(),
            buckets_in_use: profile.buckets(),
        };
        if check_hosted(HostedTarget::Cloudflare, &guard).is_err()
            || (hosted && r2_account(&profile.s3_endpoint) != account)
        {
            return Err(NOT_AUTHORIZED.into());
        }
        Ok(Self {
            profile,
            profile_sha256: expected_sha.into(),
            reach,
        })
    }

    /// The front door origin without a trailing slash.
    pub fn front_door(&self) -> String {
        self.profile.front_door.trim_end_matches('/').to_string()
    }

    pub fn execution_id(
        &self,
        req: &OrdersRevenueV1,
        snapshot: &str,
        invocation: &str,
    ) -> Result<String> {
        let fixture = self.profile.fixtures.get(snapshot).ok_or(MISMATCH)?;
        let input_id = local_worker::bound_execution_id(
            req,
            snapshot,
            invocation,
            (
                fixture.delta_version,
                &fixture.active_snapshot_sha256,
                &fixture.manifest_sha256,
            ),
        )?;
        let caller = req
            .caller_scope_sha256
            .as_deref()
            .filter(|caller| axon_object_commit::synthetic::digest(caller))
            .ok_or(MISMATCH)?;
        let deadline = self.deadline(req)?;
        Ok(sha256_hex(&serde_json::to_vec(&(
            "synthetic-orders-v1",
            input_id,
            caller,
            deadline,
            &self.profile_sha256,
        ))?))
    }

    pub fn deadline(&self, req: &OrdersRevenueV1) -> Result<u64> {
        let deadline = req
            .deadline_at_ms
            .ok_or(MISMATCH)?
            .min(self.profile.expires_at_ms);
        if deadline <= now_ms() {
            return Err(Refusal("DEADLINE_EXCEEDED").into());
        }
        Ok(deadline)
    }

    /// The exchange and control stores, read-only credentials, classified as the profile is.
    pub fn output(&self) -> Result<(OutputRootV3, Arc<dyn CommitStore>)> {
        let p = &self.profile;
        let (root, store, reach) = axon_front_door::deploy::output_only(&|key| {
            Some(match key {
                "OUTPUT_URI_PREFIX" => p.output_uri_prefix.clone(),
                "CONTROL_BUCKET" => p.control_bucket.clone(),
                "OUTPUT_AWS_ENDPOINT" => p.s3_endpoint.clone(),
                "OUTPUT_AWS_REGION" => "auto".into(),
                "OUTPUT_AWS_ACCESS_KEY_ID" => p.exchange_read_key.clone(),
                "OUTPUT_AWS_SECRET_ACCESS_KEY" => p.exchange_read_secret.clone(),
                "CONTROL_AWS_ACCESS_KEY_ID" => p.control_read_key.clone(),
                "CONTROL_AWS_SECRET_ACCESS_KEY" => p.control_read_secret.clone(),
                "OUTPUT_AWS_ALLOW_HTTP" if self.reach == Reach::LoopbackDryRun => "true".into(),
                _ => return None,
            })
        })?;
        if reach.is_hosted() != (self.reach == Reach::Hosted) {
            return Err(INVALID.into());
        }
        Ok((root, store))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn profile() -> Value {
        let snapshot = "a".repeat(64);
        let manifest = "b".repeat(64);
        let account = "c".repeat(32);
        json!({"profile": PROFILE_TAG, "front_door":"https://synthetic.example",
            "account_id":account,"s3_endpoint":format!("https://{account}.r2.cloudflarestorage.com"),
            "output_uri_prefix":format!("r2://exchange/synthetic-orders-v1/{snapshot}/"),"control_bucket":"control",
            "coordinator_secret":"x".repeat(32),"exchange_read_key":"exchange-r","exchange_read_secret":"test",
            "control_read_key":"control-r","control_read_secret":"test","cleanup_ttl_hours":1,"expires_at_ms":now_ms()+60_000,
            "safeguards_revision":"9a55ba5e8723fff2979837a4a79af7c3a3404362","bucket_allowlist":["tables","exchange","control"],
            "spend_cap_usd":1,"stop_owner":"test owner",
            "budget":{"version":1,"per_execution":{
                "max_scan_bytes":8388608,"max_tasks":128,"max_parts":128,"max_object_ops":2048,"max_retries":0,
                "max_cpu_seconds":10.0,"max_wall_seconds":10.0,"max_usd":0.01},
                "global":{"window_ms":86400000,"max_usd":1,"max_scan_bytes":100000000,"max_executions":100}},"fixtures":{snapshot.clone():{
                "delta_version":0,"active_snapshot_sha256":"d".repeat(64),"manifest_sha256":manifest,
                "table_uri":format!("r2://tables/synthetic-orders-v1/{manifest}/{snapshot}/")}}})
    }

    #[test]
    fn synthetic_id_requires_and_binds_scope_deadline_and_profile() {
        let p: Profile = serde_json::from_value(profile()).unwrap();
        let mut route = HostedWorker {
            profile: p,
            profile_sha256: "e".repeat(64),
            reach: Reach::Hosted,
        };
        let mut req: OrdersRevenueV1 = serde_json::from_value(json!({
            "contract":"orders_revenue_v1","delta_directory":"/tmp","delta_version":0,
            "active_snapshot_sha256":"d".repeat(64),"manifest_sha256":"b".repeat(64),
            "start_date":"2026-01-01","end_date":"2026-02-01","status":"paid","deadline_ms":10000,
        }))
        .unwrap();
        let snapshot = "a".repeat(64);
        assert!(route.execution_id(&req, &snapshot, "inv").is_err());
        req.caller_scope_sha256 = Some("f".repeat(64));
        assert!(route.execution_id(&req, &snapshot, "inv").is_err());
        let deadline = now_ms() + 10_000;
        req.deadline_at_ms = Some(deadline);
        let id = route.execution_id(&req, &snapshot, "inv").unwrap();
        req.deadline_at_ms = Some(deadline - 1);
        assert_ne!(route.execution_id(&req, &snapshot, "inv").unwrap(), id);
        req.deadline_at_ms = Some(deadline);
        req.caller_scope_sha256 = Some("1".repeat(64));
        assert_ne!(route.execution_id(&req, &snapshot, "inv").unwrap(), id);
        req.caller_scope_sha256 = Some("f".repeat(64));
        route.profile_sha256 = "a".repeat(64);
        assert_ne!(route.execution_id(&req, &snapshot, "inv").unwrap(), id);
    }

    #[test]
    fn synthetic_id_matches_turntable_golden_vector() {
        let mut p: Profile = serde_json::from_value(profile()).unwrap();
        p.expires_at_ms = 4_000_000_000_000;
        let route = HostedWorker {
            profile: p,
            profile_sha256: "e".repeat(64),
            reach: Reach::Hosted,
        };
        let req: OrdersRevenueV1 = serde_json::from_value(json!({
            "contract":"orders_revenue_v1","delta_directory":"/tmp","delta_version":0,
            "active_snapshot_sha256":"d".repeat(64),"manifest_sha256":"b".repeat(64),
            "start_date":"2026-01-01","end_date":"2026-02-01","status":"paid","deadline_ms":10000,
            "deadline_at_ms":4_000_000_001_000u64,
            "caller_scope_sha256":"839ca0790a1d9cb5f1fec9accbcc14f30b73c578390430bb8ca558f0732b3e6b",
        })).unwrap();
        assert_eq!(
            route.execution_id(&req, &"a".repeat(64), "inv").unwrap(),
            "47d544b021426e92e34ddbec895635b23c0240e2545b86d66fb10eb8b229854b"
        );
    }

    #[test]
    fn prerequisites_are_checked_without_contacting_any_endpoint() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let load = |p: Value, allow| {
            let bytes = serde_json::to_vec(&p).unwrap();
            std::fs::write(file.path(), &bytes).unwrap();
            HostedWorker::load(file.path().to_str().unwrap(), &sha256_hex(&bytes), allow)
        };
        assert!(load(profile(), true).is_ok());
        assert!(load(profile(), false).is_err());
        for (key, bad) in [
            ("account_id", json!(null)),
            ("spend_cap_usd", json!(0)),
            ("stop_owner", json!(" ")),
            ("bucket_allowlist", json!(["tables"])),
            ("control_read_key", json!("")),
            ("exchange_read_secret", json!("")),
            ("cleanup_ttl_hours", json!(0)),
            ("expires_at_ms", json!(0)),
            ("safeguards_revision", json!("unverified")),
            ("fixtures", json!({})),
            ("front_door", json!("http://127.0.0.1:2")),
            ("output_uri_prefix", json!("r2://exchange/")),
        ] {
            let mut p = profile();
            p[key] = bad;
            assert!(load(p, true).is_err(), "{key}");
        }
        let mut p = profile();
        p["fixtures"]["a".repeat(64)]["table_uri"] = json!("r2://tables/customer/");
        assert!(load(p, true).is_err());
        std::fs::set_permissions(file.path(), std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(load(profile(), true).is_err());
    }
}
