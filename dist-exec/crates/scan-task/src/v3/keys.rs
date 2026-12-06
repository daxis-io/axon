//! Deterministic object keys for contract version 3.
//!
//! Every key is derived from validated identifiers under one output root, which is parsed with
//! the shared [`crate::location`] rules. Each identifier is one path segment, checked with
//! [`location::validate_segment`] and percent-encoded with [`location::encode_segment`]. The key
//! is built as a canonical **absolute** URL under the root (so an identifier such as `job:1` is
//! never mistaken for a URL scheme) and resolved with [`TableRoot::resolve_file`], so every key
//! is strictly below the root. The returned [`ResolvedLocation`] carries the canonical URL and the
//! once-decoded object key that stores use.
//!
//! Coordinator records live under `_control/`, apart from the data executors write, so a
//! deployment can deny executors that prefix:
//!
//! ```text
//! <root>/_control/<execution>/_execution.json                           execution record (CAS)
//! <root>/_control/<execution>/<stage>/_stage.json                       stage plan (create-only)
//! <root>/_control/<execution>/<stage>/_seal.json                        stage outcome: seal or closure (create-only)
//! <root>/_control/<execution>/<stage>/<task>/_fence.json                task fence record (CAS)
//! <root>/<execution>/<stage>/<task>/<fence>/<invocation>/_receipt.json          receipt
//! <root>/<execution>/<stage>/<task>/<fence>/<invocation>/_manifest/<page>.json  manifest page
//! <root>/<execution>/<stage>/<task>/<fence>/<invocation>/<partition>/<sequence>.<ext>  part
//! ```
//!
//! `<fence>` and `<sequence>` are 20-digit and `<partition>` and `<page>` 10-digit zero-padded
//! decimals, so listing order is numeric order. Identifiers never start with `_`, so the
//! protocol's `_`-prefixed names cannot collide with them.
use crate::location::{self, LocationError, ResolvedLocation, TableRoot};

use super::{validate_id, PartCodecV3, TaskIdentityV3, ValidationErrorV3, MAX_KEY_BYTES_V3};

pub const CONTROL_DIR: &str = "_control";
pub const EXECUTION_RECORD_NAME: &str = "_execution.json";
pub const STAGE_PLAN_NAME: &str = "_stage.json";
pub const STAGE_SEAL_NAME: &str = "_seal.json";
pub const TASK_FENCE_NAME: &str = "_fence.json";
pub const RECEIPT_NAME: &str = "_receipt.json";
pub const MANIFEST_DIR: &str = "_manifest";

/// An output root: where a stage writes and where its coordinator keeps its records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputRootV3 {
    root: TableRoot,
}

/// A canonical data object under a stage's data prefix ([`OutputRootV3::classify`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StageObjectV3 {
    /// An object of one attempt invocation, at exactly its derived key.
    Attempt {
        task_id: String,
        fence: u64,
        invocation_id: String,
        object: AttemptObjectV3,
    },
    /// Anything else under the stage's data prefix: not ours to interpret or delete.
    Unknown,
}

/// A canonical object under an attempt prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptObjectV3 {
    Receipt,
    ManifestPage(u32),
    Part {
        partition: u32,
        sequence: u64,
        codec: PartCodecV3,
    },
}

fn fence_segment(fence: u64) -> String {
    format!("{fence:020}")
}

fn page_name(page: u32) -> String {
    format!("{page:010}.json")
}

impl OutputRootV3 {
    pub fn parse(uri: &str) -> Result<Self, LocationError> {
        TableRoot::parse(uri).map(|root| Self { root })
    }

    /// The canonical root URL, with a trailing slash.
    pub fn url(&self) -> String {
        self.root.url()
    }

    pub fn table_root(&self) -> &TableRoot {
        &self.root
    }

    /// True when `other` is this root or lies below it.
    pub fn contains(&self, other: &OutputRootV3) -> bool {
        self.root.contains_root(&other.root)
    }

    /// The object-key prefix of everything below the root (empty for a bucket root).
    pub fn object_prefix(&self) -> String {
        self.root.object_prefix()
    }

    fn resolve(&self, segments: &[&str]) -> Result<ResolvedLocation, ValidationErrorV3> {
        // Build the canonical absolute URL under the root, then resolve it: a relative path's
        // first segment could otherwise parse as a URL scheme (`job:1/...`).
        let mut url = self.root.url();
        for (i, segment) in segments.iter().enumerate() {
            location::validate_segment(segment).map_err(|e| ValidationErrorV3::InvalidKey {
                key: (*segment).into(),
                reason: e.to_string(),
            })?;
            if i > 0 {
                url.push('/');
            }
            url.push_str(&location::encode_segment(segment));
        }
        let resolved = self
            .root
            .resolve_file(&url)
            .map_err(|e| ValidationErrorV3::InvalidKey {
                key: url.clone(),
                reason: e.to_string(),
            })?;
        if resolved.object_key.len() > MAX_KEY_BYTES_V3 {
            return Err(ValidationErrorV3::InvalidKey {
                key: resolved.object_key.chars().take(MAX_KEY_BYTES_V3).collect(),
                reason: "longer than 1024 bytes".into(),
            });
        }
        Ok(resolved)
    }

    fn prefix(&self, segments: &[&str]) -> Result<String, ValidationErrorV3> {
        // Resolve a placeholder child, then cut it off: the prefix is exactly the parent of a
        // valid key, with its trailing slash.
        let mut with_child = segments.to_vec();
        with_child.push("_");
        let key = self.resolve(&with_child)?.object_key;
        Ok(key[..key.len() - 1].to_string())
    }

    /// `<root>/_control/` as an object-key prefix: coordinator-only records.
    pub fn control_prefix(&self) -> Result<String, ValidationErrorV3> {
        self.prefix(&[CONTROL_DIR])
    }

    /// `<root>/<execution>/` as an object-key prefix (executor data).
    pub fn execution_prefix(&self, execution_id: &str) -> Result<String, ValidationErrorV3> {
        validate_id("execution_id", execution_id)?;
        self.prefix(&[execution_id])
    }

    /// `<root>/<execution>/<stage>/` as an object-key prefix (executor data).
    pub fn stage_prefix(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<String, ValidationErrorV3> {
        validate_id("execution_id", execution_id)?;
        validate_id("stage_id", stage_id)?;
        self.prefix(&[execution_id, stage_id])
    }

    pub fn execution_record(
        &self,
        execution_id: &str,
    ) -> Result<ResolvedLocation, ValidationErrorV3> {
        validate_id("execution_id", execution_id)?;
        self.resolve(&[CONTROL_DIR, execution_id, EXECUTION_RECORD_NAME])
    }

    pub fn stage_plan(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<ResolvedLocation, ValidationErrorV3> {
        validate_id("execution_id", execution_id)?;
        validate_id("stage_id", stage_id)?;
        self.resolve(&[CONTROL_DIR, execution_id, stage_id, STAGE_PLAN_NAME])
    }

    /// The stage outcome key: its seal, or its closure tombstone.
    pub fn stage_seal(
        &self,
        execution_id: &str,
        stage_id: &str,
    ) -> Result<ResolvedLocation, ValidationErrorV3> {
        validate_id("execution_id", execution_id)?;
        validate_id("stage_id", stage_id)?;
        self.resolve(&[CONTROL_DIR, execution_id, stage_id, STAGE_SEAL_NAME])
    }

    pub fn task_fence(
        &self,
        execution_id: &str,
        stage_id: &str,
        task_id: &str,
    ) -> Result<ResolvedLocation, ValidationErrorV3> {
        validate_id("execution_id", execution_id)?;
        validate_id("stage_id", stage_id)?;
        validate_id("task_id", task_id)?;
        self.resolve(&[
            CONTROL_DIR,
            execution_id,
            stage_id,
            task_id,
            TASK_FENCE_NAME,
        ])
    }

    /// `<root>/<execution>/<stage>/<task>/<fence>/<invocation>/` as an object-key prefix.
    pub fn attempt_prefix(&self, id: &TaskIdentityV3) -> Result<String, ValidationErrorV3> {
        id.validate()?;
        let fence = fence_segment(id.fence);
        self.prefix(&[
            &id.execution_id,
            &id.stage_id,
            &id.task_id,
            &fence,
            &id.invocation_id,
        ])
    }

    pub fn receipt(&self, id: &TaskIdentityV3) -> Result<ResolvedLocation, ValidationErrorV3> {
        id.validate()?;
        let fence = fence_segment(id.fence);
        self.resolve(&[
            &id.execution_id,
            &id.stage_id,
            &id.task_id,
            &fence,
            &id.invocation_id,
            RECEIPT_NAME,
        ])
    }

    pub fn manifest_page(
        &self,
        id: &TaskIdentityV3,
        page: u32,
    ) -> Result<ResolvedLocation, ValidationErrorV3> {
        id.validate()?;
        let fence = fence_segment(id.fence);
        let page = page_name(page);
        self.resolve(&[
            &id.execution_id,
            &id.stage_id,
            &id.task_id,
            &fence,
            &id.invocation_id,
            MANIFEST_DIR,
            &page,
        ])
    }

    pub fn part(
        &self,
        id: &TaskIdentityV3,
        partition: u32,
        sequence: u64,
        codec: PartCodecV3,
    ) -> Result<ResolvedLocation, ValidationErrorV3> {
        id.validate()?;
        let fence = fence_segment(id.fence);
        let partition = format!("{partition:010}");
        let name = format!("{sequence:020}.{}", codec.extension());
        self.resolve(&[
            &id.execution_id,
            &id.stage_id,
            &id.task_id,
            &fence,
            &id.invocation_id,
            &partition,
            &name,
        ])
    }

    /// Classifies an object key under `stage_prefix(execution_id, stage_id)` (the data
    /// namespace); `None` for a key outside it. An object is an [`StageObjectV3::Attempt`] only
    /// when its key is **exactly** the key this root derives for that identity and object, so a
    /// nested root's objects or unknown tails are never mistaken for attempt data. Used by
    /// garbage collection, never for visibility.
    pub fn classify(
        &self,
        execution_id: &str,
        stage_id: &str,
        object_key: &str,
    ) -> Option<StageObjectV3> {
        let prefix = self.stage_prefix(execution_id, stage_id).ok()?;
        let rest = object_key.strip_prefix(&prefix)?;
        let parts: Vec<&str> = rest.split('/').collect();
        let [task, fence, invocation, tail @ ..] = parts.as_slice() else {
            return Some(StageObjectV3::Unknown);
        };
        let (Some(fence), Some(object)) = (parse_fixed(fence, 20), classify_attempt_tail(tail))
        else {
            return Some(StageObjectV3::Unknown);
        };
        let identity = TaskIdentityV3 {
            execution_id: execution_id.into(),
            // The digest is not part of any key; any valid value derives the same key.
            plan_digest: "0".repeat(64),
            stage_id: stage_id.into(),
            task_id: (*task).into(),
            fence,
            invocation_id: (*invocation).into(),
        };
        let derived = match &object {
            AttemptObjectV3::Receipt => self.receipt(&identity),
            AttemptObjectV3::ManifestPage(page) => self.manifest_page(&identity, *page),
            AttemptObjectV3::Part {
                partition,
                sequence,
                codec,
            } => self.part(&identity, *partition, *sequence, *codec),
        };
        Some(match derived {
            Ok(derived) if derived.object_key == object_key => StageObjectV3::Attempt {
                task_id: identity.task_id,
                fence,
                invocation_id: identity.invocation_id,
                object,
            },
            _ => StageObjectV3::Unknown,
        })
    }
}

fn parse_fixed(text: &str, digits: usize) -> Option<u64> {
    if text.len() == digits && text.bytes().all(|b| b.is_ascii_digit()) {
        text.parse().ok()
    } else {
        None
    }
}

fn classify_attempt_tail(tail: &[&str]) -> Option<AttemptObjectV3> {
    match tail {
        [RECEIPT_NAME] => Some(AttemptObjectV3::Receipt),
        [MANIFEST_DIR, page] => page
            .strip_suffix(".json")
            .and_then(|p| parse_fixed(p, 10))
            .and_then(|p| u32::try_from(p).ok())
            .map(AttemptObjectV3::ManifestPage),
        [partition, name] => {
            let partition = parse_fixed(partition, 10).and_then(|p| u32::try_from(p).ok())?;
            let (sequence, extension) = name.split_once('.')?;
            let sequence = parse_fixed(sequence, 20)?;
            let codec = [PartCodecV3::Parquet, PartCodecV3::ArrowIpcStream]
                .into_iter()
                .find(|c| c.extension() == extension)?;
            Some(AttemptObjectV3::Part {
                partition,
                sequence,
                codec,
            })
        }
        _ => None,
    }
}
