//! Reading a published export back, verifying everything on the way.
//!
//! The walk uses only contract version 3 documents and bounded `CommitStore::get`, never a
//! listing, and checks every derived key **before** it reads it:
//!
//! 1. the execution record (validated; this execution and plan digest; `Published` with exactly
//!    this stage and seal);
//! 2. the seal (at its derived key; size, SHA-256; validated; execution, plan, stage, root,
//!    schema fingerprint and a Parquet export);
//! 3. each winner's receipt (at the key derived from the sealed winner; size, SHA-256; identity,
//!    output, schema, partitioning and totals as sealed);
//! 4. its manifest pages, last to first (each at its derived key; size, SHA-256; derived part
//!    keys, codec, partitions, dense sequences);
//! 5. every part (size, SHA-256, and through the Parquet inspector the schema fingerprint, the
//!    footer's row count against the entry and the partition values against the columns).
//!
//! Each verified page's parts are visited as soon as the page is read (an export has no global
//! order), so at most one page is held at a time; [`ReadbackTotals`] reports the most entries
//! and page bytes held at once. Totals use checked arithmetic. Any mismatch is an error, never a
//! partial result.
use axon_object_commit::CommitStore;
use axon_scan_task::v3::{
    CompletionReceiptV3, ExecutionRecordV3, ExecutionStateV3, ManifestPageV3, ObjectRefV3,
    OutputKindV3, OutputRootV3, PartEntryV3, StageSealV3, TaskIdentityV3,
    MAX_EXECUTION_RECORD_BYTES_V3, MAX_PAGE_BYTES_V3, MAX_RECEIPT_BYTES_V3,
    MAX_STAGE_OUTCOME_BYTES_V3,
};
use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::SealedExport;

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Reads a referenced object with its declared size as the read limit (which must fit
/// `ceiling`), so nothing larger is ever buffered, then checks size and SHA-256.
async fn fetch(
    store: &dyn CommitStore,
    what: &str,
    object: &ObjectRefV3,
    ceiling: u64,
) -> Result<Bytes, String> {
    if object.bytes > ceiling {
        return Err(format!(
            "{what} {} declares {} bytes, over the {ceiling}-byte ceiling",
            object.key, object.bytes
        ));
    }
    let stored = store
        .get(&object.key, object.bytes)
        .await
        .map_err(|e| format!("{what} {}: {e}", object.key))?
        .ok_or_else(|| format!("{what} {} is missing", object.key))?;
    if stored.bytes.len() as u64 != object.bytes {
        return Err(format!(
            "{what} {} has {} bytes, expected {}",
            object.key,
            stored.bytes.len(),
            object.bytes
        ));
    }
    if sha256_hex(&stored.bytes) != object.checksum.value {
        return Err(format!("{what} {} fails its SHA-256", object.key));
    }
    Ok(stored.bytes)
}

fn text(bytes: &[u8]) -> Result<&str, String> {
    std::str::from_utf8(bytes).map_err(|e| e.to_string())
}

fn add(total: &mut u64, n: u64) -> Result<(), String> {
    *total = total.checked_add(n).ok_or("readback totals overflow")?;
    Ok(())
}

/// One verified part: its manifest entry, the task that wrote it and its bytes.
#[derive(Debug, Clone)]
pub struct VerifiedExportPart {
    pub task_id: String,
    pub entry: PartEntryV3,
    pub bytes: Bytes,
}

/// Totals of a readback, and the metadata it held at once.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadbackTotals {
    pub tasks: u64,
    pub parts: u64,
    pub rows: u64,
    pub bytes: u64,
    pub pages: u64,
    /// The most manifest entries held at once (at most one page's: 1,024).
    pub max_entries_held: u64,
    /// The largest manifest page read (the metadata bytes held at once).
    pub max_page_bytes: u64,
}

/// Walks a published export and calls `visit` for every verified part, winner by winner in plan
/// order, each winner's pages last to first and each page's parts in sequence order.
/// `authorized` must contain the export's root.
pub async fn read_export(
    store: &dyn CommitStore,
    export: &SealedExport,
    authorized: &OutputRootV3,
    mut visit: impl FnMut(VerifiedExportPart) -> Result<(), String>,
) -> Result<ReadbackTotals, String> {
    read_export_bounded(store, export, authorized, 256 << 20, &mut visit).await
}

/// [`read_export`] with a per-part read budget (`max_part_bytes`).
pub async fn read_export_bounded(
    store: &dyn CommitStore,
    export: &SealedExport,
    authorized: &OutputRootV3,
    max_part_bytes: u64,
    visit: &mut (impl FnMut(VerifiedExportPart) -> Result<(), String> + ?Sized),
) -> Result<ReadbackTotals, String> {
    let inspector = axon_scan_leaf::export::ParquetPartInspector;
    read_export_inspected(store, export, authorized, max_part_bytes, &inspector, visit).await
}

/// [`read_export_bounded`] with the part inspector that derives each part's fingerprint (an
/// ordered result's parts declare the ordered fingerprint through
/// `axon_scan_leaf::export::OrderedParquetInspector`).
pub async fn read_export_inspected(
    store: &dyn CommitStore,
    export: &SealedExport,
    authorized: &OutputRootV3,
    max_part_bytes: u64,
    inspector: &dyn axon_object_commit::PartInspector,
    visit: &mut (impl FnMut(VerifiedExportPart) -> Result<(), String> + ?Sized),
) -> Result<ReadbackTotals, String> {
    let root = OutputRootV3::parse(&export.output_root).map_err(|e| e.to_string())?;
    if !authorized.contains(&root) {
        return Err(format!("{} is not inside {}", root.url(), authorized.url()));
    }
    // 1. Publication: the execution record, validated, names exactly this seal.
    let record_key = root
        .execution_record(&export.execution_id)
        .map_err(|e| e.to_string())?
        .object_key;
    let record = store
        .get(&record_key, MAX_EXECUTION_RECORD_BYTES_V3)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("the execution record is missing")?;
    let record = ExecutionRecordV3::from_json(text(&record.bytes)?).map_err(|e| e.to_string())?;
    record.validate().map_err(|e| e.to_string())?;
    if record.execution_id != export.execution_id || record.plan_digest != export.plan_digest {
        return Err("the execution record is another execution or plan".into());
    }
    match &record.state {
        ExecutionStateV3::Published { stage_id, seal, .. }
            if *stage_id == export.stage_id && *seal == export.seal => {}
        other => return Err(format!("the export is not published: {other:?}")),
    }
    // 2. The seal, at its derived key.
    let seal_key = root
        .stage_seal(&export.execution_id, &export.stage_id)
        .map_err(|e| e.to_string())?
        .object_key;
    if export.seal.key != seal_key {
        return Err(format!(
            "seal {} is not at its derived key {seal_key}",
            export.seal.key
        ));
    }
    let seal = StageSealV3::from_json(text(
        &fetch(store, "seal", &export.seal, MAX_STAGE_OUTCOME_BYTES_V3).await?,
    )?)
    .map_err(|e| e.to_string())?;
    seal.validate().map_err(|e| e.to_string())?;
    if seal.execution_id != export.execution_id
        || seal.plan_digest != export.plan_digest
        || seal.stage_id != export.stage_id
        || OutputRootV3::parse(&seal.output_root).ok().as_ref() != Some(&root)
        || seal.schema_fingerprint != export.schema_fingerprint
        || seal.output != OutputKindV3::ParquetExport
    {
        return Err("the seal does not describe this Parquet export".into());
    }
    let mut totals = ReadbackTotals::default();
    for winner in &seal.winners {
        // 3. The receipt, at the key derived from the sealed winner.
        let identity = TaskIdentityV3 {
            execution_id: seal.execution_id.clone(),
            plan_digest: seal.plan_digest.clone(),
            stage_id: seal.stage_id.clone(),
            task_id: winner.task_id.clone(),
            fence: winner.fence,
            invocation_id: winner.invocation_id.clone(),
        };
        identity.validate().map_err(|e| e.to_string())?;
        let receipt_key = root
            .receipt(&identity)
            .map_err(|e| e.to_string())?
            .object_key;
        if winner.receipt.receipt.key != receipt_key {
            return Err(format!(
                "receipt of {} is not at its derived key",
                winner.task_id
            ));
        }
        let receipt = CompletionReceiptV3::from_json(text(
            &fetch(
                store,
                "receipt",
                &winner.receipt.receipt,
                MAX_RECEIPT_BYTES_V3,
            )
            .await?,
        )?)
        .map_err(|e| e.to_string())?;
        receipt.validate().map_err(|e| e.to_string())?;
        if receipt.identity != identity {
            return Err(format!(
                "receipt of {} is not the sealed winner",
                winner.task_id
            ));
        }
        if receipt.output != seal.output
            || receipt.partitioning != seal.partitioning
            || receipt.schema_fingerprint != seal.schema_fingerprint
            || receipt.totals != winner.receipt.totals
        {
            return Err(format!(
                "receipt of {} differs from the seal",
                winner.task_id
            ));
        }
        receipt.validate_keys(&root).map_err(|e| e.to_string())?;
        // 4. Pages, last to first, each visited as soon as it is verified.
        let mut seen = ReadbackTotals::default();
        let mut next = receipt.first_page.clone();
        let mut expected_page = receipt.totals.pages;
        let mut expected_end = receipt.totals.parts;
        while let Some(page_ref) = next {
            expected_page = expected_page
                .checked_sub(1)
                .ok_or("more pages than the receipt lists")?;
            let page_key = root
                .manifest_page(&identity, expected_page)
                .map_err(|e| e.to_string())?
                .object_key;
            if page_ref.key != page_key {
                return Err(format!("page {} is not at its derived key", page_ref.key));
            }
            let page = ManifestPageV3::from_json(text(
                &fetch(store, "page", &page_ref, MAX_PAGE_BYTES_V3).await?,
            )?)
            .map_err(|e| e.to_string())?;
            page.validate().map_err(|e| e.to_string())?;
            page.validate_against(&receipt, &root)
                .map_err(|e| e.to_string())?;
            let (first, last) = match (page.entries.first(), page.entries.last()) {
                (Some(f), Some(l)) => (f.sequence, l.sequence),
                _ => return Err("an empty page".into()),
            };
            if page.page != expected_page || last.checked_add(1) != Some(expected_end) {
                return Err("manifest pages or sequences are not dense".into());
            }
            totals.max_entries_held = totals.max_entries_held.max(page.entries.len() as u64);
            totals.max_page_bytes = totals.max_page_bytes.max(page_ref.bytes);
            add(&mut totals.pages, 1)?;
            expected_end = first;
            next = page.next;
            // 5. Parts (their derived keys were checked with the page).
            for entry in page.entries {
                let object = ObjectRefV3 {
                    key: entry.key.clone(),
                    bytes: entry.bytes,
                    checksum: entry.checksum.clone(),
                };
                let bytes = fetch(store, "part", &object, max_part_bytes).await?;
                let fingerprint = inspector.inspect_entry(&entry, &bytes)?;
                if fingerprint != seal.schema_fingerprint {
                    return Err(format!("part {} declares another schema", entry.key));
                }
                add(&mut seen.parts, 1)?;
                add(&mut seen.rows, entry.rows)?;
                add(&mut seen.bytes, entry.bytes)?;
                visit(VerifiedExportPart {
                    task_id: winner.task_id.clone(),
                    entry,
                    bytes,
                })?;
            }
        }
        if expected_page != 0 || expected_end != 0 {
            return Err(format!("manifest of {} is incomplete", winner.task_id));
        }
        let t = &receipt.totals;
        if (seen.parts, seen.rows, seen.bytes) != (t.parts, t.rows, t.bytes) {
            return Err(format!(
                "parts of {} do not add up to the receipt",
                winner.task_id
            ));
        }
        add(&mut totals.tasks, 1)?;
        add(&mut totals.parts, seen.parts)?;
        add(&mut totals.rows, seen.rows)?;
        add(&mut totals.bytes, seen.bytes)?;
    }
    let t = &seal.totals;
    if (totals.tasks, totals.parts, totals.rows, totals.bytes)
        != (t.tasks, t.parts, t.rows, t.bytes)
    {
        return Err("parts do not add up to the seal".into());
    }
    Ok(totals)
}
