//! The hash route's skew controls at run time: the per-partition histogram of a sealed exchange
//! stage, read from its manifests alone (no part), before any join starts.
//!
//! The walk goes seal → every winner's receipt → its manifest pages (one page at a time),
//! verified by the commit protocol's consumer exactly as a join's reads are (size, SHA-256,
//! identity, dense sequences, totals). Every document is **reserved before it is read** against
//! [`HISTOGRAM_BUFFER_BYTES`] at [`axon_join_task::DOCUMENT_DECODE_FACTOR`] times its declared
//! size (the seal for the whole walk; the current receipt and page), so an unaffordable stage is
//! a typed `LimitExceeded`, never an unbounded read. The coordinator keeps one
//! [`PartitionLoad`] (bytes, rows, parts) per partition: `P` counters, never a row.
use axon_join_task::DOCUMENT_DECODE_FACTOR;
use axon_object_commit::{ConsumeError, ConsumerOptions, SealedInput};
use axon_scan_coordinator::{JoinPlan, PartitionLoad};
use axon_scan_task::v3::{JoinSideV3, ObjectRefV3, SealedInputRefV3};
use axon_scan_task::LeafErrorKindV1;

use super::{JoinRunError, Run};

/// The coordinator's read budget for one histogram walk (documents at
/// [`DOCUMENT_DECODE_FACTOR`] times their declared sizes).
pub const HISTOGRAM_BUFFER_BYTES: u64 = 192 << 20;

/// `side`'s sealed exchange as one [`PartitionLoad`] per partition (see the module docs).
pub(super) async fn histogram(
    run: &Run<'_>,
    plan: &JoinPlan,
    side: JoinSideV3,
    seal: &ObjectRefV3,
) -> Result<Vec<PartitionLoad>, JoinRunError> {
    let stage = plan.stage(side);
    let over = |what: &str, held: u64| JoinRunError::Task {
        stage: stage.stage_id.clone(),
        task_id: "*".into(),
        kind: LeafErrorKindV1::LimitExceeded,
        message: format!(
            "the skew histogram would hold {held} accounted bytes reading {what} (documents at \
             {DOCUMENT_DECODE_FACTOR}x their size), over its {HISTOGRAM_BUFFER_BYTES}-byte budget"
        ),
    };
    let sealed_bytes = seal.bytes.saturating_mul(DOCUMENT_DECODE_FACTOR);
    if sealed_bytes > HISTOGRAM_BUFFER_BYTES {
        return Err(over("the seal", sealed_bytes));
    }
    // Typed as a join's own read of the same documents would be: a verified object over a
    // budget is a cap, a structural failure (size, SHA-256, identity, sequences, totals) is
    // corruption, anything else a retryable read.
    let typed = |kind: LeafErrorKindV1, message: String| JoinRunError::Task {
        stage: stage.stage_id.clone(),
        task_id: "*".into(),
        kind,
        message: format!(
            "reading the {} exchange's manifests for the skew histogram: {message}",
            stage.stage_id
        ),
    };
    let commit = |e: ConsumeError| {
        let kind = if let ConsumeError::TooLarge { .. } = e {
            LeafErrorKindV1::LimitExceeded
        } else if e.is_structural() {
            LeafErrorKindV1::Corrupt
        } else {
            LeafErrorKindV1::Io
        };
        typed(kind, e.to_string())
    };
    let reference = SealedInputRefV3 {
        port: 0,
        input_root: plan.output_root.clone(),
        stage_id: stage.stage_id.clone(),
        partition: 0,
        schema_fingerprint: stage.fingerprint.clone(),
        seal: seal.clone(),
    };
    let sealed = SealedInput::open_with(
        run.output,
        &reference,
        &plan.execution_id,
        &plan.plan_digest,
        run.authorized,
        ConsumerOptions {
            // Entries only: no part is ever read through this input.
            max_part_bytes: 1,
            retries: 3,
        },
    )
    .await
    .map_err(commit)?;
    let mut loads = vec![PartitionLoad::default(); plan.num_partitions as usize];
    let mut cursor = sealed.entries();
    let mut receipt = 0u64;
    let mut refused = None;
    loop {
        let next = cursor
            .next_budgeted(|what, object| {
                let documents = if what == "receipt" {
                    receipt = object.bytes;
                    object.bytes
                } else {
                    receipt.saturating_add(object.bytes)
                };
                let held = documents
                    .saturating_mul(DOCUMENT_DECODE_FACTOR)
                    .saturating_add(sealed_bytes);
                if held > HISTOGRAM_BUFFER_BYTES {
                    refused = Some((what, held));
                    return Err(ConsumeError::TooLarge {
                        what,
                        key: object.key.clone(),
                        limit: HISTOGRAM_BUFFER_BYTES,
                        size: held,
                    });
                }
                Ok(())
            })
            .await;
        let next = match next {
            Ok(next) => next,
            Err(_) if refused.is_some() => {
                let (what, held) = refused.unwrap_or_default();
                return Err(over(what, held));
            }
            Err(e) => return Err(commit(e)),
        };
        let Some((_, entry)) = next else { break };
        let load = loads.get_mut(entry.partition as usize).ok_or_else(|| {
            typed(
                LeafErrorKindV1::Corrupt,
                format!(
                    "part {} names partition {} of {}",
                    entry.key, entry.partition, plan.num_partitions
                ),
            )
        })?;
        load.bytes = load.bytes.saturating_add(entry.bytes);
        load.rows = load.rows.saturating_add(entry.rows);
        load.parts += 1;
    }
    Ok(loads)
}
