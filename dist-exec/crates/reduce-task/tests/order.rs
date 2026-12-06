//! Keys ascend strictly **across** one input task's parts (in sequence order), not only within a
//! part: a winning receipt naming two parts that both hold one group would otherwise merge that
//! group twice. The same group from different winning tasks merges, as it must.
mod support;

use axon_scan_task::LeafErrorKindV1;
use support::*;

fn ids(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("t{i}")).collect()
}

#[tokio::test]
async fn keys_ascend_across_one_tasks_parts() {
    // One task, two parts that both hold (k = 7, COUNT 1): corrupt, never a count of 2.
    for page_entries in [1024, 1] {
        let sealed = sealed_stage(
            "s3://exchange/order-dup/",
            "e-dup",
            &ids(1),
            &[vec![vec![group(7, 1)], vec![group(7, 1)]]],
            page_entries,
        )
        .await;
        let outcome = reduce(&sealed, &sealed.envelope).await;
        let error = outcome.result.outcome.unwrap_err();
        assert_eq!(error.kind, LeafErrorKindV1::Corrupt, "{}", error.message);
        assert!(error.message.contains("ascend across"), "{}", error.message);
    }
    // Out of order across parts (and pages, read last page first): corrupt.
    for page_entries in [1024, 1] {
        let sealed = sealed_stage(
            "s3://exchange/order-desc/",
            "e-desc",
            &ids(1),
            &[vec![
                vec![group(1, 1)],
                vec![group(9, 1)],
                vec![group(5, 1)],
            ]],
            page_entries,
        )
        .await;
        let error = reduce(&sealed, &sealed.envelope)
            .await
            .result
            .outcome
            .unwrap_err();
        assert_eq!(error.kind, LeafErrorKindV1::Corrupt, "{}", error.message);
    }
    // Ascending across parts, on one page or one page per part: valid.
    for page_entries in [1024, 1] {
        let sealed = sealed_stage(
            "s3://exchange/order-ok/",
            "e-ok",
            &ids(1),
            &[vec![
                vec![group(1, 1), group(2, 3)],
                vec![group(5, 1)],
                vec![group(9, 2)],
            ]],
            page_entries,
        )
        .await;
        let outcome = reduce(&sealed, &sealed.envelope).await;
        assert_eq!(
            rows(sealed.store.as_ref(), &outcome).await,
            vec![(1, 1), (2, 3), (5, 1), (9, 2)]
        );
    }
}

#[tokio::test]
async fn the_same_key_from_different_tasks_merges() {
    let sealed = sealed_stage(
        "s3://exchange/order-tasks/",
        "e-tasks",
        &ids(3),
        &[
            vec![vec![group(7, 1)]],
            vec![vec![group(3, 1)], vec![group(7, 1)]],
            vec![vec![group(7, 4)]],
        ],
        1,
    )
    .await;
    let outcome = reduce(&sealed, &sealed.envelope).await;
    assert_eq!(outcome.metrics.input_tasks, 3);
    assert_eq!(
        rows(sealed.store.as_ref(), &outcome).await,
        vec![(3, 1), (7, 6)]
    );
}
