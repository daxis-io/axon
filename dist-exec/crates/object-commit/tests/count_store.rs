//! Offline tests of the COUNT store client: outcome translation, pre-call refusals (zero transport
//! calls), strict reply decoding and the loopback endpoint. No Node, no network.
use std::collections::VecDeque;
use std::sync::Mutex;

use axon_object_commit::count_store::*;
use axon_object_commit::{
    mark_running, unmark_running, CommitStore, ETag, MarkerError, PutIfAbsent, PutIfMatch,
    RunningMarkerV1, StoreError,
};
use axon_scan_task::v3::OutputRootV3;
use bytes::Bytes;
use futures::future::BoxFuture;

#[derive(Default)]
struct Mock {
    replies: Mutex<VecDeque<Result<CountReply, CallError>>>,
    calls: Mutex<Vec<CountRequest>>,
}

impl Mock {
    fn with(replies: Vec<Result<CountReply, CallError>>) -> Self {
        Self {
            replies: Mutex::new(replies.into()),
            calls: Mutex::default(),
        }
    }
    fn calls(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}

/// A transport over the mock, pinned to one scope (as a trusted adapter's handshake would).
struct Bound<'a>(&'a Mock, ScopeBinding);

impl CountStoreTransport for Bound<'_> {
    fn binding(&self) -> &ScopeBinding {
        &self.1
    }

    fn call<'a>(
        &'a self,
        request: &'a CountRequest,
    ) -> BoxFuture<'a, Result<CountReply, CallError>> {
        self.0.calls.lock().unwrap().push(request.clone());
        let reply = self
            .0
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected extra call");
        Box::pin(async move { reply })
    }
}

const E1: &str = "0123456789abcdef0123456789abcdef";
const E2: &str = "fedcba9876543210fedcba9876543210";

fn scope(role: CountRole, root: &str) -> ScopeBinding {
    ScopeBinding::new(role, root, "q").unwrap()
}

fn client(mock: &Mock, role: CountRole) -> CountStoreClient<Bound<'_>> {
    CountStoreClient::new(Bound(mock, scope(role, "axon/")))
}

fn running_marker() -> RunningMarkerV1 {
    RunningMarkerV1 {
        version: 1,
        execution_id: "q".into(),
        execution_root: "s3://exchange/axon/x/q/".into(),
        owner: "Owner_1-a".into(),
        at_ms: 42,
    }
}

#[tokio::test]
async fn running_marker_lifecycle_uses_the_exact_generation_and_slot_etag() {
    let root = OutputRootV3::parse("s3://exchange/axon/").unwrap();
    let marker = running_marker();
    let token = Bytes::copy_from_slice(marker.owner.as_bytes());
    let body = Bytes::from(serde_json::to_vec(&marker).unwrap());
    let released = Bytes::from_static(b"released:Owner_1-a");
    let slot = "_ops/owners/q";
    let generation = "_ops/running/q~Owner_1-a";
    let active = || {
        Ok(CountReply::Object {
            etag: Some(E1.into()),
            size: token.len() as u64,
            body: Some(token.clone()),
        })
    };
    let release = CountRequest::Cas {
        key: slot.into(),
        body: released.clone(),
        etag: E1.into(),
    };

    let m = Mock::with(vec![
        Ok(CountReply::Absent),
        Err(CallError::Lost("owner slot create acknowledgement".into())),
        active(),
        Err(CallError::Lost("marker create acknowledgement".into())),
        Ok(CountReply::Object {
            etag: Some(E2.into()),
            size: body.len() as u64,
            body: Some(body.clone()),
        }),
        active(),
        active(),
        Ok(CountReply::Removed),
        Ok(CountReply::Swapped {
            etag: Some(E2.into()),
            size: released.len() as u64,
        }),
    ]);
    let co = client(&m, CountRole::Coordinator);
    mark_running(&co, &root, &marker).await.unwrap();
    assert!(!unmark_running(&co, &root, "q", "earlier-owner")
        .await
        .unwrap());
    assert!(unmark_running(&co, &root, "q", &marker.owner)
        .await
        .unwrap());
    assert_eq!(
        *m.calls.lock().unwrap(),
        [
            CountRequest::Get {
                key: "_ops/running/q".into(),
            },
            CountRequest::Create {
                key: slot.into(),
                body: token.clone(),
            },
            CountRequest::Get { key: slot.into() },
            CountRequest::Create {
                key: generation.into(),
                body,
            },
            CountRequest::Get {
                key: generation.into(),
            },
            CountRequest::Get { key: slot.into() },
            CountRequest::Get { key: slot.into() },
            CountRequest::Remove {
                key: generation.into(),
            },
            release.clone(),
        ]
    );

    for reply in [CountReply::Removed, CountReply::Unknown] {
        let removed = reply == CountReply::Removed;
        let mut replies = vec![active(), Ok(reply)];
        let mut calls = vec![
            CountRequest::Get { key: slot.into() },
            CountRequest::Remove {
                key: generation.into(),
            },
        ];
        if removed {
            replies.push(Ok(CountReply::Stale));
            calls.push(release.clone());
        }
        let m = Mock::with(replies);
        let co = client(&m, CountRole::Coordinator);
        let result = unmark_running(&co, &root, "q", &marker.owner).await;
        if removed {
            assert_eq!(result, Ok(false));
        } else {
            assert!(matches!(
                result,
                Err(StoreError::Ambiguous { op: "delete", .. })
            ));
        }
        assert_eq!(*m.calls.lock().unwrap(), calls);
    }
}

#[tokio::test]
async fn a_legacy_hit_or_unconfirmed_slot_stops_before_marker_create() {
    let root = OutputRootV3::parse("s3://exchange/axon/").unwrap();
    let marker = running_marker();
    let probe = CountRequest::Get {
        key: "_ops/running/q".into(),
    };
    let legacy = Mock::with(vec![Ok(CountReply::Object {
        etag: Some(E1.into()),
        size: 6,
        body: Some(Bytes::from_static(b"legacy")),
    })]);
    assert!(matches!(
        mark_running(&client(&legacy, CountRole::Coordinator), &root, &marker).await,
        Err(MarkerError::Conflict(id)) if id == "q"
    ));
    assert_eq!(
        legacy.calls.lock().unwrap().as_slice(),
        std::slice::from_ref(&probe)
    );

    let missing = Mock::with(vec![
        Ok(CountReply::Absent),
        Err(CallError::Lost("owner slot create acknowledgement".into())),
        Ok(CountReply::Absent),
    ]);
    assert!(matches!(
        mark_running(&client(&missing, CountRole::Coordinator), &root, &marker).await,
        Err(MarkerError::Conflict(id)) if id == "q"
    ));
    assert_eq!(
        *missing.calls.lock().unwrap(),
        [
            probe,
            CountRequest::Create {
                key: "_ops/owners/q".into(),
                body: Bytes::copy_from_slice(marker.owner.as_bytes()),
            },
            CountRequest::Get {
                key: "_ops/owners/q".into()
            },
        ]
    );
}

#[tokio::test]
async fn unconfirmed_marker_create_keeps_the_slot_and_returns_ambiguous() {
    let root = OutputRootV3::parse("s3://exchange/axon/").unwrap();
    let marker = running_marker();
    let token = Bytes::copy_from_slice(marker.owner.as_bytes());
    let body = Bytes::from(serde_json::to_vec(&marker).unwrap());
    let mut wrong_marker = marker.clone();
    wrong_marker.at_ms += 1;
    let wrong_body = Bytes::from(serde_json::to_vec(&wrong_marker).unwrap());
    for readback in [
        CountReply::Absent,
        CountReply::Object {
            etag: Some(E2.into()),
            size: wrong_body.len() as u64,
            body: Some(wrong_body),
        },
    ] {
        let m = Mock::with(vec![
            Ok(CountReply::Absent),
            Ok(CountReply::Created {
                etag: Some(E1.into()),
                size: token.len() as u64,
            }),
            Err(CallError::Lost("marker create acknowledgement".into())),
            Ok(readback),
        ]);
        assert!(matches!(
            mark_running(&client(&m, CountRole::Coordinator), &root, &marker).await,
            Err(MarkerError::Store(StoreError::Ambiguous { op: "mark_running", key, .. }))
                if key == "axon/_ops/running/q~Owner_1-a"
        ));
        assert_eq!(
            *m.calls.lock().unwrap(),
            [
                CountRequest::Get {
                    key: "_ops/running/q".into()
                },
                CountRequest::Create {
                    key: "_ops/owners/q".into(),
                    body: token.clone()
                },
                CountRequest::Create {
                    key: "_ops/running/q~Owner_1-a".into(),
                    body: body.clone(),
                },
                CountRequest::Get {
                    key: "_ops/running/q~Owner_1-a".into()
                },
            ]
        );
    }
}

#[tokio::test]
async fn lost_remove_keeps_the_slot_until_an_explicit_remove_acknowledgement() {
    let root = OutputRootV3::parse("s3://exchange/axon/").unwrap();
    let slot = "_ops/owners/q";
    let generation = "_ops/running/q~Owner_1-a";
    let token = Bytes::from_static(b"Owner_1-a");
    let released = Bytes::from_static(b"released:Owner_1-a");
    let active = || {
        Ok(CountReply::Object {
            etag: Some(E1.into()),
            size: token.len() as u64,
            body: Some(token.clone()),
        })
    };
    // The first remove took effect remotely before its acknowledgement was lost. A read sees
    // absence, but only a valid "removed" reply can authorize the CAS on a separate call.
    let absent_wire = CountReply::from_wire("remove", br#"{"status":"absent"}"#)
        .map_err(|e| CallError::BadReply(e.to_string()));
    for (retry, acknowledged) in [
        (Ok(CountReply::Absent), false),
        (absent_wire, false),
        (Ok(CountReply::Removed), true),
    ] {
        let mut replies = vec![
            active(),
            Err(CallError::Lost("remove acknowledgement".into())),
            Ok(CountReply::Absent),
            active(),
            retry,
        ];
        if acknowledged {
            replies.push(Ok(CountReply::Swapped {
                etag: Some(E2.into()),
                size: released.len() as u64,
            }));
        }
        let m = Mock::with(replies);
        let co = client(&m, CountRole::Coordinator);
        let get_slot = CountRequest::Get { key: slot.into() };
        let remove = CountRequest::Remove {
            key: generation.into(),
        };
        assert!(matches!(
            unmark_running(&co, &root, "q", "Owner_1-a").await,
            Err(StoreError::Ambiguous { op: "delete", .. })
        ));
        assert_eq!(*m.calls.lock().unwrap(), [get_slot.clone(), remove.clone()]);
        assert!(co
            .get(&format!("axon/{generation}"), 4096)
            .await
            .unwrap()
            .is_none());
        let result = unmark_running(&co, &root, "q", "Owner_1-a").await;
        let mut expected = vec![
            get_slot.clone(),
            remove.clone(),
            CountRequest::Get {
                key: generation.into(),
            },
            get_slot,
            remove,
        ];
        if acknowledged {
            assert_eq!(result, Ok(true));
            expected.push(CountRequest::Cas {
                key: slot.into(),
                body: released.clone(),
                etag: E1.into(),
            });
        } else {
            assert!(matches!(
                result,
                Err(StoreError::Ambiguous { op: "delete", .. })
            ));
        }
        assert_eq!(*m.calls.lock().unwrap(), expected);
    }
}

#[tokio::test]
async fn invalid_running_markers_and_unauthorized_point_operations_make_no_calls() {
    let m = Mock::default();
    let co = client(&m, CountRole::Coordinator);
    let ex = client(&m, CountRole::Executor);
    let body = Bytes::from_static(b"marker");
    let etag = ETag::new(E1);
    for key in [
        "other/_ops/running/q~owner",
        "axon/q~owner",
        "axon/nested/_ops/running/q~owner",
        "axon/_ops/running/other~owner",
        "axon/_ops/running/~owner",
        "axon/_ops/running/q~",
        "axon/_ops/running/q~~owner",
        "axon/_ops/running/q~owner/child",
        "axon/_ops/running/q~owner.1",
        "axon/_ops/running/q~owner=1",
        "axon/_ops/running/q%7Eowner",
        &format!("axon/_ops/running/q~{}", "a".repeat(129)),
        &format!("axon/_ops/running/q~{}", "a".repeat(MAX_RELATIVE_KEY_BYTES)),
    ] {
        assert!(co.put_if_absent(key, body.clone()).await.is_err(), "{key}");
        assert!(co.get(key, 4096).await.is_err(), "{key}");
        assert!(co.delete(key).await.is_err(), "{key}");
    }
    let generation = "axon/_ops/running/q~owner";
    let legacy = "axon/_ops/running/q";
    let slot = "axon/_ops/owners/q";
    for key in [generation, legacy, slot] {
        assert!(ex.get(key, 4096).await.is_err(), "{key}");
        assert!(ex.put_if_absent(key, body.clone()).await.is_err(), "{key}");
        assert!(
            ex.put_if_match(key, body.clone(), &etag).await.is_err(),
            "{key}"
        );
        assert!(ex.delete(key).await.is_err(), "{key}");
    }
    assert!(co.put_if_absent(legacy, body.clone()).await.is_err());
    assert!(co.put_if_match(legacy, body.clone(), &etag).await.is_err());
    assert!(co.delete(legacy).await.is_err());
    assert!(co.delete(slot).await.is_err());
    assert!(co.put_if_match(generation, body, &etag).await.is_err());
    assert!(co.list(&format!("{generation}/")).await.is_err());
    assert!(ScopeBinding::new(CountRole::Coordinator, "axon~other/", "q").is_err());

    let root = OutputRootV3::parse("s3://exchange/axon/").unwrap();
    for (execution_id, owner) in [("other", "owner"), ("q", "owner.1")] {
        let marker = RunningMarkerV1 {
            version: 1,
            execution_id: execution_id.into(),
            execution_root: format!("s3://exchange/axon/x/{execution_id}/"),
            owner: owner.into(),
            at_ms: 42,
        };
        assert!(mark_running(&co, &root, &marker).await.is_err());
        assert!(unmark_running(&co, &root, execution_id, owner)
            .await
            .is_err());
    }
    assert_eq!(m.calls(), 0);
}

#[tokio::test]
async fn running_marker_create_checks_payload_identity_and_decoded_execution_prefix() {
    let m = Mock::default();
    let co = client(&m, CountRole::Coordinator);
    let key = "axon/_ops/running/q~Owner_1-a";
    let marker = running_marker();
    let invalid = [
        RunningMarkerV1 {
            execution_id: "other".into(),
            ..marker.clone()
        },
        RunningMarkerV1 {
            owner: "other".into(),
            ..marker.clone()
        },
        RunningMarkerV1 {
            version: 2,
            ..marker.clone()
        },
        RunningMarkerV1 {
            execution_root: "s3://exchange/other/x/q/".into(),
            ..marker.clone()
        },
        RunningMarkerV1 {
            execution_root: "s3://exchange/axon/x/other/".into(),
            ..marker.clone()
        },
        RunningMarkerV1 {
            execution_root: "not a URI".into(),
            ..marker
        },
    ];
    for marker in invalid {
        let body = Bytes::from(serde_json::to_vec(&marker).unwrap());
        assert!(matches!(
            co.put_if_absent(key, body).await,
            Err(StoreError::Failed { .. })
        ));
    }
    assert!(matches!(
        co.put_if_absent(key, Bytes::from_static(b"not a marker"))
            .await,
        Err(StoreError::Failed { .. })
    ));
    assert_eq!(m.calls(), 0);
}

#[tokio::test]
async fn create_outcomes_are_translated_and_never_retried() {
    let b = Bytes::from_static(b"hello");
    let created = CountReply::Created {
        etag: Some(E1.into()),
        size: 5,
    };
    let m = Mock::with(vec![Ok(created)]);
    assert_eq!(
        client(&m, CountRole::Coordinator)
            .put_if_absent("axon/q/a", b.clone())
            .await,
        Ok(PutIfAbsent::Created)
    );
    assert_eq!(
        m.calls.lock().unwrap()[0],
        CountRequest::Create {
            key: "q/a".into(),
            body: b.clone()
        },
        "the root is stripped"
    );

    for reply in [
        CountReply::Duplicate {
            etag: Some(E1.into()),
        },
        CountReply::Conflict {
            etag: Some(E1.into()),
        },
    ] {
        let m = Mock::with(vec![Ok(reply)]);
        assert_eq!(
            client(&m, CountRole::Executor)
                .put_if_absent("axon/q/a", b.clone())
                .await,
            Ok(PutIfAbsent::AlreadyExists(ETag::new(E1)))
        );
    }
    // Size disagreement after a create is not certainty.
    let m = Mock::with(vec![Ok(CountReply::Created {
        etag: None,
        size: 6,
    })]);
    assert!(client(&m, CountRole::Executor)
        .put_if_absent("axon/q/a", b.clone())
        .await
        .unwrap_err()
        .is_ambiguous());
    // A taken key without a strong ETag cannot be compared: unsupported, not guessed.
    let m = Mock::with(vec![Ok(CountReply::Duplicate {
        etag: Some("W/\"x\"".into()),
    })]);
    assert!(matches!(
        client(&m, CountRole::Executor)
            .put_if_absent("axon/q/a", b.clone())
            .await,
        Err(StoreError::Unsupported { .. })
    ));
    // Definite refusals are Failed (nothing written); unknown and lost are Ambiguous.
    for (reply, ambiguous) in [
        (Ok(CountReply::Stopped), false),
        (Ok(CountReply::StopUnknown), false),
        (
            Ok(CountReply::Rejected {
                reason: "role_denied".into(),
                size: None,
            }),
            false,
        ),
        (Err(CallError::NotSent("refused".into())), false),
        (Ok(CountReply::Unknown), true),
        (Err(CallError::Lost("timeout".into())), true),
        (Ok(CountReply::Stale), true), // impossible for create
        (Ok(CountReply::Absent), true),
    ] {
        let m = Mock::with(vec![reply.clone()]);
        let e = client(&m, CountRole::Executor)
            .put_if_absent("axon/q/a", b.clone())
            .await
            .unwrap_err();
        assert_eq!(e.is_ambiguous(), ambiguous, "{reply:?} -> {e}");
        assert_eq!(m.calls(), 1, "exactly one attempt: {reply:?}");
    }
}

#[tokio::test]
async fn cas_outcomes() {
    let b = Bytes::from_static(b"x");
    let etag = ETag::new(E1);
    let m = Mock::with(vec![
        Ok(CountReply::Swapped {
            etag: Some(E2.into()),
            size: 1,
        }),
        Ok(CountReply::Stale),
        Ok(CountReply::Swapped {
            etag: None,
            size: 1,
        }),
        Ok(CountReply::Unknown),
        Ok(CountReply::Stopped),
    ]);
    let c = client(&m, CountRole::Coordinator);
    assert_eq!(
        c.put_if_match("axon/_ops/ledger.json", b.clone(), &etag)
            .await,
        Ok(PutIfMatch::Updated(ETag::new(E2)))
    );
    assert_eq!(
        c.put_if_match("axon/_ops/ledger.json", b.clone(), &etag)
            .await,
        Ok(PutIfMatch::PreconditionFailed)
    );
    assert!(c
        .put_if_match("axon/_ops/ledger.json", b.clone(), &etag)
        .await
        .unwrap_err()
        .is_ambiguous());
    assert!(c
        .put_if_match("axon/_ops/ledger.json", b.clone(), &etag)
        .await
        .unwrap_err()
        .is_ambiguous());
    assert!(matches!(
        c.put_if_match("axon/_ops/ledger.json", b, &etag).await,
        Err(StoreError::Failed { message, .. }) if message.starts_with("stopped")
    ));
    assert_eq!(m.calls(), 5);
}

#[tokio::test]
async fn refusals_before_any_call() {
    let m = Mock::default();
    let co = client(&m, CountRole::Coordinator);
    let ex = client(&m, CountRole::Executor);
    let b = || Bytes::from_static(b"x");
    let strong = ETag::new(E1);
    let long = format!("axon/q/{}", "a".repeat(600));
    let huge = Bytes::from(vec![0u8; MAX_BODY_BYTES + 1]);
    for key in [
        "q/a",
        "axon/",
        "axon//a",
        "axon/q/../a",
        "axon/q/a%2fb",
        "axon/q/a b",
        "axon/q/é",
        "axon/q\\a",
        "/axon/q/a",
        &long,
    ] {
        assert!(
            matches!(
                co.put_if_absent(key, b()).await,
                Err(StoreError::Failed { .. })
            ),
            "{key}"
        );
        assert!(
            matches!(co.get(key, 10).await, Err(StoreError::Failed { .. })),
            "{key}"
        );
    }
    assert!(matches!(
        co.put_if_absent("axon/q/a", huge.clone()).await,
        Err(StoreError::Failed { .. })
    ));
    assert!(co
        .put_if_match("axon/q/a", b(), &ETag::new("\"abc\""))
        .await
        .is_err());
    assert!(co
        .put_if_match("axon/q/a", b(), &ETag::new("*"))
        .await
        .is_err());
    assert!(co
        .put_if_match("axon/q/a", b(), &ETag::new(E1.to_uppercase()))
        .await
        .is_err());
    // Executor: no CAS, no delete.
    assert!(ex.put_if_match("axon/q/a", b(), &strong).await.is_err());
    assert!(ex.delete("axon/_ops/running/q").await.is_err());
    // Delete is the running marker only.
    for key in [
        "axon/q/a",
        "axon/_ops/stop.json",
        "axon/_ops/count-read-v1/q",
        "axon/_control/q/x",
        "axon/_ops/running/q/x",
        "axon/_ops/running/",
    ] {
        assert!(co.delete(key).await.is_err(), "{key}");
    }
    // Lists: directory prefixes under the root only.
    for prefix in ["axon/q", "q/", "axon/", "axon//", "axon/q/../"] {
        assert!(co.list(prefix).await.is_err(), "{prefix}");
    }
    assert_eq!(m.calls(), 0);
    for root in [
        "axon",
        "../",
        "a%2fb/",
        "/",
        "a//b/",
        &format!("{}/", "a".repeat(600)),
    ] {
        assert!(
            ScopeBinding::new(CountRole::Coordinator, root, "q").is_err(),
            "{root}"
        );
    }
    for exec in ["", "a/b", "..", "a b", "_q", "q.1", "q=1", &"q".repeat(65)] {
        assert!(
            ScopeBinding::new(CountRole::Coordinator, "axon/", exec).is_err(),
            "{exec}"
        );
    }
    assert!(ScopeBinding::new(CountRole::Coordinator, "axon/", &"q".repeat(64)).is_ok());
}

#[tokio::test]
async fn get_is_bounded_and_strong() {
    let obj = |etag: Option<&str>, size: u64, body: &'static [u8]| {
        Ok(CountReply::Object {
            etag: etag.map(Into::into),
            size,
            body: Some(Bytes::from_static(body)),
        })
    };
    let m = Mock::with(vec![
        obj(Some(E1), 3, b"abc"),
        obj(Some(E1), 3, b"abc"),
        obj(Some(E1), 4, b"abc"),
        obj(None, 3, b"abc"),
        Ok(CountReply::Absent),
        Ok(CountReply::Rejected {
            reason: "object_too_large".into(),
            size: Some(300_000),
        }),
        Ok(CountReply::Rejected {
            reason: "out_of_scope".into(),
            size: None,
        }),
        Err(CallError::Lost("reset".into())),
    ]);
    let c = client(&m, CountRole::Executor);
    let got = c.get("axon/q/a", 3).await.unwrap().unwrap();
    assert_eq!((got.bytes.as_ref(), got.etag), (&b"abc"[..], ETag::new(E1)));
    assert!(matches!(
        c.get("axon/q/a", 2).await,
        Err(StoreError::TooLarge {
            size: 3,
            limit: 2,
            ..
        })
    ));
    assert!(
        matches!(c.get("axon/q/a", 9).await, Err(StoreError::Failed { .. })),
        "size/body mismatch"
    );
    assert!(
        matches!(
            c.get("axon/q/a", 9).await,
            Err(StoreError::Unsupported { .. })
        ),
        "no etag"
    );
    assert_eq!(c.get("axon/q/a", 9).await, Ok(None));
    // The Worker's own 256 KiB cap is reported as the effective limit.
    assert!(matches!(
        c.get("axon/q/a", 1 << 30).await,
        Err(StoreError::TooLarge { size: 300_000, limit, .. }) if limit == MAX_BODY_BYTES as u64
    ));
    assert!(matches!(
        c.get("axon/q/a", 9).await,
        Err(StoreError::Failed { .. })
    ));
    assert!(c.get("axon/q/a", 9).await.unwrap_err().is_ambiguous());
    assert_eq!(m.calls(), 8);
}

#[tokio::test]
async fn list_is_one_bounded_page_that_fails_closed_when_truncated() {
    let entry = |k: &str| CountListEntry {
        key: k.into(),
        etag: Some(E1.into()),
        size: 1,
        uploaded_ms: None,
    };
    let m = Mock::with(vec![
        Ok(CountReply::Page {
            truncated: false,
            objects: vec![entry("q/p-0"), entry("q/p-1")],
        }),
        Ok(CountReply::Page {
            truncated: true,
            objects: vec![entry("q/p-0")],
        }),
        Ok(CountReply::Page {
            truncated: false,
            objects: vec![entry("other/p-0")],
        }),
        Ok(CountReply::Page {
            truncated: false,
            objects: vec![entry("q/%2e")],
        }),
    ]);
    let c = client(&m, CountRole::Coordinator);
    let page = c.list("axon/q/").await.unwrap();
    assert_eq!(
        page.iter().map(|o| o.key.as_str()).collect::<Vec<_>>(),
        ["axon/q/p-0", "axon/q/p-1"]
    );
    assert!(page.iter().all(|o| o.last_modified_ms == 0));
    assert_eq!(
        m.calls.lock().unwrap()[0],
        CountRequest::List {
            prefix: "q/".into(),
            limit: MAX_LIST
        }
    );
    // Truncated: no partial listing, no second call for another page, no retry.
    assert!(
        matches!(c.list("axon/q/").await, Err(StoreError::Failed { message, .. }) if message.contains("truncated"))
    );
    assert_eq!(m.calls(), 2);
    // A key outside the requested prefix, or not plain, is a server fault, not data.
    assert!(c.list("axon/q/").await.is_err());
    assert!(c.list("axon/q/").await.is_err());
}

#[test]
fn wire_decoding_is_strict_and_bounded() {
    let d = |op, s: &str| CountReply::from_wire(op, s.as_bytes());
    assert_eq!(
        d(
            "get",
            &format!(r#"{{"status":"ok","etag":"{E1}","size":2,"body":"6162"}}"#)
        )
        .unwrap(),
        CountReply::Object {
            etag: Some(E1.into()),
            size: 2,
            body: Some(Bytes::from_static(b"ab"))
        }
    );
    assert_eq!(
        d("create", r#"{"status":"unknown","attempted":true}"#).unwrap(),
        CountReply::Unknown
    );
    assert!(
        d("create", r#"{"status":"unknown"}"#).is_err(),
        "unknown must say attempted"
    );
    assert!(d("get", r#"{"status":"ok","size":2,"body":"6g"}"#).is_err());
    assert!(d("get", r#"{"status":"ok","size":2,"body":"616"}"#).is_err());
    assert!(d("get", r#"{"status":"ok","size":2,"body":"6A62"}"#).is_err());
    assert!(d("get", r#"{"status":"ok","size":2}"#).is_err());
    assert!(d("head", r#"{"status":"ok","size":2,"body":"6162"}"#).is_err());
    assert!(
        d("get", r#"{"status":"created","size":2}"#).is_err(),
        "status must fit the op"
    );
    assert!(d("create", r#"{"status":"swapped","size":2}"#).is_err());
    assert!(
        d("get", r#"{"status":"absent","extra":1}"#).is_err(),
        "unknown fields"
    );
    assert!(d("get", r#"{"status":"mystery"}"#).is_err());
    assert!(d("get", "not json").is_err());
    assert!(CountReply::from_wire("get", &vec![b' '; MAX_REPLY_BYTES + 1]).is_err());
    assert!(hex_decode(&"00".repeat(MAX_BODY_BYTES + 1)).is_err());
    assert_eq!(
        hex_decode(&hex_encode(&[0, 15, 16, 255])).unwrap(),
        [0, 15, 16, 255]
    );
}

#[test]
fn request_wire_form_carries_only_the_typed_fields() {
    let v = |r: CountRequest| serde_json::from_slice::<serde_json::Value>(&r.to_wire()).unwrap();
    assert_eq!(
        v(CountRequest::Get { key: "q/a".into() }),
        serde_json::json!({"op":"get","args":{"key":"q/a"}})
    );
    assert_eq!(
        v(CountRequest::Cas {
            key: "k".into(),
            body: Bytes::from_static(b"\x01\xff"),
            etag: E1.into()
        }),
        serde_json::json!({"op":"cas","args":{"key":"k","body_hex":"01ff","etag":E1}})
    );
    assert_eq!(
        v(CountRequest::List {
            prefix: "q/".into(),
            limit: 100
        }),
        serde_json::json!({"op":"list","args":{"prefix":"q/","limit":100}})
    );
}

#[test]
fn endpoint_is_explicitly_loopback_with_a_fixed_path() {
    let ok = LoopbackEndpoint::parse("http://127.0.0.1:8123/v1/count-store").unwrap();
    assert_eq!(ok.url(), "http://127.0.0.1:8123/v1/count-store");
    assert!(LoopbackEndpoint::parse("http://[::1]:8123/v1/count-store").is_ok());
    for bad in [
        "https://127.0.0.1:8123/v1/count-store",
        "http://localhost:8123/v1/count-store",
        "http://127.0.0.1/v1/count-store",
        "http://127.0.0.1:0/v1/count-store",
        "http://0.0.0.0:8123/v1/count-store",
        "http://10.0.0.1:8123/v1/count-store",
        "http://192.168.1.2:8123/v1/count-store",
        "http://8.8.8.8:8123/v1/count-store",
        "http://user@127.0.0.1:8123/v1/count-store",
        "http://127.0.0.1:8123/v1/count-store?x=1",
        "http://127.0.0.1:8123/v1/count-store/",
        "http://127.0.0.1:8123/other",
        "http://127.0.0.1:8123",
        "http://127.0.0.1:8123@evil.example:80/v1/count-store",
    ] {
        assert!(LoopbackEndpoint::parse(bad).is_err(), "{bad}");
    }
}

const GOOD_BINDING: &str =
    r#"{"status":"bound","role":"coordinator","root":"axon/","execution_id":"q-1"}"#;

#[test]
fn the_client_is_paired_to_the_transport_bound_scope() {
    // Root A in the keys can never be reported as root B: the root comes only from the binding.
    let m = Mock::default();
    let b_scope = Bound(&m, scope(CountRole::Coordinator, "rootb/"));
    let c = CountStoreClient::new(b_scope);
    futures::executor::block_on(async {
        for key in ["axon/q/a", "rootb", "rootb/", "other/rootb/q/a"] {
            assert!(c.put_if_absent(key, Bytes::new()).await.is_err(), "{key}");
            assert!(c.get(key, 1).await.is_err(), "{key}");
        }
        assert!(c.list("axon/q/").await.is_err());
    });
    assert_eq!(m.calls(), 0);

    // A mismatch with the expected scope is refused before any operation.
    for (role, root, exec) in [
        (CountRole::Coordinator, "axon/", "q-2"),
        (CountRole::Coordinator, "other/", "q-1"),
        (CountRole::Executor, "axon/", "q-1"),
    ] {
        let t = Bound(&m, ScopeBinding::new(role, root, exec).unwrap());
        let expected = ScopeBinding::new(CountRole::Coordinator, "axon/", "q-1").unwrap();
        assert!(
            CountStoreClient::new_expecting(t, &expected).is_err(),
            "{root} {exec}"
        );
    }
    let expected = ScopeBinding::new(CountRole::Coordinator, "axon/", "q-1").unwrap();
    let t = Bound(&m, expected.clone());
    assert!(CountStoreClient::new_expecting(t, &expected).is_ok());
    assert_eq!(m.calls(), 0);

    // The handshake reply is strict.
    let ok = ScopeBinding::from_wire(GOOD_BINDING.as_bytes()).unwrap();
    assert_eq!(
        (ok.role(), ok.root(), ok.execution_id()),
        (CountRole::Coordinator, "axon/", "q-1")
    );
    for bad in [
        GOOD_BINDING.replace("coordinator", "admin"),
        GOOD_BINDING.replace("bound", "ok"),
        GOOD_BINDING.replace("axon/", "../"),
        GOOD_BINDING.replace("}", r#","extra":1}"#),
        GOOD_BINDING.replace(r#""execution_id":"q-1""#, r#""execution_id":"a/b""#),
        "{}".to_string(),
        r#"["bound","coordinator","axon/","q-1"]"#.to_string(),
    ] {
        assert!(ScopeBinding::from_wire(bad.as_bytes()).is_err(), "{bad}");
    }
    assert_eq!(BINDING_REQUEST, br#"{"op":"binding"}"#);
}

#[test]
fn contradictory_or_extra_wire_fields_are_never_authoritative() {
    let d = |op, s: &str| CountReply::from_wire(op, s.as_bytes());
    // Contradictions with `attempted`.
    for (op, body) in [
        ("get", r#"{"status":"absent","attempted":true}"#),
        ("head", r#"{"status":"absent","attempted":true}"#),
        (
            "create",
            r#"{"status":"rejected","reason":"role_denied","attempted":true}"#,
        ),
        ("cas", r#"{"status":"stale","attempted":true}"#),
        (
            "create",
            r#"{"status":"created","size":1,"attempted":true}"#,
        ),
        ("remove", r#"{"status":"removed","attempted":true}"#),
        ("create", r#"{"status":"stopped","attempted":true}"#),
        ("create", r#"{"status":"unknown","attempted":false}"#),
        ("create", r#"{"status":"unknown"}"#),
        (
            "create",
            r#"{"status":"unknown","attempted":true,"reason":"x"}"#,
        ),
        // An explicit null is a present field: it is never the same as an omitted one.
        ("get", r#"{"status":"absent","attempted":null}"#),
        ("head", r#"{"status":"absent","attempted":null}"#),
        ("cas", r#"{"status":"stale","attempted":null}"#),
        ("cas", r#"{"status":"stale","etag":null}"#),
        ("get", r#"{"status":"absent","etag":null}"#),
        ("remove", r#"{"status":"removed","reason":null}"#),
        (
            "create",
            r#"{"status":"rejected","reason":"x","attempted":null}"#,
        ),
        (
            "create",
            r#"{"status":"rejected","reason":"x","size":null}"#,
        ),
        ("create", r#"{"status":"stopped","size":null}"#),
        (
            "create",
            r#"{"status":"duplicate","etag":null,"body":null}"#,
        ),
        ("create", r#"{"status":"unknown","attempted":null}"#),
        ("create", r#"{"status":"created","size":null}"#),
        ("cas", r#"{"status":"swapped","etag":null,"size":null}"#),
        ("get", r#"{"status":"ok","size":1,"body":null}"#),
        ("list", r#"{"status":"ok","truncated":null,"objects":[]}"#),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":null}"#,
        ),
        // Positional arrays are not objects, at the top level and per list entry.
        ("cas", r#"["stale"]"#),
        ("get", r#"["absent"]"#),
        ("get", r#"["ok",null,1,"00"]"#),
        (
            "create",
            r#"["unknown",null,null,null,null,null,null,true]"#,
        ),
        ("get", r#""absent""#),
        ("get", "null"),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[["q/a",null,1]]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[["q/a",null,1,null]]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":["q/a"]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":{"key":"q/a"}}"#,
        ),
        // List entries: explicit null uploaded_ms, missing/duplicate/unknown fields.
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"key":"q/a","etag":null,"size":1,"uploaded_ms":null}]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"key":"q/a","etag":null}]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"etag":null,"size":1}]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"key":"q/a","size":1,"size":1}]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"key":"q/a","size":1,"uploaded_ms":1,"uploaded_ms":1}]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"key":"q/a","size":1,"extra":1}]}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"key":null,"size":1}]}"#,
        ),
        // Duplicate fields.
        ("get", r#"{"status":"absent","status":"absent"}"#),
        (
            "create",
            r#"{"status":"duplicate","etag":null,"etag":"0123456789abcdef0123456789abcdef"}"#,
        ),
        (
            "create",
            r#"{"status":"unknown","attempted":true,"attempted":true}"#,
        ),
        // Extra fields on otherwise legitimate statuses.
        ("get", r#"{"status":"absent","etag":"x"}"#),
        ("get", r#"{"status":"absent","size":0}"#),
        (
            "cas",
            r#"{"status":"stale","etag":"0123456789abcdef0123456789abcdef"}"#,
        ),
        ("create", r#"{"status":"rejected","reason":"x","size":3}"#),
        (
            "get",
            r#"{"status":"rejected","reason":"out_of_scope","size":3}"#,
        ),
        ("create", r#"{"status":"duplicate","etag":null,"size":1}"#),
        ("create", r#"{"status":"conflict","reason":"x"}"#),
        ("remove", r#"{"status":"removed","reason":"x"}"#),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[],"size":1}"#,
        ),
        (
            "list",
            r#"{"status":"ok","truncated":false,"objects":[],"body":"00"}"#,
        ),
        ("head", r#"{"status":"ok","size":1,"reason":"x"}"#),
        (
            "get",
            r#"{"status":"ok","size":1,"body":"00","truncated":false}"#,
        ),
        // Missing required fields.
        ("create", r#"{"status":"created"}"#),
        ("cas", r#"{"status":"swapped","etag":null}"#),
        ("get", r#"{"status":"rejected"}"#),
        (
            "get",
            r#"{"status":"rejected","reason":"object_too_large"}"#,
        ),
        ("list", r#"{"status":"ok","objects":[]}"#),
        // Status for the wrong op.
        ("get", r#"{"status":"stopped"}"#),
        ("remove", r#"{"status":"stale"}"#),
        ("list", r#"{"status":"absent"}"#),
        ("get", r#"{"status":"ok","size":2,"body":"00"}"#),
    ] {
        assert!(d(op, body).is_err(), "{op} {body}");
    }
    // The genuine #238 shapes still decode.
    let e = "0123456789abcdef0123456789abcdef";
    assert_eq!(
        d("get", r#"{"status":"absent"}"#).unwrap(),
        CountReply::Absent
    );
    assert_eq!(
        d("create", r#"{"status":"unknown","attempted":true}"#).unwrap(),
        CountReply::Unknown
    );
    assert_eq!(
        d("get", r#"{"status":"unknown","attempted":true}"#).unwrap(),
        CountReply::Unknown
    );
    // `etag: null` is the one legitimate explicit null (R2 returned none).
    assert_eq!(
        d("create", r#"{"status":"duplicate","etag":null}"#).unwrap(),
        CountReply::Duplicate { etag: None }
    );
    assert_eq!(
        d("create", r#"{"status":"conflict","etag":null}"#).unwrap(),
        CountReply::Conflict { etag: None }
    );
    assert_eq!(
        d("create", r#"{"status":"created","etag":null,"size":1}"#).unwrap(),
        CountReply::Created {
            etag: None,
            size: 1
        }
    );
    assert!(matches!(
        d("get", r#"{"status":"ok","etag":null,"size":0,"body":""}"#).unwrap(),
        CountReply::Object {
            etag: None,
            size: 0,
            ..
        }
    ));
    assert_eq!(
        d(
            "create",
            &format!(r#"{{"status":"created","etag":"{e}","size":1}}"#)
        )
        .unwrap(),
        CountReply::Created {
            etag: Some(e.into()),
            size: 1
        }
    );
    assert_eq!(
        d(
            "cas",
            &format!(r#"{{"status":"swapped","etag":"{e}","size":2}}"#)
        )
        .unwrap(),
        CountReply::Swapped {
            etag: Some(e.into()),
            size: 2
        }
    );
    assert_eq!(
        d("cas", r#"{"status":"stale"}"#).unwrap(),
        CountReply::Stale
    );
    assert_eq!(
        d("remove", r#"{"status":"removed"}"#).unwrap(),
        CountReply::Removed
    );
    assert_eq!(
        d("create", r#"{"status":"stop_unknown"}"#).unwrap(),
        CountReply::StopUnknown
    );
    assert_eq!(
        d(
            "get",
            r#"{"status":"rejected","reason":"object_too_large","size":262145}"#
        )
        .unwrap(),
        CountReply::Rejected {
            reason: "object_too_large".into(),
            size: Some(262145)
        }
    );
    assert_eq!(
        d(
            "create",
            r#"{"status":"rejected","reason":"body_too_large"}"#
        )
        .unwrap(),
        CountReply::Rejected {
            reason: "body_too_large".into(),
            size: None
        }
    );
    assert!(matches!(
        d(
            "list",
            r#"{"status":"ok","truncated":false,"objects":[{"key":"q/a","etag":null,"size":3}]}"#
        )
        .unwrap(),
        CountReply::Page {
            truncated: false,
            ..
        }
    ));
    assert!(matches!(
        d(
            "head",
            &format!(r#"{{"status":"ok","etag":"{e}","size":3}}"#)
        )
        .unwrap(),
        CountReply::Object { body: None, .. }
    ));
}

#[tokio::test]
async fn bad_replies_are_ambiguous_for_writes_and_closed_for_reads() {
    let bad = || Err(CallError::BadReply("contradictory".into()));
    let m = Mock::with(vec![bad(), bad(), bad(), bad(), bad(), bad()]);
    let c = client(&m, CountRole::Coordinator);
    let b = Bytes::from_static(b"x");
    let etag = ETag::new(E1);
    assert!(c
        .put_if_absent("axon/q/a", b.clone())
        .await
        .unwrap_err()
        .is_ambiguous());
    assert!(c
        .put_if_match("axon/q/a", b.clone(), &etag)
        .await
        .unwrap_err()
        .is_ambiguous());
    assert!(c
        .delete("axon/_ops/running/q~owner")
        .await
        .unwrap_err()
        .is_ambiguous());
    for e in [
        c.get("axon/q/a", 9).await.map(|_| ()).unwrap_err(),
        c.list("axon/q/").await.map(|_| ()).unwrap_err(),
    ] {
        assert!(matches!(e, StoreError::Failed { .. }), "{e}");
    }
    assert!(matches!(
        c.get("axon/q/a", 9).await,
        Err(StoreError::Failed { .. })
    ));
    assert_eq!(m.calls(), 6, "never retried");
}

#[tokio::test]
async fn swapped_must_match_etag_and_size() {
    let b = Bytes::from_static(b"abc");
    let etag = ETag::new(E1);
    let m = Mock::with(vec![
        Ok(CountReply::Swapped {
            etag: Some(E2.into()),
            size: 3,
        }),
        Ok(CountReply::Swapped {
            etag: Some(E2.into()),
            size: 2,
        }),
        Ok(CountReply::Swapped {
            etag: Some(E2.into()),
            size: 0,
        }),
        Ok(CountReply::Swapped {
            etag: Some("W/x".into()),
            size: 3,
        }),
    ]);
    let c = client(&m, CountRole::Coordinator);
    assert_eq!(
        c.put_if_match("axon/_ops/ledger.json", b.clone(), &etag)
            .await,
        Ok(PutIfMatch::Updated(ETag::new(E2)))
    );
    for _ in 0..3 {
        assert!(c
            .put_if_match("axon/_ops/ledger.json", b.clone(), &etag)
            .await
            .unwrap_err()
            .is_ambiguous());
    }
}

#[tokio::test]
async fn get_and_list_apply_the_worker_key_and_body_bounds() {
    let obj = |size: u64| {
        Ok(CountReply::Object {
            etag: Some(E1.into()),
            size,
            body: Some(Bytes::from(vec![0u8; size as usize])),
        })
    };
    let m = Mock::with(vec![
        obj(MAX_BODY_BYTES as u64),
        obj(MAX_BODY_BYTES as u64 + 1),
        Ok(CountReply::Rejected {
            reason: "object_too_large".into(),
            size: Some(10),
        }),
    ]);
    let c = client(&m, CountRole::Executor);
    assert!(c.get("axon/q/a", u64::MAX).await.unwrap().is_some());
    assert!(
        matches!(
            c.get("axon/q/a", u64::MAX).await,
            Err(StoreError::Failed { .. })
        ),
        "over the Worker bound"
    );
    assert!(
        matches!(
            c.get("axon/q/a", u64::MAX).await,
            Err(StoreError::Failed { .. })
        ),
        "object_too_large below the bound is a lie"
    );

    // List: the prefix obeys `prefix + "x"` bounds; every returned key obeys the full equation.
    let root = "axon/";
    let m0 = Mock::default();
    let c0 = client(&m0, CountRole::Coordinator);
    assert!(c0
        .list(&format!("{root}q/{}/", "a".repeat(MAX_RELATIVE_KEY_BYTES)))
        .await
        .is_err());
    assert!(
        c0.list(&format!(
            "{root}{}/",
            "a".repeat(MAX_RELATIVE_KEY_BYTES - 1)
        ))
        .await
        .is_err(),
        "512-byte directory prefix + x is over"
    );
    assert_eq!(m0.calls(), 0);
    let entry = |k: &str| CountListEntry {
        key: k.into(),
        etag: Some(E1.into()),
        size: 1,
        uploaded_ms: None,
    };
    let page = |objects: Vec<CountListEntry>| {
        Ok(CountReply::Page {
            truncated: false,
            objects,
        })
    };
    let too_long = format!("q/{}", "a".repeat(MAX_RELATIVE_KEY_BYTES));
    let m = Mock::with(vec![
        page(vec![entry("q/ok")]),
        page(vec![entry("q/")]),                // the prefix itself
        page(vec![entry("q/a"), entry("q/a")]), // duplicate
        page(vec![entry(&too_long)]),           // over the relative bound
        page(vec![entry("q/a b")]),             // not plain
        page(vec![entry("r/a")]),               // outside the prefix
        page(vec![CountListEntry {
            etag: Some("W/x".into()),
            ..entry("q/a")
        }]),
        page((0..=MAX_LIST).map(|i| entry(&format!("q/{i}"))).collect()),
        Ok(CountReply::Page {
            truncated: true,
            objects: vec![entry("q/a")],
        }),
    ]);
    let c = client(&m, CountRole::Coordinator);
    assert_eq!(c.list("axon/q/").await.unwrap().len(), 1);
    for n in 0..7 {
        assert!(c.list("axon/q/").await.is_err(), "case {n}");
    }
    assert!(
        matches!(c.list("axon/q/").await, Err(StoreError::Failed { message, .. }) if message.contains("truncated"))
    );
}
