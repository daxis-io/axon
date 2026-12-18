//! Offline tests of the COUNT store client: outcome translation, pre-call refusals (zero transport
//! calls), strict reply decoding and the loopback endpoint. No Node, no network.
use std::collections::VecDeque;
use std::sync::Mutex;

use axon_object_commit::count_store::*;
use axon_object_commit::{CommitStore, ETag, PutIfAbsent, PutIfMatch, StoreError};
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

impl CountStoreTransport for &Mock {
    fn call<'a>(
        &'a self,
        request: &'a CountRequest,
    ) -> BoxFuture<'a, Result<CountReply, CallError>> {
        self.calls.lock().unwrap().push(request.clone());
        let reply = self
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

fn client(mock: &Mock, role: CountRole) -> CountStoreClient<&Mock> {
    CountStoreClient::new(mock, role, "axon/").unwrap()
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
    assert!(CountStoreClient::new(&m, CountRole::Coordinator, "axon").is_err());
    assert!(CountStoreClient::new(&m, CountRole::Coordinator, "../").is_err());
    assert!(CountStoreClient::new(&m, CountRole::Coordinator, "a%2fb/").is_err());
    assert!(CountStoreClient::new(&m, CountRole::Coordinator, "/").is_err());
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
