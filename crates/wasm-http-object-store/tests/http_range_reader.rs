use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use bytes::Bytes;
use query_contract::{ExecutionTarget, QueryErrorCode};
use wasm_http_object_store::{
    BrowserObject, BrowserObjectMetadata, BrowserObjectRangeReader, ByteExtent, ExtentCacheEntry,
    ExtentCacheKey, HttpByteRange, HttpMetadataProbeRequirements, HttpObjectMetadata,
    HttpRangeReader, HttpRangeValidation, MemoryPersistentExtentCache, RangeCacheIdentity,
};

const PARQUET_LIKE_BYTES: &[u8] = b"PAR1abcdefghijklmnoPAR1";

#[derive(Debug)]
struct CapturedRequest {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
}

struct TestResponse {
    status_line: &'static str,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

#[test]
fn full_reads_fetch_entire_object_without_range_header() {
    let (url, requests, server) = spawn_test_server(|request| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/object");
        full_or_ranged_response(request, b"hello world")
    });

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::Full))
        .expect("full read should succeed");

    let request = finish_request(server, requests);
    assert!(!request.headers.contains_key("range"));
    assert_eq!(result.metadata.url, url);
    assert_eq!(result.metadata.size_bytes, Some(11));
    assert_eq!(result.bytes.as_ref(), b"hello world");
}

#[test]
fn bounded_log_reads_enforce_listed_size_and_identity() {
    let etag_unavailable =
        "Delta log object identity could not be verified without a valid exposed strong ETag";
    let size_changed = "Delta log object size changed between manifest and read";
    let identity_changed = "Delta log object identity changed between manifest and read";
    for (size, listed_etag, served_etag, expected_error) in [
        (4, Some("\"v1\""), Some("\"v1\""), None),
        (4, None, None, None),
        (4, Some("\"v1\""), Some("\"v2\""), Some(identity_changed)),
        (4, Some("\"v1\""), Some("\"\""), Some(etag_unavailable)),
        (4, Some("\"v1\""), None, Some(etag_unavailable)),
        (4, Some("\"v1\""), Some("W/\"v1\""), Some(etag_unavailable)),
        (
            4,
            Some("\"v1\""),
            Some("\"v1\", \"v2\""),
            Some(etag_unavailable),
        ),
        (
            4,
            Some("\"v1\""),
            Some("\"bad tag\""),
            Some(etag_unavailable),
        ),
        (3, Some("\"v1\""), None, Some(etag_unavailable)),
        (5, Some("\"v1\""), Some("\"v1\""), Some(size_changed)),
        (3, Some("\"v1\""), Some("\"v1\""), Some(size_changed)),
        (3, None, None, Some(size_changed)),
    ] {
        let (url, requests, server) = spawn_test_server(move |_| TestResponse {
            status_line: "200 OK",
            headers: [
                Some(("Content-Length", "4")),
                served_etag.map(|etag| ("ETag", etag)),
            ]
            .into_iter()
            .flatten()
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect(),
            body: b"log!".to_vec(),
        });
        let result = runtime().block_on(HttpRangeReader::new().read_bounded_log_object(
            &url,
            size,
            listed_etag,
            Duration::from_secs(2),
        ));
        let request = finish_request(server, requests);
        assert_eq!(request.method, "GET");
        assert!(!request.headers.contains_key("range"));
        assert!(!request.headers.contains_key("if-range"));
        match expected_error {
            None => assert_eq!(result.unwrap().as_ref(), b"log!"),
            Some(message) => {
                let error = result.unwrap_err();
                assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
                assert_eq!(error.target, ExecutionTarget::BrowserWasm);
                assert_eq!(
                    error.message, message,
                    "listed size {size}, served ETag {served_etag:?}"
                );
                assert!(error.fallback_reason.is_none());
            }
        }
    }
}

#[test]
fn bounded_log_reads_keep_http_status_errors_distinct_from_log_drift() {
    for (status, code, message) in [
        (
            "206 Partial Content",
            QueryErrorCode::ObjectStoreProtocol,
            "Delta log full-object request expected HTTP 200 OK",
        ),
        (
            "404 Not Found",
            QueryErrorCode::ObjectNotFound,
            "failed with status 404",
        ),
        (
            "403 Forbidden",
            QueryErrorCode::AccessDenied,
            "was denied with status 403",
        ),
        (
            "500 Internal Server Error",
            QueryErrorCode::ExecutionFailed,
            "failed with server error status 500",
        ),
        (
            "416 Range Not Satisfiable",
            QueryErrorCode::ObjectStoreProtocol,
            "failed with status 416",
        ),
    ] {
        let (url, requests, server) = spawn_test_server(move |_| TestResponse {
            status_line: status,
            headers: vec![("Content-Length".to_owned(), "4".to_owned())],
            body: b"log!".to_vec(),
        });
        let error = runtime()
            .block_on(HttpRangeReader::new().read_bounded_log_object(
                &url,
                3,
                Some("\"v1\""),
                Duration::from_secs(2),
            ))
            .unwrap_err();
        finish_request(server, requests);
        assert_eq!(error.code, code, "{status}");
        assert!(
            error.message.contains(message),
            "{status}: {}",
            error.message
        );
        assert!(error.fallback_reason.is_none());
    }
}

#[test]
fn bounded_log_reads_reject_unexpected_success_without_consuming_the_body() {
    for status in ["201 Created", "206 Partial Content"] {
        let (url, requests, server) = spawn_test_server(move |_| TestResponse {
            status_line: status,
            headers: vec![("Content-Length".to_owned(), "16777216".to_owned())],
            // A body read would fail on the truncated stream before status classification.
            body: b"partial".to_vec(),
        });
        let error = runtime()
            .block_on(HttpRangeReader::new().read_bounded_log_object(
                &url,
                4,
                Some("\"v1\""),
                Duration::from_secs(2),
            ))
            .unwrap_err();
        let request = finish_request(server, requests);
        assert_eq!(request.method, "GET");
        assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
        assert_eq!(
            error.message,
            format!("Delta log full-object request expected HTTP 200 OK, got {status}")
        );
        assert!(error.fallback_reason.is_none());
    }
}

#[test]
fn bounded_log_reads_refuse_malformed_listed_etags_before_fetching() {
    let (url, requests, server) =
        spawn_optional_test_server(|request| full_or_ranged_response(request, b"log!"));
    let reader = HttpRangeReader::new();
    let runtime = runtime();
    for etag in ["\"\"", "W/\"v1\"", "\"bad tag\"", "\"v1\", \"v2\""] {
        let error = runtime
            .block_on(reader.read_bounded_log_object(&url, 4, Some(etag), Duration::from_secs(2)))
            .unwrap_err();
        if error.code != QueryErrorCode::ObjectStoreProtocol
            || error.message
                != "Delta log object identity requires a valid strong ETag in the manifest"
            || error.fallback_reason.is_some()
        {
            panic!("unexpected error for malformed listed ETag {etag:?}: {error:?}");
        }
    }
    assert!(finish_optional_request(server, requests).is_none());
}

#[test]
fn full_reads_reject_cross_origin_redirects_without_contacting_the_target() {
    let (target_url, target_requests, target_server) = spawn_optional_test_server(|request| {
        assert_eq!(request.method, "GET");
        full_or_ranged_response(request, b"redirected")
    });
    let redirect_target = target_url.clone();
    let (source_url, source_requests, source_server) = spawn_test_server(move |_| TestResponse {
        status_line: "302 Found",
        headers: vec![("Location".to_string(), redirect_target)],
        body: Vec::new(),
    });

    let error = runtime()
        .block_on(HttpRangeReader::new().read_range(&source_url, HttpByteRange::Full))
        .expect_err("cross-origin redirects must be rejected");

    finish_request(source_server, source_requests);
    assert!(finish_optional_request(target_server, target_requests).is_none());
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
    assert!(error.message.contains("redirect"));
    assert!(!error.message.contains(&target_url));
}

#[test]
fn full_reads_reject_same_origin_redirects_without_requesting_the_target_path() {
    let (source_url, requests, server) = spawn_same_origin_redirect_server();

    let error = runtime()
        .block_on(HttpRangeReader::new().read_range(&source_url, HttpByteRange::Full))
        .expect_err("same-origin redirects must be rejected");

    let requests = finish_requests(server, requests);
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/object");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
    assert!(error.message.contains("redirect"));
}

#[test]
fn metadata_probes_reject_redirects_without_contacting_the_target() {
    let (target_url, target_requests, target_server) =
        spawn_optional_test_server(|request| full_or_ranged_response(request, b"redirected"));
    let redirect_target = target_url.clone();
    let (source_url, source_requests, source_server) = spawn_test_server(move |_| TestResponse {
        status_line: "302 Found",
        headers: vec![("Location".to_string(), redirect_target)],
        body: Vec::new(),
    });

    let error = runtime()
        .block_on(
            HttpRangeReader::new()
                .probe_metadata(&source_url, HttpMetadataProbeRequirements::default()),
        )
        .expect_err("metadata redirects must be rejected");

    finish_request(source_server, source_requests);
    assert!(finish_optional_request(target_server, target_requests).is_none());
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn bounded_reads_reject_redirects_without_contacting_the_target() {
    let (target_url, target_requests, target_server) =
        spawn_optional_test_server(|request| full_or_ranged_response(request, b"redirected"));
    let redirect_target = target_url.clone();
    let (source_url, source_requests, source_server) = spawn_test_server(move |_| TestResponse {
        status_line: "307 Temporary Redirect",
        headers: vec![("Location".to_string(), redirect_target)],
        body: Vec::new(),
    });

    let error = runtime()
        .block_on(HttpRangeReader::new().read_range(
            &source_url,
            HttpByteRange::Bounded {
                offset: 0,
                length: 4,
            },
        ))
        .expect_err("bounded read redirects must be rejected");

    finish_request(source_server, source_requests);
    assert!(finish_optional_request(target_server, target_requests).is_none());
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn full_reads_validate_response_identity_without_if_range_header() {
    let (url, requests, server) = spawn_test_server(|request| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/object");
        TestResponse {
            status_line: "200 OK",
            headers: vec![
                ("Content-Length".to_string(), "11".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"hello world".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range_with_validation(
            &url,
            HttpByteRange::Full,
            Some(HttpRangeValidation::if_range_etag("\"v1\"".to_string())),
            None,
        ))
        .expect("full read should validate the response ETag");

    let request = finish_request(server, requests);
    assert!(!request.headers.contains_key("range"));
    assert!(!request.headers.contains_key("if-range"));
    assert_eq!(result.metadata.etag, Some("\"v1\"".to_string()));
    assert_eq!(result.bytes.as_ref(), b"hello world");
}

#[test]
fn read_results_clone_bytes_without_copying() {
    let (url, _, server) =
        spawn_test_server(|request| full_or_ranged_response(request, b"abcdefghij"));

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
        ))
        .expect("bounded read should succeed");

    server.join().expect("test server should shut down cleanly");
    let cloned = result.bytes.clone();

    assert_eq!(result.bytes.as_ref(), b"cdef");
    assert_eq!(cloned.as_ref(), b"cdef");
    assert_eq!(
        result.bytes.as_ptr(),
        cloned.as_ptr(),
        "cloning result bytes should not duplicate the buffer"
    );
}

#[test]
fn bounded_reads_send_exact_range_header_and_capture_object_size() {
    let (url, requests, server) =
        spawn_test_server(|request| full_or_ranged_response(request, b"abcdefghij"));

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
        ))
        .expect("bounded read should succeed");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
    assert_eq!(result.metadata.size_bytes, Some(10));
    assert_eq!(result.bytes.as_ref(), b"cdef");
}

#[test]
fn from_offset_reads_send_exact_range_header_and_capture_object_size() {
    let (url, requests, server) =
        spawn_test_server(|request| full_or_ranged_response(request, b"abcdefghij"));

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::FromOffset { offset: 6 }))
        .expect("from-offset read should succeed");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("range"), Some(&"bytes=6-".to_string()));
    assert_eq!(result.metadata.size_bytes, Some(10));
    assert_eq!(result.bytes.as_ref(), b"ghij");
}

#[test]
fn suffix_reads_send_exact_range_header_and_capture_object_size() {
    let (url, requests, server) =
        spawn_test_server(|request| full_or_ranged_response(request, b"abcdefghij"));

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::Suffix { length: 3 }))
        .expect("suffix read should succeed");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("range"), Some(&"bytes=-3".to_string()));
    assert_eq!(result.metadata.size_bytes, Some(10));
    assert_eq!(result.bytes.as_ref(), b"hij");
}

#[test]
fn partial_reads_capture_entity_tags_when_present() {
    let (url, requests, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "4".to_string()),
                ("Content-Range".to_string(), "bytes 2-5/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"cdef".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
        ))
        .expect("bounded read should capture entity tags");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
    assert_eq!(result.metadata.etag.as_deref(), Some("\"v1\""));
}

#[test]
fn parquet_footer_style_reads_return_last_eight_bytes() {
    let (url, _, server) =
        spawn_test_server(|request| full_or_ranged_response(request, PARQUET_LIKE_BYTES));

    let reader = HttpRangeReader::new();
    let result = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::Suffix { length: 8 }))
        .expect("footer-style suffix read should succeed");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(
        result.metadata.size_bytes,
        Some(PARQUET_LIKE_BYTES.len() as u64)
    );
    assert_eq!(result.bytes.as_ref(), b"lmnoPAR1");
}

#[test]
fn unauthorized_and_forbidden_map_to_access_denied() {
    for status_line in ["401 Unauthorized", "403 Forbidden"] {
        let (url, _, server) = spawn_test_server(move |_| TestResponse {
            status_line,
            headers: vec![("Content-Length".to_string(), "0".to_string())],
            body: Vec::new(),
        });

        let reader = HttpRangeReader::new();
        let error = runtime()
            .block_on(reader.read_range(&url, HttpByteRange::Full))
            .expect_err("access-denied statuses should fail");

        server.join().expect("test server should shut down cleanly");
        assert_eq!(error.code, QueryErrorCode::AccessDenied);
    }
}

#[test]
fn not_found_maps_to_object_not_found() {
    let (url, _, server) = spawn_test_server(|_| TestResponse {
        status_line: "404 Not Found",
        headers: vec![("Content-Length".to_string(), "0".to_string())],
        body: Vec::new(),
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 0,
                length: 4,
            },
        ))
        .expect_err("missing objects should fail");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectNotFound);
}

#[test]
fn range_not_satisfiable_maps_to_object_store_protocol() {
    let (url, _, server) = spawn_test_server(|_| TestResponse {
        status_line: "416 Range Not Satisfiable",
        headers: vec![
            ("Content-Length".to_string(), "0".to_string()),
            ("Content-Range".to_string(), "bytes */10".to_string()),
        ],
        body: Vec::new(),
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 0,
                length: 4,
            },
        ))
        .expect_err("unsatisfiable ranges should fail as protocol errors");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn malformed_partial_responses_map_to_object_store_protocol() {
    let (url, _, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![("Content-Length".to_string(), "4".to_string())],
            body: b"cdef".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
        ))
        .expect_err("partial responses without Content-Range should fail");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn mismatched_content_ranges_are_rejected_even_when_body_length_matches() {
    let (url, _, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "4".to_string()),
                ("Content-Range".to_string(), "bytes 0-3/10".to_string()),
            ],
            body: b"abcd".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
        ))
        .expect_err("content ranges that do not match the requested bytes should fail");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn from_offset_reads_reject_partial_responses_that_do_not_extend_to_eof() {
    let (url, _, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=6-".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "3".to_string()),
                ("Content-Range".to_string(), "bytes 6-8/10".to_string()),
            ],
            body: b"ghi".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::FromOffset { offset: 6 }))
        .expect_err("from-offset reads should extend through the end of the object");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn suffix_reads_reject_partial_responses_that_do_not_cover_the_final_bytes() {
    let (url, _, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=-3".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "3".to_string()),
                ("Content-Range".to_string(), "bytes 6-8/10".to_string()),
            ],
            body: b"ghi".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::Suffix { length: 3 }))
        .expect_err("suffix reads should return the final requested bytes");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn range_requests_reject_ok_statuses() {
    let (url, _, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
        TestResponse {
            status_line: "200 OK",
            headers: vec![("Content-Length".to_string(), "4".to_string())],
            body: b"cdef".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
        ))
        .expect_err("range requests should require HTTP 206");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn full_requests_reject_partial_content_statuses() {
    let (url, _, server) = spawn_test_server(|_| TestResponse {
        status_line: "206 Partial Content",
        headers: vec![
            ("Content-Length".to_string(), "11".to_string()),
            ("Content-Range".to_string(), "bytes 0-10/11".to_string()),
        ],
        body: b"hello world".to_vec(),
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::Full))
        .expect_err("full requests should require HTTP 200");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn body_length_mismatches_are_rejected() {
    let (url, _, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "3".to_string()),
                ("Content-Range".to_string(), "bytes 2-5/10".to_string()),
            ],
            body: b"cde".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
        ))
        .expect_err("partial bodies should match their declared content range length");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
}

#[test]
fn invalid_schemes_map_to_invalid_request() {
    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range("ftp://example.com/object", HttpByteRange::Full))
        .expect_err("unsupported schemes should fail validation");

    assert_eq!(error.code, QueryErrorCode::InvalidRequest);
}

#[test]
fn metadata_and_errors_redact_query_strings_from_signed_urls() {
    let (base_url, _, server) = spawn_test_server(|_| TestResponse {
        status_line: "401 Unauthorized",
        headers: vec![("Content-Length".to_string(), "0".to_string())],
        body: Vec::new(),
    });
    let signed_url = format!("{base_url}?X-Goog-Signature=super-secret&X-Goog-Expires=30#fragment");

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(&signed_url, HttpByteRange::Full))
        .expect_err("unauthorized signed URLs should fail");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(error.code, QueryErrorCode::AccessDenied);
    assert!(error.message.contains(&base_url));
    assert!(!error.message.contains("X-Goog-Signature"));
    assert!(!error.message.contains("fragment"));

    let (base_url, _, server) = spawn_test_server(|_| TestResponse {
        status_line: "200 OK",
        headers: vec![("Content-Length".to_string(), "5".to_string())],
        body: b"hello".to_vec(),
    });
    let signed_url = format!("{base_url}?sig=secret");
    let result = runtime()
        .block_on(reader.read_range(&signed_url, HttpByteRange::Full))
        .expect("full reads should succeed");

    server.join().expect("test server should shut down cleanly");
    assert_eq!(result.metadata.url, base_url);
}

#[test]
fn transport_failures_map_to_execution_failed() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
    let url = format!(
        "http://{}/object",
        listener.local_addr().expect("addr should resolve")
    );
    drop(listener);

    let reader = HttpRangeReader::new();
    let error = runtime()
        .block_on(reader.read_range(&url, HttpByteRange::Full))
        .expect_err("connection-refused reads should fail");

    assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
}

#[tokio::test]
async fn metadata_probe_is_optional_when_size_and_identity_are_known() {
    let reader = HttpRangeReader::new();
    let known = HttpObjectMetadata {
        url: "https://already-known.example/object".to_string(),
        size_bytes: Some(99),
        etag: Some("\"known\"".to_string()),
    };

    let resolved = reader
        .resolve_metadata_with_timeout(
            "https://already-known.example/object",
            Some(known.clone()),
            HttpMetadataProbeRequirements {
                require_size: true,
                require_etag: true,
            },
            None,
        )
        .await
        .expect("known metadata should skip probing");

    assert_eq!(resolved, known);
}

#[tokio::test]
async fn metadata_probe_handles_zero_byte_objects_via_unsatisfied_range_metadata() {
    let (url, requests, server) = spawn_test_server(|request| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/object");
        assert_eq!(request.headers.get("range"), Some(&"bytes=0-0".to_string()));
        TestResponse {
            status_line: "416 Range Not Satisfiable",
            headers: vec![
                ("Content-Length".to_string(), "0".to_string()),
                ("Content-Range".to_string(), "bytes */0".to_string()),
                ("ETag".to_string(), "\"empty\"".to_string()),
            ],
            body: Vec::new(),
        }
    });

    let reader = HttpRangeReader::new();
    let metadata = reader
        .probe_metadata_with_timeout(
            &url,
            HttpMetadataProbeRequirements {
                require_size: true,
                require_etag: false,
            },
            None,
        )
        .await
        .expect("zero-byte objects should be representable through metadata probing");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("range"), Some(&"bytes=0-0".to_string()));
    assert_eq!(metadata.url, url);
    assert_eq!(metadata.size_bytes, Some(0));
    assert_eq!(metadata.etag.as_deref(), Some("\"empty\""));
}

#[tokio::test]
async fn metadata_probe_fetches_when_size_or_identity_is_unknown() {
    let (url, requests, server) = spawn_test_server(|request| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/object");
        assert_eq!(request.headers.get("range"), Some(&"bytes=0-0".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "1".to_string()),
                ("Content-Range".to_string(), "bytes 0-0/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"a".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let resolved = reader
        .resolve_metadata_with_timeout(
            &url,
            Some(HttpObjectMetadata {
                url: url.clone(),
                size_bytes: None,
                etag: Some("\"v1\"".to_string()),
            }),
            HttpMetadataProbeRequirements {
                require_size: true,
                require_etag: true,
            },
            None,
        )
        .await
        .expect("metadata should be probed when size is unknown");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("range"), Some(&"bytes=0-0".to_string()));
    assert_eq!(resolved.size_bytes, Some(10));
    assert_eq!(resolved.etag.as_deref(), Some("\"v1\""));
}

#[tokio::test]
async fn resolve_metadata_reprobes_when_known_metadata_belongs_to_different_url() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
    let url = format!(
        "http://{}/object",
        listener.local_addr().expect("addr should resolve")
    );
    drop(listener);

    let reader = HttpRangeReader::new();
    let error = reader
        .resolve_metadata_with_timeout(
            &url,
            Some(HttpObjectMetadata {
                url: "http://different.example/object".to_string(),
                size_bytes: Some(100),
                etag: Some("\"stale\"".to_string()),
            }),
            HttpMetadataProbeRequirements {
                require_size: true,
                require_etag: true,
            },
            None,
        )
        .await
        .expect_err("mismatched metadata URLs must force a reprobe instead of reuse");

    assert_eq!(error.code, QueryErrorCode::ExecutionFailed);
}

#[tokio::test]
async fn rejects_identity_drift_when_if_range_validation_fails() {
    let (url, requests, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
        assert_eq!(request.headers.get("if-range"), Some(&"\"v1\"".to_string()));
        TestResponse {
            status_line: "200 OK",
            headers: vec![
                ("Content-Length".to_string(), "10".to_string()),
                ("ETag".to_string(), "\"v2\"".to_string()),
            ],
            body: b"abcdefghij".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = reader
        .read_range_with_validation(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
            Some(HttpRangeValidation::if_range_etag("\"v1\"".to_string())),
            None,
        )
        .await
        .expect_err("identity drift should be rejected when If-Range validation fails");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("if-range"), Some(&"\"v1\"".to_string()));
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
    assert!(error.message.contains("If-Range"));
}

#[tokio::test]
async fn surfaces_missing_exposed_headers_as_protocol_errors() {
    let (url, requests, server) = spawn_test_server(|request| {
        assert_eq!(request.headers.get("range"), Some(&"bytes=2-5".to_string()));
        assert_eq!(request.headers.get("if-range"), Some(&"\"v1\"".to_string()));
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "4".to_string()),
                ("Content-Range".to_string(), "bytes 2-5/10".to_string()),
            ],
            body: b"cdef".to_vec(),
        }
    });

    let reader = HttpRangeReader::new();
    let error = reader
        .read_range_with_validation(
            &url,
            HttpByteRange::Bounded {
                offset: 2,
                length: 4,
            },
            Some(HttpRangeValidation::if_range_etag("\"v1\"".to_string())),
            None,
        )
        .await
        .expect_err("validation should fail when required headers are not browser-visible");

    let request = finish_request(server, requests);
    assert_eq!(request.headers.get("if-range"), Some(&"\"v1\"".to_string()));
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
    assert!(error.message.contains("ETag"));
}

#[tokio::test]
async fn metadata_probe_learns_size_and_identity_before_range_reuse() {
    let (url, requests, server) = spawn_test_server_sequence(vec![
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "1".to_string()),
                ("Content-Range".to_string(), "bytes 0-0/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"a".to_vec(),
        },
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "4".to_string()),
                ("Content-Range".to_string(), "bytes 2-5/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"cdef".to_vec(),
        },
    ]);

    let mut reader = BrowserObjectRangeReader::new();
    let result = reader
        .read_extent(
            &BrowserObject::http(url.clone()),
            ByteExtent::new(2, 4).expect("valid extent"),
            None,
        )
        .await
        .expect("metadata probe should precede the validated extent read");

    let requests = finish_requests(server, requests);
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[0].headers.get("range"),
        Some(&"bytes=0-0".to_string())
    );
    assert_eq!(requests[0].headers.get("if-range"), None);
    assert_eq!(
        requests[1].headers.get("range"),
        Some(&"bytes=2-5".to_string())
    );
    assert_eq!(
        requests[1].headers.get("if-range"),
        Some(&"\"v1\"".to_string())
    );
    assert_eq!(result.metadata.resource, url);
    assert_eq!(result.metadata.size_bytes, 10);
    assert_eq!(result.metadata.identity, "\"v1\"");
    assert_eq!(result.bytes.as_ref(), b"cdef");
}

#[tokio::test]
async fn transport_surfaces_protocol_errors_when_validation_headers_are_unavailable() {
    let (url, requests, server) = spawn_test_server_sequence(vec![
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "1".to_string()),
                ("Content-Range".to_string(), "bytes 0-0/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"a".to_vec(),
        },
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "4".to_string()),
                ("Content-Range".to_string(), "bytes 2-5/10".to_string()),
            ],
            body: b"cdef".to_vec(),
        },
    ]);

    let mut reader = BrowserObjectRangeReader::new();
    let error = reader
        .read_extent(
            &BrowserObject::http(url),
            ByteExtent::new(2, 4).expect("valid extent"),
            None,
        )
        .await
        .expect_err(
            "validated range reads must fail when the response ETag is not browser-visible",
        );

    let requests = finish_requests(server, requests);
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].headers.get("if-range"),
        Some(&"\"v1\"".to_string())
    );
    assert_eq!(error.code, QueryErrorCode::ObjectStoreProtocol);
    assert!(error.message.contains("ETag"));
}

#[tokio::test]
async fn transport_metrics_count_metadata_probe_bytes_as_fetched_bytes() {
    let (url, requests, server) = spawn_test_server_sequence(vec![
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "1".to_string()),
                ("Content-Range".to_string(), "bytes 0-0/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"a".to_vec(),
        },
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "4".to_string()),
                ("Content-Range".to_string(), "bytes 2-5/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"cdef".to_vec(),
        },
    ]);

    let mut reader = BrowserObjectRangeReader::new();
    let result = reader
        .read_extent(
            &BrowserObject::http(url.clone()),
            ByteExtent::new(2, 4).expect("valid extent"),
            None,
        )
        .await
        .expect("probe-plus-read transport flow should succeed");

    let requests = finish_requests(server, requests);
    assert_eq!(requests.len(), 2);
    assert_eq!(result.bytes.as_ref(), b"cdef");
    assert_eq!(
        reader.metrics().bytes_fetched,
        5,
        "transport metrics should count the 1-byte metadata probe and the 4-byte range body"
    );
}

#[tokio::test]
async fn signed_url_metadata_round_trips_without_forcing_a_reprobe() {
    let (base_url, requests, server) = spawn_test_server_sequence(vec![
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "1".to_string()),
                ("Content-Range".to_string(), "bytes 0-0/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"a".to_vec(),
        },
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "4".to_string()),
                ("Content-Range".to_string(), "bytes 2-5/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"cdef".to_vec(),
        },
        TestResponse {
            status_line: "206 Partial Content",
            headers: vec![
                ("Content-Length".to_string(), "2".to_string()),
                ("Content-Range".to_string(), "bytes 6-7/10".to_string()),
                ("ETag".to_string(), "\"v1\"".to_string()),
            ],
            body: b"gh".to_vec(),
        },
    ]);
    let signed_url = format!("{base_url}?sig=secret&expires=30");

    let mut reader = BrowserObjectRangeReader::new();
    let first = reader
        .read_extent(
            &BrowserObject::http(signed_url.clone()),
            ByteExtent::new(2, 4).expect("valid extent"),
            None,
        )
        .await
        .expect("first signed-url extent read should succeed");
    let second = reader
        .read_extent(
            &BrowserObject::http(signed_url),
            ByteExtent::new(6, 2).expect("valid extent"),
            Some(first.metadata),
        )
        .await
        .expect("returned metadata should be reusable on the same signed URL without a reprobe");

    let requests = finish_requests(server, requests);
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[0].headers.get("range"),
        Some(&"bytes=0-0".to_string())
    );
    assert_eq!(
        requests[1].headers.get("if-range"),
        Some(&"\"v1\"".to_string())
    );
    assert_eq!(
        requests[2].headers.get("if-range"),
        Some(&"\"v1\"".to_string())
    );
    assert_eq!(
        requests[2].headers.get("range"),
        Some(&"bytes=6-7".to_string())
    );
    assert_eq!(second.bytes.as_ref(), b"gh");
}

#[tokio::test]
async fn signed_known_metadata_uses_the_canonical_resource_for_cache_reuse() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
    let base_url = format!(
        "http://{}/object",
        listener.local_addr().expect("addr should resolve")
    );
    drop(listener);
    let signed_url = format!("{base_url}?sig=secret#fragment");
    let identity = RangeCacheIdentity::strong(base_url.clone(), "\"v1\"", 8)
        .expect("quoted ETag should be cacheable");
    let persistent = Arc::new(MemoryPersistentExtentCache::with_max_entries(8));
    persistent
        .store_extent(
            &ExtentCacheEntry::new(
                ExtentCacheKey::from_identity(&identity),
                ByteExtent::new(0, 8).expect("valid extent"),
                Bytes::from_static(b"abcdefgh"),
            )
            .expect("valid cache entry"),
        )
        .expect("persistent cache should store the fixture");
    let mut reader = BrowserObjectRangeReader::with_persistent_cache(persistent);

    let result = reader
        .read_extent(
            &BrowserObject::http(signed_url.clone()),
            ByteExtent::new(2, 4).expect("valid extent"),
            Some(BrowserObjectMetadata {
                resource: signed_url,
                size_bytes: 8,
                identity: "\"v1\"".to_string(),
            }),
        )
        .await
        .expect("canonical known metadata should reuse the cached extent without a request");

    assert_eq!(result.bytes.as_ref(), b"cdef");
    assert_eq!(result.metadata.resource, base_url);
    assert_eq!(reader.metrics().bytes_fetched, 0);
    assert_eq!(reader.metrics().bytes_reused, 4);
    assert!(reader
        .cached_extents_for_testing()
        .iter()
        .all(|entry| !entry.key.resource.contains("sig=secret")));
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Runtime::new().expect("tokio runtime should be created for tests")
}

fn spawn_test_server<F>(handler: F) -> (String, Receiver<CapturedRequest>, JoinHandle<()>)
where
    F: FnOnce(&CapturedRequest) -> TestResponse + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
    let address = listener.local_addr().expect("listener addr should resolve");
    let url = format!("http://{address}/object");
    let (request_tx, request_rx) = mpsc::channel();

    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("test client should connect");
        let request = read_request(&mut stream);
        let response = handler(&request);
        write_response(&mut stream, response);
        let _ = request_tx.send(request);
    });

    (url, request_rx, server)
}

fn finish_request(server: JoinHandle<()>, requests: Receiver<CapturedRequest>) -> CapturedRequest {
    server.join().expect("test server should shut down cleanly");
    requests
        .recv()
        .expect("test should receive the captured request")
}

fn spawn_optional_test_server<F>(
    handler: F,
) -> (String, Receiver<Option<CapturedRequest>>, JoinHandle<()>)
where
    F: FnOnce(&CapturedRequest) -> TestResponse + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
    listener
        .set_nonblocking(true)
        .expect("test listener should become nonblocking");
    let address = listener.local_addr().expect("listener addr should resolve");
    let url = format!("http://{address}/redirected");
    let (request_tx, request_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_millis(500);
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let request = read_request(&mut stream);
                    let response = handler(&request);
                    write_response(&mut stream, response);
                    let _ = request_tx.send(Some(request));
                    return;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        let _ = request_tx.send(None);
                        return;
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("optional test listener failed: {error}"),
            }
        }
    });
    (url, request_rx, server)
}

fn finish_optional_request(
    server: JoinHandle<()>,
    requests: Receiver<Option<CapturedRequest>>,
) -> Option<CapturedRequest> {
    server
        .join()
        .expect("optional test server should shut down cleanly");
    requests
        .recv()
        .expect("test should receive the optional captured request")
}

fn spawn_same_origin_redirect_server() -> (String, Receiver<Vec<CapturedRequest>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
    let address = listener.local_addr().expect("listener addr should resolve");
    let source_url = format!("http://{address}/object");
    let target_url = format!("http://{address}/redirected");
    let (request_tx, request_rx) = mpsc::channel();
    let server = thread::spawn(move || {
        let (mut source_stream, _) = listener.accept().expect("source request should connect");
        let source_request = read_request(&mut source_stream);
        write_response(
            &mut source_stream,
            TestResponse {
                status_line: "302 Found",
                headers: vec![("Location".to_string(), target_url)],
                body: Vec::new(),
            },
        );
        listener
            .set_nonblocking(true)
            .expect("test listener should become nonblocking");
        let deadline = Instant::now() + Duration::from_millis(500);
        let mut captured = vec![source_request];
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let request = read_request(&mut stream);
                    write_response(
                        &mut stream,
                        full_or_ranged_response(&request, b"redirected"),
                    );
                    captured.push(request);
                    break;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        break;
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("same-origin redirect listener failed: {error}"),
            }
        }
        let _ = request_tx.send(captured);
    });
    (source_url, request_rx, server)
}

fn spawn_test_server_sequence(
    responses: Vec<TestResponse>,
) -> (String, Receiver<Vec<CapturedRequest>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("ephemeral port should bind");
    let address = listener.local_addr().expect("listener addr should resolve");
    let url = format!("http://{address}/object");
    let (request_tx, request_rx) = mpsc::channel();

    let server = thread::spawn(move || {
        let mut captured = Vec::with_capacity(responses.len());
        for response in responses {
            let (mut stream, _) = listener.accept().expect("test client should connect");
            let request = read_request(&mut stream);
            write_response(&mut stream, response);
            captured.push(request);
        }
        let _ = request_tx.send(captured);
    });

    (url, request_rx, server)
}

fn finish_requests(
    server: JoinHandle<()>,
    requests: Receiver<Vec<CapturedRequest>>,
) -> Vec<CapturedRequest> {
    server.join().expect("test server should shut down cleanly");
    requests
        .recv()
        .expect("test should receive the captured requests")
}

fn read_request(stream: &mut std::net::TcpStream) -> CapturedRequest {
    let mut buffer = [0_u8; 4096];
    let mut request = Vec::new();

    loop {
        let bytes_read = stream
            .read(&mut buffer)
            .expect("request bytes should be readable");
        if bytes_read == 0 {
            break;
        }
        request.extend_from_slice(&buffer[..bytes_read]);
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }

    let text = String::from_utf8(request).expect("request should be valid ASCII");
    let mut lines = text.split("\r\n");
    let request_line = lines.next().expect("request line should be present");
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts
        .next()
        .expect("method should be present")
        .to_string();
    let path = request_parts
        .next()
        .expect("path should be present")
        .to_string();

    let headers = lines
        .take_while(|line| !line.is_empty())
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_string()))
        .collect();

    CapturedRequest {
        method,
        path,
        headers,
    }
}

fn write_response(stream: &mut std::net::TcpStream, response: TestResponse) {
    let mut response_bytes = format!("HTTP/1.1 {}\r\n", response.status_line).into_bytes();
    for (name, value) in response.headers {
        response_bytes.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
    }
    response_bytes.extend_from_slice(b"Connection: close\r\n\r\n");
    response_bytes.extend_from_slice(&response.body);

    stream
        .write_all(&response_bytes)
        .expect("response should be written");
}

fn full_or_ranged_response(request: &CapturedRequest, object: &[u8]) -> TestResponse {
    let Some(range) = request.headers.get("range") else {
        return TestResponse {
            status_line: "200 OK",
            headers: vec![("Content-Length".to_string(), object.len().to_string())],
            body: object.to_vec(),
        };
    };

    let (start, end) = resolve_range(range, object.len());
    if start > end || end >= object.len() {
        return TestResponse {
            status_line: "416 Range Not Satisfiable",
            headers: vec![
                ("Content-Length".to_string(), "0".to_string()),
                (
                    "Content-Range".to_string(),
                    format!("bytes */{}", object.len()),
                ),
            ],
            body: Vec::new(),
        };
    }

    let body = object[start..=end].to_vec();
    TestResponse {
        status_line: "206 Partial Content",
        headers: vec![
            ("Content-Length".to_string(), body.len().to_string()),
            (
                "Content-Range".to_string(),
                format!("bytes {start}-{end}/{}", object.len()),
            ),
        ],
        body,
    }
}

fn resolve_range(range_header: &str, object_len: usize) -> (usize, usize) {
    let range = range_header
        .strip_prefix("bytes=")
        .expect("test server expects byte ranges");

    if let Some(suffix) = range.strip_prefix('-') {
        let suffix_len: usize = suffix.parse().expect("suffix length should be valid");
        let start = object_len.saturating_sub(suffix_len);
        return (start, object_len.saturating_sub(1));
    }

    let (start, end) = range
        .split_once('-')
        .expect("range should contain a start/end separator");
    let start: usize = start.parse().expect("range start should be valid");

    if end.is_empty() {
        return (start, object_len.saturating_sub(1));
    }

    let end: usize = end.parse().expect("range end should be valid");
    (start, end)
}
