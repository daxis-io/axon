# Leaf HTTP client

Construct `LeafClient::new(endpoints, secret, per_endpoint_concurrency)` and call `execute(&v1_task).await` for the existing V1 API or `execute_task(&task).await` for a versioned `ScanTask` (V1 or V2). `execute_with_attempts` also returns per-request endpoint and wall time, including resends. Endpoints are HTTP(S) origins. `LeafClient::new` rejects URL userinfo (a username or password), query strings, and fragments.

The pool uses round robin and bounds concurrency per endpoint. It resends on transport failures before a complete response, including truncated bodies, and on HTTP 503 `busy`. A resend uses another endpoint when there is one, with the same query ID, task ID, and attempt. Other HTTP errors carry their status and Worker error code. Each response is capped, decoded, validated, and checked against the request version and identity. A cap or validation failure is not retried. The response cap is derived from `max_output_bytes` as 4/3 of the output plus 64 KiB, bounded to 1–64 MiB.

A connection cut mid-request can leave the first scan running while a resend runs elsewhere. Each client call sends at most `max_retries + 1` read-only copies, and server busy limits still apply.

Pool waits use at most `timeout_slack` in total per call. Acquiring a slot does not eat into the task's scan budget. Each dispatch sends the budget remaining after previous HTTP requests and backoff, excluding pool waits. The entire call has an async timeout of `deadline_ms + timeout_slack`, including queueing, requests, and backoff. `timeout_slack` and `max_retries` can be adjusted before sharing the client. Defaults are five seconds of slack and three resends.
