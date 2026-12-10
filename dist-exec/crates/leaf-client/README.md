# Leaf HTTP client

Construct `LeafClient::new(endpoints, secret, per_endpoint_concurrency)` and call `execute(&v1_task).await` for the existing V1 API or `execute_task(&task).await` for a versioned `ScanTask` (V1 or V2). `execute_with_attempts` also returns per-request endpoint and wall time, including resends. Endpoints are HTTP(S) origins. `LeafClient::new` rejects URL userinfo (a username or password), query strings, and fragments.

The pool uses round robin and bounds concurrency per endpoint. It resends on transport failures before a complete response, including truncated bodies, and on HTTP 503 `busy`. A resend uses another endpoint when there is one, with the same query ID, task ID, and attempt. Other HTTP errors carry their status and Worker error code. Each response is capped, decoded, validated, and checked against the request version and identity. A cap or validation failure is not retried. The response cap is derived from `max_output_bytes` as 4/3 of the output plus 64 KiB, bounded to 1–64 MiB. The 64 MiB ceiling is absolute. Leaves count `max_output_bytes` in encoded bytes (base64 Arrow IPC or aggregate JSON), and the response adds a JSON envelope (identity and metrics); Arrow IPC base64-encodes to 4/3 of its size, so 48 MiB of IPC is exactly 64 MiB before the envelope. Keep HTTP tasks' `max_output_bytes` comfortably below 48 MiB (for example 32 MiB): a response that exceeds the ceiling fails with `ResponseTooLarge` and is not retried.

A connection cut mid-request can leave the first scan running while a resend runs elsewhere. Each client call sends at most `max_retries + 1` read-only copies, and server busy limits still apply.

Endpoints may carry a base path (for example a gateway's `http://host/leaf-1`): routes are appended to it.

`execute_v3(&TaskEnvelopeV3)` posts a contract version 3 task to `/v3/tasks`. It validates the `TaskResultV3` against the envelope it sent (identity and the derived receipt key), caps responses at 64 KiB, and returns the response size and the `x-axon-export-metrics` header. Resends:
- a `503 busy` was refused at admission, so it is resent unchanged;
- a transport failure or `503 lease_expired` may leave the first copy's parts behind (or the copy still running), so that resend uses a fresh random invocation id (`fresh_invocation_id`: `r` and 128 random bits). The id is valid whatever the original's length and cannot collide with another caller's invocation on the same fence.

Copies never write the same keys, and the result names the copy that answered.

Pool waits use at most `timeout_slack` in total per call. Acquiring a slot does not eat into the task's scan budget, except after a transport failure: that resend may also wait on the scan budget the failed request did not use (what it waits beyond the slack is deducted from the budget it sends), so one unreachable endpoint does not fail calls while the other endpoints are busy with slow tasks. Each dispatch sends the budget remaining after previous HTTP requests and backoff, excluding pool waits. The entire call has an async timeout of `deadline_ms + timeout_slack`, including queueing, requests, and backoff. `timeout_slack` and `max_retries` can be adjusted before sharing the client. Defaults are five seconds of slack and three resends.
