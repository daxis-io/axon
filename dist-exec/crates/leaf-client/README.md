# Leaf HTTP client

Construct `LeafClient::new(endpoints, secret, per_endpoint_concurrency)` and call `execute(&task).await`. Endpoints are origin URLs. The pool uses round robin, bounds concurrency per endpoint, and retries connection failures and HTTP 503 up to three times. HTTP errors carry their status and Worker error code. Each response is capped, decoded, validated, and checked against the request identity. `max_response_bytes`, `timeout_slack`, and `max_retries` can be adjusted before sharing the client; defaults are 16 MiB, five seconds, and three retries.
