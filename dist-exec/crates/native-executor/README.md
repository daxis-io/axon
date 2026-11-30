# Native scan executor

The binary serves `GET /healthz` and the Worker-compatible `POST /scan`. It requires `LEAF_SHARED_SECRET` and `TABLE_URI_PREFIX`, an absolute `file:///.../` or `s3://bucket/.../` root. The process must have read access to the configured root. S3 credentials, region, and endpoint come from standard `AWS_*` variables supported by `object_store` (for R2 set `AWS_ENDPOINT`, `AWS_REGION=auto`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY`). `LOCAL_STORE_ROOT` optionally maps an S3 bucket's keys to a local directory for offline tests.

Optional settings: `LISTEN_ADDR` (default `0.0.0.0:8080`), `MAX_CONCURRENT_SCANS` (available parallelism), `MAX_BUFFERED_BYTES` (1 GiB total, divided among concurrent scans), `MAX_BODY_BYTES` (1 MiB), and `REQUEST_TIMEOUT_MS` (120000). The timeout includes body reading and scan execution. SIGINT and SIGTERM stop accepting requests and drain active requests.

Build the image from `dist-exec/` with `docker build -f crates/native-executor/Dockerfile .`. Example Cloudflare Containers configuration (the accompanying Worker must forward requests to the container; this snippet does not deploy it):

```toml
[[containers]]
class_name = "NativeExecutor"
image = "./crates/native-executor/Dockerfile"
max_instances = 2

[[durable_objects.bindings]]
name = "NATIVE_EXECUTOR"
class_name = "NativeExecutor"

[[migrations]]
tag = "v1"
new_sqlite_classes = ["NativeExecutor"]
```

Supply the environment and secret to the container through the container's Worker integration. Do not put credentials in the config file.
