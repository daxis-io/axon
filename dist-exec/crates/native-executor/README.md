# Native scan executor

The binary serves `GET /healthz` and the Worker-compatible `POST /scan`. It requires `LEAF_SHARED_SECRET` and `TABLE_URI_PREFIX`, an absolute `file:///.../`, `s3://bucket/.../`, or `r2://bucket/.../` root. A bucket or filesystem root requires explicit `ALLOW_ROOT_PREFIX=1`. The process must have read access to the configured root. S3 credentials, region, and endpoint come from standard `AWS_*` variables supported by `object_store` (for R2 set `AWS_ENDPOINT`, `AWS_REGION=auto`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY`). `ENABLE_TEST_LOCAL_STORE=1` enables `LOCAL_STORE_ROOT` to map an S3 bucket to local files for offline smoke tests. S3 requires `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`; set `ALLOW_AWS_METADATA_CREDENTIALS=1` explicitly to allow the SDK credential chain instead.

Optional settings: `LISTEN_ADDR` (default `0.0.0.0:8080`), `MAX_CONCURRENT_SCANS` (available parallelism), `MAX_BUFFERED_BYTES` (1 GiB total, divided among concurrent scans), `MAX_BODY_BYTES` (1 MiB), and `REQUEST_TIMEOUT_MS` (120000). The timeout includes body reading and scan execution, with up to 100 ms (at most half the remaining lease) reserved for returning the leaf result. `MAX_CONNECTIONS` (1024), `HEADER_TIMEOUT_MS` (10000), and `SHUTDOWN_DRAIN_MS` (30000) bound connection handling and shutdown. SIGINT and SIGTERM stop accepting requests and drain active requests.

Build the image from `dist-exec/` with `docker build -f crates/native-executor/Dockerfile .`. Example Cloudflare Containers configuration (the accompanying Worker must forward requests to the container; this snippet does not deploy it):

```toml
[[containers]]
class_name = "NativeExecutor"
image = "./crates/native-executor/Dockerfile"
image_build_context = "."
max_instances = 2

[[durable_objects.bindings]]
name = "NATIVE_EXECUTOR"
class_name = "NativeExecutor"

[[migrations]]
tag = "v1"
new_sqlite_classes = ["NativeExecutor"]
```

Supply the environment and secret to the container through the container's Worker integration. Do not put credentials in the config file.

Pin the base images by digest for reproducible production builds.
