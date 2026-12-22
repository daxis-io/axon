# Ballista width-one fixture image

The default entrypoint is a static linux/amd64 supervisor running as UID/GID
65532. It runs the sealed ELF's self-check, starts the scheduler, starts one
executor, and waits for the scheduler to report that executor with one vcore.
Use one container per query. The root filesystem can be read-only with a
writable `/tmp` for Ballista scratch.

- `GET /healthz` on port 8080 returns 503 until registration, then 200.
  Startup has a 55-second deadline.
- An empty `POST /query` returns 202 when accepted. It returns 409 for every
  further start on that instance, including after a failed query.
- `GET /result` returns 404 before admission, 202 while running, and the stored
  fixture answer or failure afterward. The query has a 35-second deadline.
- Only the HTTP API listens outside loopback. The loopback scan relay forwards
  `POST /scan` to `http://axon-leaf.internal/scan` with fresh headers, a 72 KiB
  cap in each direction, and a 10.5-second outbound deadline inside the query
  deadline. It sends no credential and follows no redirects. The outbound
  handler planned for the next PR injects the real leaf credential before
  calling the scan Worker.
- SIGTERM closes admission, stops the client if active, then the executor and
  scheduler in order. Each live role gets one second before SIGKILL and up to
  250 ms for reaping. An unexpected owner exit closes admission and ends the
  instance with status 1. A result that already succeeded remains readable
  for up to two seconds after owner loss. Save the first final answer and
  never rely on this window. SIGTERM interrupts the grace period.
- Failure codes distinguish client exit status, an unexpected signal, and
  invalid output. Child stderr is discarded.

## Build inputs

The workflow downloads the public release asset ID 923139925 from tag
`qualification/ballista-elf-50558697070-1`, checks the ZIP length and SHA-256
before extraction, then uses the existing loader verification for the XZ, tar
member, source identity, ELF length, and ELF SHA-256. The runtime starts with
the loader's exact derived Noble OCI image
(`sha256:2140be0697550cece940bb3679675ceee34f44b5d750a6caee35f8ef904d31d1`).
CI recreates and verifies that layout from the release asset and digest-pinned
Ubuntu Noble blobs, then supplies the layout to BuildKit as a local named
context. The supervisor, CA, and bindings are copied in a single additional
layer. The runner verifies that the loaded image preserves both sealed
filesystem layers.

The reused loader verifier, synthetic public CA, task bindings, and expected
fixture answer come from Axon commit
`4d49aad5c9628c512479a2af8ad10375f58b8f8d`. Individual source digests
are checked in `stage.py`. The ELF comes from build source commit
`b34ae81a090e24e95ed9495ab94a6c763273190f`. The Go, BuildKit and Noble
images are pinned to their amd64 manifests. Source files for the supervisor come
from the workflow checkout. The build uses a fixed epoch, normalized staged
file metadata, a fixed Go toolchain and architecture baseline, and a
path-trimmed build with an empty build ID. The pinned exporter rewrites
added-layer timestamps to the fixed epoch. The Docker daemon and Buildx
client come from the GitHub runner. Cross-run byte identity of the output
archive is unverified.

## Linux qualification

Ordinary pull request CI builds and loads the image locally. Its fixture peer
serves Arrow IPC generated from the sealed partition rows using hash-pinned
wheels. It echoes the native scan identity and lets the unchanged Ballista
client validate the typed final result. The peer and deployed image share one
internal Docker bridge with no published ports or default external route.
The runner uses the shipped deadlines and limits the runtime to 0.5 CPU and
4 GiB. The summary reports the Docker image size, warm-cache registration
time, and query time. It samples cgroup v2 `memory.stat` (`anon` and `file`)
and per-process `Pss` from `smaps_rollup` during the slow scan, when readable.
The cgroup counters show memory charged to that cgroup. The executable's
cached pages can be charged elsewhere. Use these observations as warm-cache
test evidence only. They do not establish total resident memory, cold-start
memory, or a sizing figure.

The synthetic peer exercises HTTP forwarding and Ballista's width-one query.
Hosted outbound interception, leaf authorization and real scan execution,
Cloudflare resource limits, and platform startup and shutdown behavior require
their own qualification.
