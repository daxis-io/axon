# Ballista container relay feasibility spike

**WORKS IN LOCAL EMULATION.** Two Containers exchanged plaintext HTTP/2
gRPC through both Durable Objects under `wrangler dev` on a GitHub-hosted
`ubuntu-24.04` runner. The disabled relay returned gRPC `UNAVAILABLE` with
zero bytes and zero destination RPCs. A separate gRPC request to B's
Docker bridge IP on port 50051 returned B's server identity, a 64 KiB
payload with three matching digests, and one completed RPC in B's stats.
The unused port 50054 returned `UNAVAILABLE`, zero bytes, and no server
identity. This confirms that A reached B in the emulator. The probe did
not trace any forwarding by the emulator sidecar. Cloudflare documents
hosted ingress through the owning DO. In the relay trials, the client
dialed only `127.0.0.1:50053`, the local relay paired exactly once per case,
the destination identified itself, and the counted trials recorded the
HTTP/2 bytes at both DOs.
[Container architecture](https://developers.cloudflare.com/containers/concepts/architecture/)

## Emulated CI runner results

[Run 51124342134, job 157878000535](https://github.com/daxis-io/axon/actions/runs/51124342134/job/157878000535)
at `b8a916ff733e52760754c6742f0c1d559738daf4` ran four A-to-B 1 GiB
trials on the same runner in counted, native, counted, native order.
The same two Containers, chunk sizes, sender SHA-256, receiver checks,
gRPC window, and shutdown logic were used throughout.

| A-to-B 1 GiB relay on the CI runner  | First sample, MiB/s | Second sample, MiB/s |
| ------------------------------------ | ------------------- | -------------------- |
| Per-DO byte-counting wrappers        | 39.82               | 40.66                |
| Native socket `pipeTo()` at both DOs | 126.92              | 123.15               |

The [earlier emulator baseline](https://github.com/daxis-io/axon/actions/runs/51119056287)
reported roughly 138-161 MiB/s across 64 MiB and 1 GiB transfers.
[Review run 51122584317](https://github.com/daxis-io/axon/actions/runs/51122584317)
reported roughly 24-26 MiB/s, about sixfold lower. The same-job A/B made
the native path 3.1x as fast as the counted path. The counting wrappers
therefore explain a substantial part of the slowdown. The A/B did not
isolate the remaining difference across historical runs.

The current counted 64 MiB rates were 39.29 MiB/s A to B and 39.26 MiB/s
B to A. The counted B-to-A 1 GiB rate was 40.95 MiB/s. All completed
streams matched all three digests. Container peak RSS during the 1 GiB
cases was 137,292 KiB (134.1 MiB). Workerd RSS was not profiled.
These measurements describe the emulator on the CI runner.

All 16 concurrent 8 MiB streams completed. In the separate cancel case,
one RPC was cancelled while the other 15 were paused, then all 15
completed. Killing the peer returned `UNAVAILABLE` after one 64 KiB chunk
and within 704 ms of initiating the kill. Both DOs drained. The job
verified cleanup of its containers, images, process group, listener and
caches. Net disk use before cleanup was 1,028,856 KiB.

The destination DO logged the emulator's `client disconnected` error
in nine of ten circuits in this run. The harness records that exact
destination pipe error and still requires the expected RPC result,
integrity checks, and both DOs to drain. Other recorded socket errors
fail the test. The log identifies the disconnect but does not establish
its precise ordering relative to the final gRPC status.

One trial exposed an emulator metadata difference. The destination DO
handler ran but received no logical `localAddress`. A fixed header carried the
test ID and both independent TCP probes subsequently passed. A later trial's
first 1 GiB request exceeded the initial 120-second deadline. The final
configuration used a 1 MiB gRPC receive window and disabled Nagle on the
relay sockets. The 64 MiB measurements determined whether the 1 GiB trial
fit the budget.

## Run

Open a pull request with changes to this directory or
`.github/workflows/ballista-container-relay.yml`. The workflow prechecks disk
and the installed local Docker engine before setup. It runs `bash run.sh` from
this directory on the dedicated runner. Engine-free checks use `npm ci`,
`npm run check`, `npm test`, and `npm run format:check`.
The job uploads short-lived receipts with stage names, byte counts, checksums,
elapsed times and cleanup status. Transfer payloads are generated in memory and
are never written to disk.

Pins include Node 22.19.0, Wrangler 4.177.0, Miniflare 5.20261217.1, workerd
1.20261217.1, grpc-js 1.14.7, proto-loader 0.8.1 and BuildKit 0.20.2. The
Dockerfile contains the Node Alpine manifest digest. Wrangler's public
egress helper image is pinned by digest in Wrangler 4.177.0. The versions
receipt reads the installed packages and runner tool versions at runtime.

## Byte path

Each test opens a reverse TCP connection from the origin DO into port 50052
in its Container. The Container writes one byte (1) to acknowledge the
connection. The origin DO opens the named destination DO with
`stub.connect(test + ":50051")`. The origin sends a fixed 32-byte ASCII test ID padded with spaces because the
local handler did not expose the logical socket address. The destination DO
consumes this header and opens its own Container port 50051 with `getTcpPort().connect()`. The origin DO sends one byte (2) to arm
the reverse relay. The next local client connection to `127.0.0.1:50053` uses
that reverse socket. After the control bytes and header, every hop pipes the raw
HTTP/2 bytes with backpressure. There is one TCP circuit per case and HTTP/2
multiplexes the RPCs. The Worker HTTP listener provides loopback test control.
Each gRPC client is created by its origin Container's process.

The relay handles one armed TCP connection per case. That is insufficient
for Ballista. The stock revision leases pooled connections to live fetch
streams, defaults to 64 concurrent requests per shuffle reader, requires
Arrow Flight and gRPC ports per executor, and defaults to 64 MiB connection
and 16 MiB stream HTTP/2 windows. The scheduler also dials each executor's
advertised gRPC address to launch and cancel tasks and to stop executors.
[Reader and pool](https://github.com/apache/datafusion-ballista/blob/40a6197aa10cc899f540b6160a6a8b46aff745a7/ballista/core/src/execution_plans/shuffle_reader.rs#L908-L930) |
[Default limits](https://github.com/apache/datafusion-ballista/blob/40a6197aa10cc899f540b6160a6a8b46aff745a7/ballista/core/src/config.rs#L321-L356) |
[Executor ports](https://github.com/apache/datafusion-ballista/blob/40a6197aa10cc899f540b6160a6a8b46aff745a7/ballista/executor/src/config.rs#L87-L92) |
[Scheduler RPCs](https://github.com/apache/datafusion-ballista/blob/40a6197aa10cc899f540b6160a6a8b46aff745a7/ballista/scheduler/src/state/executor_manager.rs#L420-L474) |
[Scheduler client address](https://github.com/apache/datafusion-ballista/blob/40a6197aa10cc899f540b6160a6a8b46aff745a7/ballista/scheduler/src/state/executor_manager.rs#L575-L601)

shortcut: one pre-armed socket per case, add connection rendezvous before
supporting arbitrary parallel TCP dials.

Both 64 MiB and 1 GiB transfers in each direction are mandatory for a
passing suite. The smaller transfers run first. If the 1 GiB transfers
exceed the time or disk budget, the suite records why and exits non-zero.
Every completed stream compares SHA-256 from three sources. The server
hashes bytes as it writes them and sends the digest in a gRPC trailer. The
client hashes what arrives and independently generates the expected digest.
For counted trials, both DOs count HTTP/2 bytes in each direction, excluding
relay control bytes. Each DO must count at least the delivered payload
toward the client and at least the HTTP/2 preface length toward the server.
For native trials, both DOs use socket-to-socket `pipeTo()` with the same
shutdown logic. The harness waits for the destination to consume the relay
header before the test client sends any bytes, leaving no prefix for the
native pipe to replay.

For the cancellation check, the other 15 streams pause after their first
chunk. The harness reads the destination's active, paused, cancelled and
completed counts before releasing the surviving streams. The peer kill
case uses a hard stop after the client receives the first chunk.

## Untested hosted risks

- The hosted default Container type is `lite` (1/16 vCPU, 256 MiB RAM,
  2 GB disk). The spike sets a 20-minute Container inactivity timeout, which
  starts when its DO becomes inactive. This is separate from the DO socket
  eviction window. The runner did not calibrate hosted resource limits or
  exercise inactivity expiry.
  [Container instance sizes](https://developers.cloudflare.com/containers/platform/limits/) |
  [Wrangler default](https://developers.cloudflare.com/workers/wrangler/configuration/#containers) |
  [Container inactivity timeout](https://developers.cloudflare.com/containers/api/durable-object-container/#setinactivitytimeout)

- `DurableObjectStub.connect()` is public beta. The spike exercised one
  pinned emulator and provides no evidence of beta stability or hosted speed.
  [Stub API](https://developers.cloudflare.com/durable-objects/api/stub/)
- A Durable Object and its Container may be placed in different locations.
  The CI throughput has no cross-location component.
  [Container placement](https://developers.cloudflare.com/containers/concepts/placement/)
- A long relay can consume its Durable Object CPU budget. The documented
  default is 30 seconds of active CPU per invocation. Time waiting on I/O
  is separate. The spike did not measure hosted CPU usage.
  [Durable Object limits](https://developers.cloudflare.com/durable-objects/platform/limits/)
- An open TCP socket prevents Durable Object eviction for at most 15 minutes
  per operation. Runtime restarts can drop live connections. The spike
  did not exercise eviction or recovery after a Durable Object restart.
  [Durable Object lifecycle](https://developers.cloudflare.com/durable-objects/concepts/durable-object-lifecycle/) |
  [TCP sockets](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/) |
  [Runtime updates](https://developers.cloudflare.com/workers/platform/limits/#runtime-updates)
- The documented outgoing connection limit is six per request. Workers count
  connections in their initial establishment phase. How Container port sockets
  and DO stub sockets are counted together in this relay remains unclear.
  [Durable Object limits](https://developers.cloudflare.com/durable-objects/platform/limits/) |
  [Workers connection accounting](https://developers.cloudflare.com/workers/platform/limits/#simultaneous-open-connections)
- The Workers runtime documents 128 MB per isolate. The Container RSS
  measurements do not cover Durable Object memory. Hosted backpressure under
  this limit with slow readers and Ballista-sized windows is untested.
  [Durable Object runtime](https://developers.cloudflare.com/durable-objects/concepts/what-are-durable-objects/) |
  [Workers memory](https://developers.cloudflare.com/workers/platform/limits/#memory)
- Silent peer loss without keepalive can leave an idle circuit appearing open
  until a timeout or another I/O operation. The forced Container kill checked
  explicit disconnect. Keepalive and silent network failure were untested.
  [TCP connection behavior](https://developers.cloudflare.com/fundamentals/reference/tcp-connections/)

## Documentation and hosted follow-up

- [Durable Object Container API](https://developers.cloudflare.com/containers/api/durable-object-container/)
- [Durable Object stub TCP API](https://developers.cloudflare.com/durable-objects/api/stub/)
- [Durable Object connect handler](https://developers.cloudflare.com/durable-objects/api/base/)
- [Local Containers development](https://developers.cloudflare.com/containers/guides/local-dev/)
- [Cloudflare bidirectional gRPC example](https://developers.cloudflare.com/containers/examples/bidirectional-grpc/)

Cloudflare documents Container ingress through the owning DO. The two
independent probes check the DO-to-DO connect handler and the owning DO's
raw socket into its Container. They distinguish a failed hop from a failure
after both hops open. Any future hosted test would require separate
authorization. The smallest one is one Worker with two named DOs and this
image, one tiny gRPC transfer in each direction through the reverse sockets,
and one disabled-relay control. Use an operator-only control endpoint and
verify the five hop receipts. No public shuffle endpoint is required.
