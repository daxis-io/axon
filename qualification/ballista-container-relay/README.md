# Ballista container relay feasibility spike

**Result pending runner evidence.** This is a plaintext gRPC shuffle-shaped
probe under local Wrangler emulation on GitHub's `ubuntu-24.04` runner. It
does not establish hosted behavior, hosted speed, public-beta stability, or
compatibility with Ballista itself.

## Run

Open a pull request with changes to this directory or
`.github/workflows/ballista-container-relay.yml`. The workflow prechecks disk
and the installed local Docker engine before setup. It runs `bash run.sh` from
this directory on the dedicated runner. Engine-free checks use `npm ci`,
`npm run check`, `npm test`, and `npm run format:check`.
The job uploads short-lived receipts with stage names, byte counts, checksums,
elapsed times and cleanup status. Transfer payloads generate in memory and
are never written to disk.

Pins include Node 22.19.0, Wrangler 4.177.0, Miniflare 5.20261217.1, workerd
1.20261217.1, grpc-js 1.14.7, proto-loader 0.8.1 and BuildKit 0.20.2. The
Dockerfile contains the Node Alpine manifest digest. Wrangler's public
egress helper image is pinned by digest in Wrangler 4.177.0. Docker Engine
comes preinstalled on the runner and its exact server version is recorded.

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

shortcut: one pre-armed socket per case, add an authenticated connection pool
or a rendezvous protocol before supporting arbitrary parallel TCP dials.

The harness checks both directions, 64 MiB first, plus a disabled-relay
control, 16 simultaneous streams, cancellation and abrupt peer destruction.
It attempts 1 GiB each way after the mandatory cases if it has at least
12 GiB free and the measured 64 MiB rates fit the remaining time budget.
The gRPC client uses a 1 MiB receive window and generates 64 KiB messages.
It checks the entire byte count and SHA-256 incrementally using 64 KiB
messages, checks the peer identity, and verifies both sides release resources.
The missing-check assertion keeps a partial run red. Throughput figures are
in MiB/s under emulation on a CI runner.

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
