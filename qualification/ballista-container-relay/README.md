# Ballista container relay feasibility spike

**WORKS IN LOCAL EMULATION.** Two Containers exchanged plaintext HTTP/2
gRPC through both Durable Objects under `wrangler dev` on a GitHub-hosted
`ubuntu-24.04` runner. The disabled relay returned gRPC `UNAVAILABLE` with
zero bytes and zero destination RPCs.

[Run 51118532999](https://github.com/daxis-io/axon/actions/runs/51118532999)
at `be587951ab6a2f874d7a83719915b6405d49f9fb` completed these checks:

| Check                 | Result                                                                                                                                                                      |
| --------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 64 MiB each way       | Both SHA-256 checks passed at 119.63 MiB/s A to B and 117.22 MiB/s B to A.                                                                                                  |
| 1 GiB each way        | Both SHA-256 checks passed at 133.37 MiB/s A to B and 134.83 MiB/s B to A.                                                                                                  |
| 16 concurrent streams | All 16 delivered 8 MiB and matched their checksums. The server saw 16 active RPCs.                                                                                          |
| Cancel one stream     | One RPC returned `CANCELLED`, the server released it, and the other 15 finished with matching checksums.                                                                    |
| Kill the peer         | After one 64 KiB chunk, the client returned `UNAVAILABLE` 69 ms after initiating peer destruction. Both DOs released the circuit.                                           |
| Cleanup               | No new Docker containers or images, live Wrangler process group, or control listener remained. The spike removed its caches. Net disk use before cleanup was 1,028,660 KiB. |

All rates are emulated CI runner throughput. During the 1 GiB transfers both
Container processes reported peak RSS under 122 MiB. The DOs use backpressured
streams and retain only the bounded relay header and any remainder of its
first read. The trial did not profile workerd RSS separately.

One trial exposed an emulator metadata difference. The destination DO
handler ran but received no logical `localAddress`. A fixed header carried the
test ID and both independent TCP probes subsequently passed. A later trial's
first 1 GiB request exceeded the initial 120-second deadline. The final
configuration used a 1 MiB gRPC receive window and disabled Nagle on the
relay sockets. All mandatory cases ran before the large transfer, and the
64 MiB measurements determined whether the 1 GiB trial fit the budget.

The trial does not establish hosted behavior, hosted speed, public-beta
stability, or compatibility with Ballista itself.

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
