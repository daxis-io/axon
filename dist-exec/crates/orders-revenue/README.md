# Local orders revenue adapter

`axon-orders-revenue` is a single-invocation private process for the `orders_revenue_v1` Surface. Its caller must supply a private, immutable directory containing a verified Arco Delta bundle and must validate the complete orders schema, USD units, order ID uniqueness and source limits before starting the child. The caller owns the wall-clock timeout and delivery authorization.

The executable accepts one JSON object on stdin, limited to 64 KiB. It requires `contract: "orders_revenue_v1"`, an absolute `delta_directory`, an explicit `delta_version` (0–15), ISO `start_date` and exclusive `end_date`, a UTF-8 `status` of at most 4096 bytes, and `deadline_ms` (1–10000). The private response contains the contract, version, ordered rows and execution metadata. An out-of-domain monetary result is a typed error.

Each invocation starts the authenticated coordinator and native executor routers on ephemeral IPv4 loopback ports. The coordinator receives a V1 aggregate on the single catalog name `orders`. Both executor pools point to the same native HTTP server. V3 partial scans apply typed Date32 and string predicates and group equal day/amount pairs. The native final reducer counts the groups. After verifying the published seal and its parts, the adapter computes exact weighted cents in i128, checks the signed i64 output domain and emits days in ascending order. This preserves sums whose intermediate values exceed i64. There is no SQL input.

The virtual file store is rooted at the supplied directory. The V3 commit store and both hop secrets live in this process for one invocation. A `s3://` namespace in a V3 receipt names the in-memory store. No object service is contacted. The profile assumes a verified source of at most 8 MiB and one million rows, has a 128-task admission cap, and permits at most 10000 output days.

Build from `dist-exec/` with `cargo shared build --locked -p axon-orders-revenue`. The Turntable qualification drives this executable through its ordinary delegated Surface API.
