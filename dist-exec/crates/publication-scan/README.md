# Native scan of a pinned publication

This crate consumes one Arco analytical publication supplied by a trusted local
host. It computes independent counts and sums for orders and refunds. A successful
invocation returns both aggregates and one usage receipt. A failed invocation
returns no aggregate. The original CLI is stateless. An optional Unix journal
retains local receipts. Both execution modes read only supplied table bytes.

## Build and verify

From the `dist-exec` workspace run

```sh
cargo +1.95.0 build --locked -p axon-publication-scan
cargo +1.95.0 test --locked -p axon-publication-scan
cargo +1.95.0 clippy --locked -p axon-publication-scan --all-targets --no-deps -- -D warnings
```

Use `axon_publication_scan::execute(&request_bytes, approved_sha256).await` in
a native host. The equivalent single-request CLI is

```sh
target/debug/axon-publication-scan "$approved_request_sha256" < request.json
```

Supply the request as compact, UTF-8, key-sorted JSON without a trailing newline.
Every digest is a lowercase SHA-256 hex string. The host derives the approval
digest independently from its admitted invocation, exact owner-opened publication
and objects, branch, scope and original absolute deadline. Passing a checksum
chosen by a client does not establish authority.

## Contract

The request has exactly seven fields.

| Field | Meaning |
|---|---|
| `invocation` | Host-selected digest identifying the admitted execution |
| `scope`, `branch` | Digests for the authorized scope and branch |
| `deadline_ms` | Absolute Unix millisecond deadline |
| `publication_sha256` | Digest of the canonical publication |
| `publication` | Owner record with version 1, scope, branch, cut_sha256, expires_ms and tables |
| `objects` | Standard base64 Parquet bytes keyed by orders and refunds |

Both `tables` and `objects` require exactly `orders` and `refunds`. Each member
uses `name`, `table_id`, `cut_sha256`, `schema`, `rows`, `bytes` and `sha256`.
The table ID is the digest of the canonical array `[scope,branch,name]`. Its cut
must equal the publication's original transactional cut. Each file must match
its own digest and declared byte length. The fixed schema is
`amount_cents:int64:required:v1`.

Both footers are checked before either task starts. Each file contains 1–4,096
rows, one row group, one required signed 64-bit amount column, up to 1 MiB of
supplied bytes and up to 4 MiB of declared uncompressed column data. Encoded
input is bounded by two maximum base64 strings and 16 KiB of metadata. These
limits do not bound total process memory. The two tasks run sequentially via
the existing v1 leaf and a private `MemoryRangeReader` per table. Each has
one aggregate group, 4 MiB of leaf buffer budget and 16 KiB of task output.
Their common time budget ends at the earliest of the host deadline,
publication expiry and four seconds after local processing starts.

The receiver compares non-null counts with the expected row counts and the
leaf's actual read, post-deletion and post-filter metrics. Signed addition is
checked in physical row order. An intermediate overflow refuses the whole
request, including overflow while processing refunds after orders succeeded.

## Receipt and retries

On success stdout contains a single canonical JSON document. It binds
`invocation`, `publication_sha256`, `result` and `usage` through
`receipt_sha256`, the SHA-256 of those four fields as a canonical object.
Each result member contains integer `rows` and `cents`. Preserve the signed
64-bit integers exactly when forwarding or validating the bytes.

Usage records the sum of the two verified file sizes as `input_bytes`, total
rows read as `rows` and two completed leaf calls as `tasks`. It excludes JSON,
base64 overhead and overlapping ranges inside each in-memory reader. This is
logical usage for one successful execution. Failed work or duplicate execution
costs require accounting at the host.

The CLI exits nonzero on refusal, emits a short reason to stderr and writes no
receipt. A host must also discard truncated responses, digest mismatches, nonzero
exits and responses that arrive after the deadline. Bound the process and pipe
lifetime externally. Repeating the exact authorized request with the stateless
CLI produces the same receipt while the deadline and hold remain valid. It
recomputes both tasks. The host remains responsible for durable invocation
identity, cost reservation, cancellation and final disclosure checks.

The cut is opaque to Axon. The producer must prove that both tables reflect
that transactional frontier. Arco and the host own retention and revocation.
A retained request can outlive an explicit release, so the host must recheck
current authority before dispatch and disclosure. No latest lookup, arbitrary
SQL, join, network service or provider deployment is part of this profile.

## Recover a lost reply on one Unix host

Use a dedicated absolute, canonical directory owned by the service account with
mode `0700`. Keep its ancestors stable and private. The filesystem must support
advisory directory locks, atomic same-directory rename and file and directory
sync. Do not mix writers, serve the directory from different hosts or roll it
back independently of the host ledger.

Before dispatch, commit the invocation, exact approved request digest, original
deadline, publication identity, reservation and journal location at the host.
The journal commands are

```sh
target/debug/axon-publication-scan --store "$dir" "$approved_request_sha256" < request.json
target/debug/axon-publication-scan --lookup "$dir" "$invocation" "$approved_request_sha256"
target/debug/axon-publication-scan --prune "$dir"
```

The equivalent synchronous Rust functions are `store::submit`, `store::lookup`
and `store::prune`. Run them outside the async executor. Keep using the same
directory and invocation for the entire operation. Never route retries through
the stateless CLI. Check authorization and reopen the exact publication before
disclosure, including when retrying after a timeout or process exit.

1. Submission binds a single invocation to the exact wire digest, scope,
   branch, publication, execution deadline and publication expiry. A pending
   record is synced before running the leaf. The directory lock is released
   during execution. Neither new deadlines nor altered objects can adopt it.
2. A terminal outcome replaces only that pending record. Each change writes a
   private file, syncs it, atomically renames it and syncs the directory.
   Only then can the CLI write a receipt. Repeating a live, completed request
   returns the original canonical receipt without another leaf execution.
3. After ambiguous delivery use **lookup only**. It accepts no request body and
   starts no scan. A committed result completed before its deadline can be
   recovered until publication expiry. Recheck the original receipt and settle
   the original reservation once. Rejected executions return their original
   error with no aggregate.

| stderr / nonzero exit | Host action |
|---|---|
| `OUTCOME_UNKNOWN` | Keep the reservation. A live or interrupted scan has no committed result. Retry lookup only. |
| `NOT_FOUND` | No selected record. Absence alone cannot prove the request was never sent. |
| `UNAVAILABLE` | Local I/O or lock unavailable. Back off and retry lookup. |
| `INTEGRITY` | Binding mismatch or damaged record. Stop and investigate. |
| `EXPIRED` | No disclosure. Preserve the host's accounting evidence. |
| `LIMIT` | Input, retention interval or directory capacity exceeded. |

Each journal holds up to 4,096 selected records of at most 4 KiB each, plus
one staging file. Records contain receipt aggregates, usage and identity
digests. They exclude source Parquet bytes and credentials. The admission
horizon is 24 hours plus one second of clock tolerance. A full journal refuses
new claims. Schedule `--prune` from the host. It returns integer `removed` and
`retained` counts. It discards unselected staging data and removes expired
claims and results, including expired pending records. Interrupted sweeps can
be repeated. A damaged record stops cleanup for operator investigation.

Expiry fences replay of the original request after cleanup. The host must
never approve a new request under an old invocation ID. An early release or
revocation must block lookup at the host, as Axon cannot observe owner-side
changes. Local receipt data remains until expiry and a sweep. A crash after
claim and before terminal durability may permanently leave the disposition
unknown. Disk loss, external mutation, clock rollback and multi-host failover
are outside this journal's guarantees.
