# axon-dist-bench

One workload matrix and two measurement paths: a coordinator front-door scorecard and a
single-machine DataFusion SQL baseline. The loopback path can compare every typed result
without a provider account. The AWS runbook owns the VM lifecycle, not the benchmark binary.

## Workloads

| Id | Query (front door kind) | Oracle SQL (DataFusion 56 over Delta Kernel) | Compare |
|---|---|---|---|
| W1 | grouped scan/filter, remote reducers P=4 (`aggregate`) | `SELECT key, COUNT(*), SUM(id) FROM fact WHERE bucket < 8 GROUP BY key` | multiset |
| W2 | wide projection, Parquet export (`export`, single) | every column of `fact` | multiset |
| W3 | high-cardinality exact distinct, P=8 (`aggregate`) | `SELECT key, COUNT(DISTINCT id), COUNT(*) FROM fact GROUP BY key` | multiset |
| W4 | partitioned export, hash(key) × 8 (`export`) | `SELECT id, key, region, amount FROM fact` | multiset |
| J | hash join fact ⋈ fact on id, P=8 (`join`, hash) | `… FROM fact l JOIN fact r ON l.id = r.id` | multiset |
| B | broadcast join fact ⋈ dim on key (`join`, broadcast) | `… FROM fact f JOIN dim d ON f.key = d.key` | multiset |
| S | skewed hash join (Zipf key) ⋈ dim, P=8, probe splitting (`join`, hash) | as B | multiset |
| O | `ORDER BY amount DESC NULLS LAST, id`, 4 sorts (`order_by`) | the same | sequence |
| K | top-k: the same `LIMIT 100` (`order_by`) | the same | sequence |
| R | `ROW_NUMBER() OVER (PARTITION BY key ORDER BY amount DESC NULLS LAST, id)`, P=8 (`row_number`) | the same | multiset |

Data: `fixtures` writes `fact` with `axon-dist-datagen` (#161: seed 42, Zipf `key` over 256
values, 1% deletion vectors, 16,384-row groups under the 16 MiB leaf floor, uncompressed) and a
256-row `dim` (one row per `key`, so joins on `key` keep every live `fact` row). Each table is
pinned by the generated `bench-dataset.json` inventory. Both paths require its independently
retained `--fixture-sha256`. For hosted or remote reads, also pass the operator-pinned
`--fixture-prefix` (one lowercase tier segment ending in `/`, such as `tiny/` or `10g/`).
Both catalog URIs must name the exact `<tier>/fact/` and `<tier>/dim/` roots in the same fixture
bucket. Inventory keys stay relative to the tier (`fact/…` and `dim/…`); do not rewrite the
manifest to add the prefix. Omit `--fixture-prefix` for the existing bucket-root local layout.
For local tier testing, `--tables-dir` points to the bucket directory, not the tier directory.
Both paths verify the exact object set under the selected tables and stream-check each object
size and SHA-256 (Delta log, Parquet, and deletion vectors) before opening the named snapshot.
The front-door client checks the snapshot versions in both the preflight and the query
response. For Cloudflare, both requests also assert the verified tier root. On the existing
authenticated routes, the front-door Worker compares it to its `TABLE_URI_PREFIX` setting for
native container startup. The running coordinator checks the exact `fact` and `dim` aliases in
its own catalog. The client sends a batch only after the estimate confirms both checks and
its pinned versions. The catalog selects read locations. Set the same tier in the front-door
and scan Worker configs. The coordinator resolves planned file URLs under the catalog table
roots. Each executor validates those URLs against its own configured prefix before range
reads, retaining the tier in the object key.
Use immutable fixture prefixes. This does not attest to provider-side bucket bindings,
artifact identity, executor warm state, or objects rewritten after verification.
The inventory is scoped to the generated fact and dim
prefixes, not proof that an arbitrary Delta log cannot reference objects outside them.
Only use trusted generated manifests on immutable prefixes. Fixture verification reads the inputs and is not
in either query timing window.

**Oracle.** A result is read back through its manifest reference with the
`axon-dist-harness` readers (execution record `Published` with this seal; seal, receipts, pages
and parts verified by size and SHA-256) and digested as **typed rows**: each row in Arrow's row
format (`arrow-row`: type-aware, length-delimited, explicit null markers, so an integer never
equals the string of its digits and a null never equals a marker string), hashed (SHA-256), and
combined as a multiset (row count + order-free sums) or, for a total order, as a sequence; the
column types are compared too (only representation-only variants are folded: string, binary,
view and dictionary encodings). A result without types (an empty export: no part to read them
from) is `unverified`, never `identical`. A run counts only when the answer's execution id, the
submitted id and the manifest's agree and the manifest's output root **equals** that execution's
canonical run root (never a prefix match; cleanup deletes exactly that root).
Every input of every query (both join sides included) carries the snapshot version pinned at the
start of the run, for the estimate and the execution alike, so a table that advances mid-run
cannot desynchronize the oracle. **A mismatch, a readback error or any non-200 answer is a
failure.** Only a verified, matching publication of the run's own execution is deleted
afterwards; anything else (a transport error, `409`, a failure, a mismatch) is kept
(`retained`) and listed in `retained_for_reconciliation`. The client follows no redirect (every
request carries a secret).

## Matched timings and results

Each requested concurrency (1 and/or 8) has a **cold-requested** first batch, followed by
`--reps` **warm-requested** batches. These are scheduling labels. All current measurements
have `cache_state: unverified`. Neither the preflight and fixture reads nor a new workload,
connection, process or VM boot prove a cold cache. Warm-requested means a scheduled repeat,
not a measured cache hit.

The front-door scorecard (`axon-dist-scorecard-v2`) records:

- Per-attempt query response time, and separate query-only and estimate-through-publication
  times on published responses. Query-only spans the POST to `/v1/queries`, including server
  planning, admission and publication. Estimate-through-publication begins at the batch budget
  preflight, not at send time for each of its requests. Neither includes digest readback.
- Manifest ownership, typed expected and actual digests, and verification time measured from
  identity checks through verified publication readback and digest comparison. The native
  digest loop is timed separately from planning and stream pulls. These are different sinks,
  so native SQL stream timing is not a like-for-like durable publication timing.
- Per-cell nearest-rank p50/p95/p99 over the same verified attempts, with separate attempted
  and verified counts. An absent measurement stays missing. The
  coordinator's response `queued_ms` is arrival-to-slot, **including planning**, not pure queue
  time. When exposed, per-component batch samples retain admitted, queued-admission and
  refused-busy counters before/after and their deltas. These are component-wide, not attributed
  to individual queries. An absent queue measurement is null, not zero.
- Object counters cover the estimate plus query batch, divided among its attempts. Modeled
  USD combines those counters with query response time and does not separately price estimate
  CPU or wall time. Usage is labeled `estimate_and_query_batch_amortized`, not query-only.
  When counters are unavailable the charge uses the worst-case preflight estimate. The preflight uses the full requested concurrency, including c8,
  before sending queries. Each record carries SQL and pinned request hashes, with source
  revision, tracked-tree status, client binary SHA-256, catalog, and fixture SHA-256 in its
  envelope. The tracked check covers `dist-exec/` and tracked toolchain/Cargo config at build
  time. It is not hermetic provenance or deployment attestation. Hosted clients reject
  dirty or unverified tracked source. The AWS decoder also requires a clean source and exact pins.
- W2/W4 compare SQL rows and types. The front door verifies each durable Parquet publication,
  but the native path publishes nothing. **Cross-route durable export parity is unmeasured.**

### Native CLI

From `dist-exec/`, with an existing scratch directory and a new receipt path:

```sh
cargo run --locked -p axon-dist-bench -- native-baseline \
  --tables-dir /path/to/fixture-bucket --dataset /path/to/fixture-bucket/bench-dataset.json \
  --fixture-sha256 "$FIXTURE_SHA256" --scratch /path/to/dedicated-scratch \
  --concurrency 1,8 --reps 1 --receipt /path/to/native-attempts.json
```

DataFusion runs the exact ten SQL strings from the matrix. There is one execution partition
per SQL query. Kernel `Scan::execute` applies deletion vectors, reading one file at a time in
1,024-row batches over a one-batch channel. The output is digested batch by batch. A single
DataFusion runtime shares the configured memory pool (default 512 MiB) and spill-byte budget
(default 4 GiB) across the concurrent queries. Input/output batch-size checks are additional
bounds, not an OS RSS limit. Use a VM process memory limit and a dedicated volume/quota for a
hosted memory/disk envelope. The CLI checks the destination and stages the receipt before fixture access. Each setup and
each query cell gets a `--deadline-ms` window (default 600,000 ms, including SQL and digest).
Native deadlines are cooperative, not an OS kill deadline. A handled timeout stops scheduling
and writes a synced failed receipt with all completed cells and outcomes from the failed cell.
Abrupt process or VM loss can still leave the receipt missing.

For the tiny native W1 smoke, add `--tiny-w1-smoke` and `--fixture-prefix tiny/` and
point the catalog at the `tiny/fact/` and `tiny/dim/` roots. Supply the pinned tiny
manifest and its SHA-256 as usual. Both snapshot pins must be version 0. The flag
defaults to `--concurrency 1 --reps 0` and rejects other schedules. It runs the
matrix W1 SQL once, with phase `cold_requested` and cache state `unverified`.
The attempt receipt and terminal summary carry `mode: "tiny-w1-smoke"`.

Use `--1g-j-c8-focus --fixture-prefix 1g/` with the pinned 1g manifest and
catalog roots `1g/fact/` and `1g/dim/`, both at snapshot version 0. This mode
runs the matrix J SQL in two concurrency-8 batches, with one cold-requested
batch and one warm-requested batch. The 16 attempts use the same exact typed
digest comparison as the full matrix. Both receipts identify the mode and
record the configured memory and spill caps.

## Targets

`bench-local.sh` uses `cargo shared` for metadata and builds when `cargo-shared` is on
PATH, and plain Cargo otherwise. It honors `CARGO_TARGET_DIR`. The local script generates
its own fixture and hashes the manifest it just wrote. This checks local integrity and
binds the two routes to the same fixture, but is not independent pin evidence.


- `--target local` (default): loopback endpoints and a local table directory only (anything
  else is refused). `scripts/bench-local.sh` brings up the topology (`wrangler dev --local`:
  router, two scan Workers, the front door Worker with its Container stubs; the native executor
  with a dedicated `SCRATCH_DIR`; the coordinator) in its **own new directory** inside
  `BENCH_WORK_DIR` (`scripts/work-dir.sh`; nothing that was there before is touched, and the
  report goes beside it, never inside), checks 401 at every hop, writes the fixtures
  to the three local R2 buckets (`axon-dist-bench-fixtures`, `-exchange`, `-control`), runs the
  scorecard and a STOP rehearsal, and tears down; `scripts/teardown-local.sh RUN_DIR` stops every
  process, verifies no process, no listening port and no scratch file remains, and removes only
  that marked run directory (`tests/work_dir.rs`). A mismatch, an unverified or retained run, or a
  failed bench or STOP rehearsal keeps the whole run directory (local R2 state, logs) as evidence:
  it is named in the scorecard (`evidence_dir`) and `<report>/evidence-dir.txt`, and the teardown
  stops the processes but removes nothing. A failed metrics sample after a batch still records
  the batch's answers (`usage_status: unavailable`, priced at the worst-case estimate). The matrix (workload ids, concurrency, reps)
  is validated before anything runs. Set `BENCH_MATCH_NATIVE=1` for the full matrix to add
  `native-attempts.json` and the strict comparison `matched-parity.json`. The two routes share
  the requested concurrency, repetitions and `BENCH_DEADLINE_MS`. The tiny local command
  is `BENCH_ROWS=4000 BENCH_FILES=2 BENCH_REPS=1 BENCH_PROFILE=dev BENCH_MATCH_NATIVE=1
  bash crates/dist-bench/scripts/bench-local.sh` with local Wrangler and Worker build tools.
- `--target cloudflare` / `--target aws-vm`: the same matrix client against a hosted front door
  (the AWS VM baseline itself runs only through the runbook below). Refused
  unless every hosted guard is present (`--allow-hosted`, an explicit `--spend-cap-usd` (no
  default),
  `--stop-owner`, `--bucket-allowlist` covering the catalog, output and control buckets, and
  `CLOUDFLARE_ACCOUNT_ID` / `AWS_ACCOUNT_ID`), and refused while any URL still holds a
  `<placeholder>`. Before every batch the client-side spend cap prices it with
  `POST /v1/estimates` (worst case × concurrency) and stops the matrix rather than pass the cap.
  Where hosted counters are not sampled, the client marks usage unavailable and uses the
  worst-case estimate. Provider analytics are separate. **No provider was run in this PR.**

## Cloudflare tiny W1 smoke

Add `--tiny-w1-smoke --target cloudflare --fixture-prefix tiny/` to the guarded
`run` command. Set the catalog to the tiny `fact/` and `dim/` roots in the same
fixture bucket, supply the retained manifest and its independently pinned SHA-256,
and provide the explicit tables S3 endpoint. Both snapshots must be version 0.
Use new, distinct paths for `--json` and `--markdown`.

The flag selects `--workloads W1 --concurrency 1 --reps 0` and rejects conflicting
settings. The client authenticates an estimate to verify the tier, pinned version and
spend bound, then sends one authenticated `POST /v1/queries` with a fresh execution
ID. A refused preflight sends zero queries. The client disables HTTP retries and
redirects for the smoke and submits no follow-up query, even if the response is lost.
The front door and executors continue to enforce their deployed STOP and deadline rules.

The JSON scorecard identifies `mode: "tiny-w1-smoke"`. A pass requires one published
answer whose execution record, seal, receipts, result parts, and typed digest verify.
The single phase is `cold_requested` and provider cache state is `unverified`.
The smoke keeps hosted result objects for every outcome. A failed or ambiguous query
exits nonzero and records its execution ID and outcome for reconciliation in the scorecard.
After a successful estimate, the client durably creates `<json-path>.submission.json`
before sending the query. This receipt records the execution ID and root with
`state: "may_have_submitted"`. Use it to reconcile an interrupted run when the final
scorecard is unavailable. It remains alongside the final scorecard. Both JSON files
are create-only. A refused estimate writes a FAIL scorecard with zero query attempts.

## Cloudflare pinned W2 export

Add `--target cloudflare --pinned-w2-execution-id "$execution_id" --fixture-prefix 1g/`
to the guarded `run` command. Use the same ID in the Door's
`PRIVATE_EXPORT_EXECUTION_ID` before activating its bounded export profile. The ID
must be 1–64 ASCII letters, digits, hyphens or underscores, with no leading
underscore. Use the exact `1g/fact/` and `1g/dim/` catalog roots in one bucket.
Pass the independently approved 1 GiB fixture manifest and its separately retained
`--fixture-sha256`. Before contacting the Door, the client checks the manifest hash,
the exact catalog paths and object inventory, each object's size and hash, and
version 0 for both snapshots. Pass the
authorized output root and the separate `--control-bucket` so the client can verify
both the published record and its Parquet parts.

The flag selects `--workloads W2 --concurrency 1 --reps 0`. It rejects other schedules,
`--tiny-w1-smoke`, `--metrics`, and deadlines outside 1–600,000 ms. Use new, distinct
paths for `--json` and `--markdown`. The client sends one estimate with the pinned ID
and submits one query with the same ID after the tier, snapshot, query limits and
spend checks pass. The request uses the normal W2 wide projection and single
partition. Estimate and query requests have redirects and HTTP retries disabled.

The scorecard and `<json-path>.submission.json` use mode `pinned-w2-export`.
After the estimate passes, the client creates and syncs the submission receipt
before the query POST. It contains `state: "may_have_submitted"`, the exact
`execution_id` and its canonical `execution_root`. A refused estimate produces
a FAIL scorecard with zero query attempts and no submission receipt. A transport
failure without a response records status 0 and retains the ID for reconciliation.
A pass requires the client to read the published execution record and seal from
the control bucket, verify the receipts, manifest pages and Parquet parts, then
decode the Parquet and match its typed digest against the DataFusion SQL oracle.
The client keeps all results, including verified publications.
The launcher owns status reconciliation, the private export STOP request and
its acknowledgement. See the [bounded private Door profile](../front-door/worker/PRIVATE.md#bounded-private-w2-export-profile).

## AWS baseline runbook (`--target aws-vm`)

The matched single-node baseline runs on ONE pre-existing, stopped `temporary-native-baseline`
m7i.2xlarge in us-east-2, only through `scripts/aws-vm/baseline-runbook.sh` (config:
`scripts/aws-vm/aws-vm.example.json`), which owns the VM's whole lifecycle. Its safeties, in
order, each confirmed or the script refuses to go on:

1. **Hosted guard** (before any AWS call): `--allow-hosted`, an explicit positive
   `--spend-cap-usd` (no default) that covers the timer's worst case at `hourly_usd` ($0.4032),
   `--stop-owner`, `AWS_ACCOUNT_ID` (12 digits), an explicit allowlist
   `AXON_BASELINE_INSTANCE_IDS` holding the pre-existing baseline instance ids (masked in all
   output and the receipt) and `--bucket-allowlist` covering the config's `fixtures_bucket`;
   region us-east-2 only; a real `benchmark_command`, plus a trusted `fixture_prefix`,
   pinned fixture SHA-256, source revision and native executable SHA-256. Set
   `fact_snapshot_version` and `dim_snapshot_version` to the exact JSON integers from that
   fixture manifest, not to the latest versions observed on the VM.
2. **Before start**, STS must return the exact account in `AWS_ACCOUNT_ID`. EC2 must find the
   allowlisted instance with the tag `Purpose=temporary-native-baseline`. The runbook checks
   that shutdown behavior is `stop`, state is `stopped`, the type matches configuration and an
   instance profile is attached for SSM. It records the before-state.
3. **Stop on any exit**: the trap is armed for an *attempted* start, before `start-instances` is
   called; any exit after it (success, error, `SIGINT`/`SIGTERM` to the script, a start whose
   response the CLI lost) stops the instance (up to three times), waits for `stopped`, reconciles
   the state with `describe-instances` and prints it. A stop is **confirmed only when attributable
   to this attempt**. The stop request must report `running` to `stopping` or `stopped`,
   the stopped waiter must succeed, and a final describe must report `stopped`. Its transition
   time must be later than both the before-state transition and the start attempt, and at or
   before the final observation. Reconciliation ignores further
   `SIGINT`/`SIGTERM`. Every wait runs in the script's own shell, so a signal is handled within
   one 2-second poll.
4. **On-instance hard timer**, immediately after start: `sudo shutdown -h +N` through SSM Run
   Command (N defaults to 90, at most 180), read back from `/run/systemd/shutdown/scheduled`
   before any benchmark work: `MODE=poweroff` (or `halt`) and a `USEC=` deadline within two
   minutes of arming + N minutes; an empty `USEC=` or any other deadline fails.
5. **Off-instance switch**, independent of this session: a CloudWatch alarm with the built-in EC2
   stop action (`arn:aws:automate:us-east-2:ec2:stop`) when average CPU stays below 5% for 3 ×
   10-minute periods (missing data does not stop it), verified with `describe-alarms`. With
   `scheduler_role_arn` set to an existing execution role, also an EventBridge Scheduler one-time
   `ec2:stopInstances` at start + N + 15 minutes (`--action-after-completion DELETE`); without
   one, the alarm alone is the backstop (the default: no IAM change).
6. **Cleanup and receipt**, only after the confirmed stop: the alarm (and schedule) are deleted
   and a receipt (`axon-aws-baseline-receipt-v1`, `status` `completed` or `stopped after a
   failure`) records the before-state, start/stop timestamps, the billed hours estimate and its
   cost at $0.4032/h, the safeties, the final state and when it was observed (`observed_unix`).
   The runbook syncs the receipt, atomically replaces the destination, and syncs its directory
   before reporting success. A receipt-write failure after an otherwise successful run exits 8.
   An unconfirmed stop exits 6 and requires a manual stop. The warning and `<receipt>.FAILURE.json`
   report which timer, alarm and schedule this run installed. `no` means installation was never
   attempted, and `unconfirmed` means it was attempted without confirmation. Any installed
   switches remain in place. Stop time and cost stay open (`null`).

The benchmark itself runs on the VM (`benchmark_command`), which sources read-only R2 S3
credentials scoped to `axon-dist-bench-fixtures` from a root-only env file on the VM
(`r2_env_file`); the runbook never handles them and passes none through SSM. It creates no
instance, terminates nothing, and changes no security group or IAM beyond the alarm.
`scripts/aws-vm/runbook.test.mjs` (`node --test`, in CI) drives it against a stub `aws` CLI that
records every call: each guard's refusal with no AWS call, a `terminate` behaviour / running /
unprofiled instance never started, the order of the safeties, the scheduler variant, an
unconfirmed timer (none, an empty `USEC=`, a wrong deadline: stopped before any benchmark
work), a start whose CLI response was lost (still stopped and reconciled), a failed benchmark,
an instance that never reaches `stopped` (no completion receipt, a FAILURE receipt, alarm kept),
and `SIGINT` mid-benchmark (stopped, alarm deleted). **Not run against AWS in this
PR.**

The example command calls `native-baseline` and expects an existing binary, fixture manifest,
fixture endpoint configuration, and a dedicated scratch mount. The runbook supplies
`--catalog` from `fixtures_bucket` and `fixture_prefix`, plus `--fixture-prefix`,
`--fixture-sha256` and a unique root-owned /var/tmp attempt receipt path. Leave those flags
out of `benchmark_command`; a wrapper must forward them. Use the same tier, manifest hash
and pins as the hosted scorecard. The AWS receipt retains these expectations and only
accepts a native summary with the exact fixture prefix, catalog paths and snapshot versions. It retains the bounded
terminal summary from SSM stdout in `benchmark_result`, together with the VM receipt path
and content SHA-256 (including on handled partial failure). It never downloads the full file
through stdout. SSM success without a valid, identity-matched completed summary is exit 7.
A missing/invalid summary is null even if shutdown succeeds. Stop attribution, durable
lifecycle receipts and exit 6 take precedence regardless of benchmark outcome.

Set `"benchmark_mode": "tiny-w1-smoke"` in the guarded AWS config for the single
W1 attempt. Set `fixture_prefix` to `tiny/` and both snapshot versions to the JSON
integer `0`. Remove the matrix `--concurrency 1,8 --reps 3` arguments from
`benchmark_command`. The runbook supplies `--tiny-w1-smoke` alongside the fixture
flags. Completion requires a smoke-mode summary with one complete W1 result,
the exact SQL SHA-256, and the three Int64 columns in the multiset digest. The
receipt records the expected mode in `benchmark_expected.mode`. The default
`benchmark_mode` is `matrix`, which continues to require all ten workloads.

For the focused 1g AWS join run, set `"benchmark_mode": "1g-j-c8-focus"`,
`"fixture_prefix": "1g/"`, and both snapshot versions to the JSON integer `0`.
Pin the 1g manifest SHA-256. Set `"memory_bytes": 2147483648` and
`"spill_bytes": 4294967296` for the planned 2 GiB memory pool and 4 GiB spill cap.
The runbook supplies the mode and byte flags. Leave these flags and the
concurrency and repetition flags out of `benchmark_command`. Completion
requires exactly 16 J attempts, the pinned J SQL and typed multiset digest,
and a summary that echoes the configured caps. A failed batch can produce a
partial diagnostic summary under the existing failure contract.

### Retain native attempt timings

Pass `--retain-attempts-bucket "$approved_bucket"` to keep the native `attempts.json`
after a completed benchmark with a validated summary. Supply the existing private,
block-public-access AWS staging bucket in `us-east-2` owned by `AWS_ACCOUNT_ID`. The
instance profile needs its existing put access to `outputs/*` and an AWS CLI that
supports conditional `put-object`. The runbook assigns a new private guest directory
and checks the summary's path and lowercase SHA-256 before submitting the upload.
On the timer's verified boot, the uploader checks that the file is a private
regular file no larger than 4 MiB before reading it. This cap leaves room for the
360-attempt matrix. The uploader verifies the native SHA-256 and requests SSE-S3
encryption, SHA-256 verification, and conditional creation at
`outputs/native-baseline/<run-id>/attempts.json`.

The default omits the export and its receipt field. Failed benchmarks retain their
bounded summary when available. Their raw reports can contain provider diagnostics.

For an opted-in run, `attempts_retention` records the bucket and status.

- `not-attempted` means the operator did not submit an uploader command. The key,
  SHA-256 and command ID are null. Malformed or missing metadata makes the typed
  summary invalid and exits 7 after stopping. A valid summary naming a different
  run's file stays in `benchmark_result` and exits 9 after stopping with
  `benchmark: "Success"`.
- `unconfirmed` means submission was attempted without receipt of a verified
  upload confirmation. It covers guest refusal (including the size cap), collisions,
  upload failures, lost responses and interruption during or after submission.
  The key and expected SHA-256 are recorded, with the SSM command ID when available.
  The object may exist.
- `retained` means SSM succeeded and returned a confirmation for the expected
  checksum and encryption.

A completed benchmark with incomplete retention exits 9 after stopping.
Stop reconciliation, including exit 6 for an unconfirmed stop, takes precedence.

To verify independently from an operator shell using approved AWS read access,
set `bucket` and `key` from `attempts_retention` and `expected_sha256` from
`benchmark_result.attempts_sha256`. Download to a new private directory and
compare the file's SHA-256 to the native summary.

```sh
download_dir=$(mktemp -d)
aws --region us-east-2 s3api get-object --bucket "$bucket" --key "$key" \
  --expected-bucket-owner "$AWS_ACCOUNT_ID" "$download_dir/attempts.json" >/dev/null &&
  printf '%s  %s\n' "$expected_sha256" "$download_dir/attempts.json" | shasum -a 256 -c -
```

### Same-boot R2 credential handoff

`r2_bootstrap_seconds` defaults to `0`, which uses `r2_env_file`. Set it to a
JSON integer from 1 through 300 to let a separately reviewed provisioner hand
off a bucket-scoped read-only credential during the guarded boot. The confirmed
shutdown time must leave the full handoff window and at least five minutes of
margin when the runbook submits the command. The same SSM command bounds the
wait and subsequent benchmark within the remaining pre-shutdown budget.

After confirming the guest timer and the off-instance stop switch, the runbook
prints the boot ID read from the timer's authenticated SSM invocation, a fresh
nonce, the wait deadline, and the guest path. The fixed `r2-bootstrap.py` loader
checks that boot ID, creates the nonce directory under a verified tmpfs `/run`
with mode `0700`, and waits for one atomic rename to
`/run/axon-r2-<nonce>/credentials.json`. The provisioner must write a regular
`root:root` file with mode `0600`, installed from a private staging file on the
same mount. Its JSON fields are `instance_id`, `boot_id`, `nonce`, the integer
`expires_unix`, and an `env` object with `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT_URL_S3`, and optional
`AWS_SESSION_TOKEN`. The endpoint must be the HTTPS Cloudflare R2 account
endpoint. The loader validates the binding and expiry, removes the file and
directory, and passes the credential only in the existing benchmark process's
environment. The receipt records public handoff IDs and readiness without
credentials. A timeout or invalid handoff follows the same stop and failure
receipt path.

For a separately authorized run, use the operator companion in `scripts/aws-vm` as
soon as the launcher prints its guarded handoff. Set the same `AWS_ACCOUNT_ID`
and `AXON_BASELINE_INSTANCE_IDS` as the launcher. Use the exact full instance
ID from the launch command and the boot ID, nonce and deadline from that session.

```sh
python3 -B scripts/aws-vm/r2-provision.py \
  --instance-id "$instance" --boot-id "$boot" --nonce "$nonce" --until-unix "$until" \
  --inputs-bucket "$approved_bucket" --inputs-prefix "$approved_prefix" \
  --expected-r2-endpoint "$expected_r2_endpoint"
```

At the hidden prompt, supply one JSON object with `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_ENDPOINT_URL_S3`, and optional
`AWS_SESSION_TOKEN`. An existing secure source can pipe the same JSON directly
to stdin. Use an already issued bucket-scoped read-only credential that remains
valid throughout the benchmark. The handoff deadline only limits delivery.
Supply the independently known R2 endpoint and the existing private,
block-public-access inputs bucket and approved prefix (ending in `/`) from the
metadata review. The inputs bucket must belong to `AWS_ACCOUNT_ID`.

The companion targets the allowlisted instance in `us-east-2`. It checks the
same-boot loader directory and obtains a fresh RSA recipient from the exact
successful SSM invocation. OpenSSL CMS AuthEnvelopedData uses AES-256-GCM with
RSA-OAEP/SHA-256. S3 carries the ciphertext under a create-only run-specific key.
The second exact-instance SSM operation pins the ciphertext SHA-256 and checks
the decrypted binding and expiry. It stages the loader file on private tmpfs
and uses Linux `renameat2(RENAME_NOREPLACE)` to publish it as a one-link file.
Publication fails if that operation is unavailable or the destination already
exists. A guest timer expires the private staging directory even if the
operator loses contact.

Live qualification is pending for the selected guest's root SSM execution,
Python, OpenSSL 3, AWS CLI and instance-profile S3 access, systemd timer, and
tmpfs publication. The operator needs Python 3.9+, OpenSSL 3 and a current
AWS CLI. Verify cleanup authority on the approved prefix before the first
live run. S3 requires existing
`s3:GetObject` and `s3:DeleteObject` for ETag-matched deletion, or
`s3:DeleteObjectVersion` for an acknowledged version ID. If the current
authority cannot perform the applicable cleanup, that live gate is blocked.
After an ambiguous upload, the companion performs bounded reads of the exact
attempt key. It requires matching attempt metadata and ciphertext SHA-256
before deleting by the ETag or version from that same read. An absent read
cannot rule out a late upload. The companion reports unresolved uploads and
unconfirmed deletes with the exact key for follow-up. The launcher receipt
independently confirms loader readiness and benchmark outcome.

### Remaining gates

The tiny loopback/native run is a correctness and measurement-wiring check, not hosted
qualification. Larger tiers still need bounded streaming distributed readback for non-export
results (the existing readers concatenate join/reduce/sort/window parts), controlled
native RSS, filesystem quota/reclaim and hard process deadline measurements, larger immutable fixture inventories, and
measurement of startup and cache preconditions per route at c1/c8. An actual provider comparison
also needs separately authorized provisioning/preflight, deployment and binary identity,
read-only fixture and output policy and a proof tying actual object reads to the pinned catalog
and manifest. Also needed are observed queue/cache state, billing and stop-owner evidence,
and a native durable export path if comparing W2/W4 publication. Do not use tiny timings
to infer provider price, throughput, spill headroom or cold-start behavior.

Credentials come from the environment only: `COORDINATOR_SECRET`, `LEAF_SHARED_SECRET` (for
executor metrics), `BENCH_OUTPUT_ACCESS_KEY_ID` / `BENCH_OUTPUT_SECRET_ACCESS_KEY` (read the
output and control buckets), and `AWS_*` for a hosted table store.

## Matched scan Worker range-cap qualification

This scorecard uses the real scan Worker WASM in local workerd with Miniflare R2.
Both arms use the same native benchmark binary for Delta planning, the independent
DataFusion oracle, and result verification. Only the Worker build changes. The
runner requires PR #261 to be merged into Axon main and verifies both clean source
checkouts. It pairs the landed commit with its first parent. A merge must name
the reviewed head as its second parent and have the exact tree produced by a
clean `git merge-tree --write-tree` of those parents. A single-parent landing
must carry the full reviewed patch with identical pre- and post-image blobs. The runner rejects
a rebase tail or a squash whose patch differs. Fetch PR #261's reviewed head
before running so that the reviewed diff is available for squash validation.

The existing tiny fixture is 250,000 physical rows and 12 fact Parquet files.
The `fixtures` command fixes the generator seed at 42, and the runner records
and verifies that seed in the pinned manifest. Its SHA-256 is
`29f5fa0b90a83bba8e7d78d0126fce549235641cc35a5c9037d7a6241a69430b`.
Both Delta snapshots are version 0. The measured task projects adjacent
`id` and `bucket` INT64 chunks from row group 0 of `fact/part-00000.parquet`.
The residual `id < 1024` keeps IPC output small and the oracle applies the same
filter independently over the pinned Delta snapshot with deletion vectors.
The Worker receives the identical v1 task at every cap except for the buffer cap.

The default sweep executes five serial iterations of 128, 320, 448, 640 and
16,384 KiB. The two uncompressed INT64 chunks total about 256 KiB for 16,384
rows. Coalescing with copy-out needs roughly 512 KiB plus the retained bitmap
for that step. The middle caps bracket the expected exact-read band and 640 KiB
is a predicted coalesced candidate. The enforced high control is 16 MiB, where
both arms must return the oracle result with matching GET attempts and completed
body bytes. Every iteration also needs an avoided refusal at 320 or 448 KiB
whose successful post attempt starts more GETs and reads at most as many complete
body bytes as the high control. The scorecard records `qualification: "unmet"` when that signature
is absent. Adjacent chunks can transfer equal bytes with different GET attempt
counts and accounted peaks.

From the harness checkout root, prepare the fixture and verify only its identity,
plan and oracle with the following commands. The retained fixture inventory
totals 84,229,321 bytes across 19 objects, plus the 4,056-byte manifest. Check
physical availability on the evidence and resolved Cargo target volumes before
starting the builds. If space is tight, choose a destination with room for the
retained evidence or defer the run. Keep existing targets and evidence.

```bash
target=$(cargo shared metadata --locked --no-deps --format-version 1 \
  --manifest-path dist-exec/Cargo.toml | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')
df -h . "${target%/*}"
cargo shared build --offline --locked --manifest-path dist-exec/Cargo.toml -p axon-dist-bench -j 1
bench="$target/debug/axon-dist-bench"
proof=$(mktemp -d "$PWD/.worker-range-cap.XXXXXX")
mkdir "$proof/scratch"
"$bench" fixtures --dir "$proof/fixture" --rows 250000 --files 12
"$bench" worker-range-cap --tables-dir "$proof/fixture" --scratch "$proof/scratch" \
  --receipt "$proof/inputs.jsonl"
```

After #261 lands, prepare clean detached worktrees for the landed revision and
its first parent. Install the locked Worker tools in the harness checkout with
`npm ci --prefix dist-exec/crates/scan-leaf-worker` and use the Worker build
prerequisites documented in the [scan Worker README](../scan-leaf-worker/README.md).
Keep Rust and Node toolchains fixed for the pair. The runner uses the existing
`release-worker` profile with the `local-stop` scan-only harness. Use
`worker-build` 0.9.0 and set `WASM_BINDGEN_BIN` to the pinned 0.2.130 executable
if the default on PATH differs. The runner uses the locked npm esbuild binary by
default and records any explicit `ESBUILD_BIN` override. Set the macOS wasm
compiler and archiver variables as documented in the Worker README.

```bash
post=$(gh pr view 261 --repo daxis-io/axon --json state,mergeCommit \
  --jq 'select(.state == "MERGED") | .mergeCommit.oid')
test -n "$post"
git fetch origin main
git fetch origin refs/pull/261/head
pre=$(git rev-parse "$post^1")
git worktree add --detach "$proof/pre-source" "$pre"
git worktree add --detach "$proof/post-source" "$post"
df -h "$proof"
node dist-exec/crates/dist-bench/scripts/worker-range-cap.mjs \
  "$bench" "$proof/pre-source" "$proof/post-source" "$proof/fixture" "$proof/matched"
```

`run.json` identifies the host, exact tool versions, tool executables, npm lock,
Cargo home config, and source pair. Each arm captures its source tree, Cargo
lock, workspace/profile manifest, build invocation and loaded Worker module
identities. The two worktrees build serially using the target directory returned
by `cargo shared metadata`. Cargo may reuse fingerprinted dependencies in the
shared target. Each arm keeps its own bundled JS/WASM, Miniflare persistence,
oracle scratch, and receipts outside that target. The runner snapshots the
native benchmark executable once and checks that both receipts identify it.
These receipts identify the actual build inputs and artifacts for the pair.

The runner records `df -Pk` before each Worker build for the shared Cargo target
and the evidence destination. Its evidence preflight budgets the measured native
executable size plus 168,458,642 bytes of object payload for the two retained R2
copies, and rechecks each R2 copy budget after its Worker build. Allow additional
space for Miniflare metadata, artifacts, scratch and any Cargo cache growth.
Compile space depends on the existing target, including which fingerprints and
artifacts are reusable. There is no portable deterministic build-space minimum.
Defer the build when the resolved target volume cannot support it.

All scans run against one local isolate per arm. `table_get_attempts` counts
TABLES GETs started, even if a started read fails or is dropped.
`table_completed_body_bytes` counts bytes from bodies read to completion by the
binding. An admitted v1 task returns HTTP 200 with a typed `LeafResultV1`, including
`outcome.Err.kind == "LimitExceeded"` for a budget refusal. The
[Worker smoke test](../scan-leaf-worker/scripts/smoke.sh) checks this contract
with an eight-byte trailer read. Each scorecard row requires HTTP 200, the exact
matched request hash, matching response identity, and reconciliation of completed
body bytes with `metrics.bytes_fetched`. HTTP errors, missing counts, and byte
mismatches retain raw evidence and fail qualification.

The leaf's accounted peak is present on success. Wall time covers local HTTP
submission through response body receipt. The measurement covers local workerd
and Miniflare R2, with Worker CPU time unmeasured. An avoided refusal requires a
pre `LimitExceeded` and a post success whose digest, row count and column types
agree with DataFusion. The runner retains both arms' JSONL receipts, including
when `scorecard.json` records an unmet qualification.
