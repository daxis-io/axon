# axon-dist-bench

The scorecard harness: one workload matrix, run through the coordinator front door
(`crates/front-door`), every run read back from its published manifest and checked against
DataFusion, reported as JSON and markdown. The same binary runs the local dry run and, once a
human approves, hosted Cloudflare or an AWS VM: only the target configuration changes.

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
pinned at its latest version when the run starts; the front door pins the same version at
planning.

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

## Measurements (per run)

Cold (the first execution of a workload) and warm (later repetitions) wall time at concurrency 1,
nearest-rank p50/p95/p99 (with few samples p95 and p99 are the maximum), the same over one batch
at concurrency 8; result rows; retries and HTTP resends (from the stage counters); peak accounted
buffer, DataFusion pool peak, spill count and bytes; object GET/PUT/LIST/DELETE and bytes read
and written, sampled from every component's authenticated `/v1/metrics` before and after each
batch (a query's share is the batch total over the concurrency); the front door's estimate
(expected and worst case); and the **measured cost** of a successful query, pricing the measured
counters with `crates/front-door/config/pricing.json` (Worker CPU modelled from measured Worker
bytes; Container seconds = native busy time + the coordinator awake for the run).

## Scorecard (`axon-dist-scorecard-v1`)

```text
{ schema, label ("LOCAL/DRY-RUN"), target, generated_at_ms,
  settings { workloads, reps, concurrency, deadline_ms, catalog, control_bucket, spend_cap_usd,
             stop_owner, pinned_versions[] },
  dataset (bench-dataset.json), pricing { source, as_of, path }, usage_notes[],
  summaries[ { id, name, sql, oracle_rows, runs, succeeded, failures, all_identical, cold_ms,
               warm { n, p50_ms, p95_ms, p99_ms, max_ms }, concurrent { … },
               concurrent_batch_wall_ms, table_bytes_read, bytes_written, get_ops, put_ops,
               list_ops, retries, peak_accounted_bytes, peak_pool_bytes, spilled_bytes,
               estimate_usd, measured_usd_per_success } ],
  runs[ { workload, concurrency, rep, cold, execution_id, status, oracle, wall_ms, queued_ms,
          result_rows, retries, http_resends, peak_accounted_bytes, peak_pool_bytes, spill_count,
          spilled_bytes, leaf_invocations, native_invocations,
          usage { front_door, workers, native: { get, put, list, delete, table_bytes_read,
                  output_bytes_read, bytes_written, busy_ms } },
          estimate_usd, estimate_worst_case_usd, measured_usd, error, retained } ],
  stopped, retained_for_reconciliation[], verdict { all_identical, failures, wall_s } }
```

The markdown table has one row per workload (rows, oracle, cold, warm and c=8 percentiles, MB
read and written, GET/PUT/LIST, retries/failures, peak accounted, pool and spill MB, estimated
and measured USD).

## Targets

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
  is validated before anything runs.
- `--target cloudflare` / `--target aws-vm`: the same matrix client against a hosted front door
  (the AWS VM baseline itself runs only through the runbook below). Refused
  unless every hosted guard is present (`--allow-hosted`, an explicit `--spend-cap-usd` (no
  default),
  `--stop-owner`, `--bucket-allowlist` covering the catalog, output and control buckets, and
  `CLOUDFLARE_ACCOUNT_ID` / `AWS_ACCOUNT_ID`), and refused while any URL still holds a
  `<placeholder>`. Before every batch the client-side spend cap prices it with
  `POST /v1/estimates` (worst case × concurrency) and stops the matrix rather than pass the cap.
  Hosted object counts come from the provider's analytics (Workers isolates cannot be sampled):
  pass no `--metrics` and the counters are zero. **Not run in this PR.**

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
   region us-east-2 only; a real `benchmark_command`.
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

Credentials come from the environment only: `COORDINATOR_SECRET`, `LEAF_SHARED_SECRET` (for
executor metrics), `BENCH_OUTPUT_ACCESS_KEY_ID` / `BENCH_OUTPUT_SECRET_ACCESS_KEY` (read the
output and control buckets), and `AWS_*` for a hosted table store.
