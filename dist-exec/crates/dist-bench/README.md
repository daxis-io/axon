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
and parts verified by size and SHA-256) and digested: each row rendered with Arrow's display
formatter, hashed (SHA-256), and combined as a multiset (row count + order-free sums) or, for a
total order, as a sequence. **A mismatch, a readback error or any non-200 answer is a failure.**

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
          estimate_usd, estimate_worst_case_usd, measured_usd, error } ],
  stopped, verdict { all_identical, failures, wall_s } }
```

The markdown table has one row per workload (rows, oracle, cold, warm and c=8 percentiles, MB
read and written, GET/PUT/LIST, retries/failures, peak accounted, pool and spill MB, estimated
and measured USD).

## Targets

- `--target local` (default): loopback endpoints and a local table directory only (anything
  else is refused). `scripts/bench-local.sh` brings up the topology (`wrangler dev --local`:
  router, two scan Workers, the front door Worker with its Container stubs; the native executor
  with a dedicated `SCRATCH_DIR`; the coordinator), checks 401 at every hop, writes the fixtures
  to the three local R2 buckets (`axon-dist-bench-fixtures`, `-exchange`, `-control`), runs the
  scorecard and a STOP rehearsal, and tears down; `scripts/teardown-local.sh WORK_DIR` stops every
  process and verifies no process, no listening port and no scratch file remains.
- `--target cloudflare` / `--target aws-vm`: the same code against hosted endpoints. Refused
  unless every hosted guard is present (`--allow-hosted`, `--spend-cap-usd` (default $50),
  `--stop-owner`, `--bucket-allowlist` covering the catalog, output and control buckets, and
  `CLOUDFLARE_ACCOUNT_ID` / `AWS_ACCOUNT_ID`), and refused while any URL still holds a
  `<placeholder>`. Before every batch the client-side spend cap prices it with
  `POST /v1/estimates` (worst case × concurrency) and stops the matrix rather than pass the cap.
  Hosted object counts come from the provider's analytics (Workers isolates cannot be sampled):
  pass no `--metrics` and the counters are zero. **Not run in this PR.**

Credentials come from the environment only: `COORDINATOR_SECRET`, `LEAF_SHARED_SECRET` (for
executor metrics), `BENCH_OUTPUT_ACCESS_KEY_ID` / `BENCH_OUTPUT_SECRET_ACCESS_KEY` (read the
output and control buckets), and `AWS_*` for a hosted table store.
