# Hosted STOP follow-up evidence (Axon #204)

Review baseline `5904ef2d1c391d630d44b2265448d6c3469a91bd`. The source links below refer to the files in this evidence commit.

## B2-a — what the acknowledgement covers

1. **Admission starts with a durable, listable marker.** The front door derives the execution root from the configured root and ID, then awaits `mark_running` ([root derivation](../../crates/front-door/src/run.rs#L413), [caller](../../crates/front-door/src/server.rs#L633)). `mark_running` first acquires the owner slot, then awaits the owner-specific marker create; an ambiguous create only succeeds if a read-back confirms the same marker ([slot and marker creation](../../crates/object-commit/src/ops.rs#L189), [marker create/read-back](../../crates/object-commit/src/ops.rs#L234)). The owner slot alone is not the listable marker or admission.
2. **The create and sweep use the same control store.** The coordinator's output store and STOP CLI resolve the same output settings ([serve store](../../crates/front-door/src/deploy.rs#L459), [store construction](../../crates/front-door/src/deploy.rs#L321), [CLI store](../../crates/front-door/src/deploy.rs#L369)). `SplitStore` routes `_ops` and `_control` keys to control and lists the running directory through that store ([routing and listing](../../crates/object-commit/src/ops.rs#L721)). The native adapter uses `PutMode::Create` and collects the backing LIST stream, propagating list errors ([PUT](../../crates/object-commit/src/native.rs#L85), [LIST](../../crates/object-commit/src/native.rs#L177)). Coverage requires confirmed, undeleted markers to be visible to a later LIST ([store contract](../../crates/object-commit/src/store.rs#L142)). This is documented for direct R2 and S3 operations. No provider run was made. [R2 consistency](https://developers.cloudflare.com/r2/reference/consistency/) · [S3 consistency](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel)
3. **Authoritative STOP read, then start.** Only after marker creation returns does the front door re-read the configured root with `read_stop`. A present or unreadable STOP refuses the request; otherwise the query is admitted before the driver starts ([STOP reader](../../crates/front-door/src/server.rs#L224), [final admission check](../../crates/front-door/src/server.rs#L674), [driver call](../../crates/front-door/src/server.rs#L712)). The export driver calls `start_owned`, which requires the returned record to belong to this run and still be Running. `start_execution` creates at the derived execution-record key ([driver](../../crates/dist-harness/src/export/mod.rs#L610), [adapter](../../crates/dist-harness/src/export/commit.rs#L91), [record create](../../crates/object-commit/src/coordinator.rs#L319)).
4. **Acknowledgement, publication and resume.** The CLI sets STOP, sweeps, requires complete coverage and re-reads that STOP before acknowledging. The sweep cancels an existing running record or creates a terminal record at the same create-only key ([CLI acknowledgement](../../crates/front-door/src/main.rs#L199), [sweep](../../crates/object-commit/src/ops.rs#L321), [tombstone](../../crates/object-commit/src/coordinator.rs#L1150)). The driver checks STOP before publishing ([gate](../../crates/front-door/src/server.rs#L690), [export publish path](../../crates/dist-harness/src/export/mod.rs#L678)), and publication needs a CAS from Running under the deadline ([publication decision](../../crates/object-commit/src/coordinator.rs#L1112), [conditional update](../../crates/object-commit/src/coordinator.rs#L283)). Resume deletes only STOP, not the execution record ([resume](../../crates/front-door/src/main.rs#L254), [delete](../../crates/object-commit/src/ops.rs#L461)).

The acknowledged fence applies to previously **admitted** work, not every HTTP request received before STOP. The final successful post-marker STOP read is the admission point. A request whose marker becomes visible after the sweep is refused if its check still sees STOP. If STOP has completed and cleared before that check, it is admitted in the resumed interval. Revoking requests that have not yet admitted would be a different policy and would require a durable epoch across resume. Already-terminal results remain unchanged. Outstanding writes, including writes after resume from a cancelled execution, are not proof of publication or provider quiescence.

### Deterministic observations

The [test store](../../crates/front-door/tests/support/mod.rs#L543) sets STOP, completes the real sweep, checks that STOP still matches, and clears it before forwarding the paused create. The tests use the actual front door, loopback executor, and commit protocol. They do not invoke a provider or the CLI binary.

| Write held before storage | Sweep | Actual result after the hold |
| --- | --- | --- |
| [Running marker, with STOP left set](../../crates/front-door/tests/front_door.rs#L545) | STOP remains set | HTTP 503 `stopped`; no execution record |
| [Running marker, with STOP swept and resumed](../../crates/front-door/tests/front_door.rs#L570) | Complete, no cancellation or tombstone | HTTP 200 and durable Published after the post-marker check |
| [Execution record, after admission](../../crates/front-door/tests/front_door.rs#L597) | Complete, one tombstone | HTTP 409 `execution_conflict`; durable Cancelled after resume |

## B3-a — one golden input, both runtime paths

The [shared TSV](../../crates/scan-leaf-worker/tests/stop-roots.tsv) records configured prefix, exact decoded STOP key, and canonical root for the response header. One-column rows are refused. Its 8 accepted and 31 refused rows cover percent escapes and double encoding, UTF-8, canonical pchar encoding, slash rules, and bucket syntax. Rust calls the [production root resolver](../../crates/scan-leaf-worker/src/pure.rs#L101), [actual key builder](../../crates/object-commit/src/ops.rs#L43), and [status-reply validator](../../crates/scan-leaf-worker/src/pure.rs#L200). JavaScript calls the [actual named entrypoint](../../crates/front-door/worker/src/index.js#L16) and checks the key received by mocked CONTROL and the exact header for both running and stopped. Invalid rows perform no HEAD and return 503 without the authority header ([Rust test](../../crates/scan-leaf-worker/src/pure.rs#L548), [JavaScript test](../../crates/front-door/worker/test/front-door.test.mjs#L198)). The service and scan parser now agree on the configured root rather than comparing canonical Rust output to raw JS config.

### Local commands

From `dist-exec`, using the existing shared Cargo target with `CARGO_INCREMENTAL=0`:

- `cargo shared test --offline --locked -p axon-scan-leaf-worker --lib -j 2` — 18 cases passed
- `cargo shared test --offline --locked -p axon-front-door --test front_door stop_has_resumed -j 2` — 2 cases passed
- `cargo shared test --offline --locked -p axon-front-door --test front_door stop_during_marker_acquisition_refuses_admission -j 2` — 1 case passed
- `cargo shared clippy --offline --locked -p axon-scan-leaf-worker --target wasm32-unknown-unknown -j 1 -- -D warnings` — passed for the hosted Worker, using the cached Homebrew LLVM clang and llvm-ar paths

From `crates/front-door/worker`, `node --test` passed all 23 cases using the existing locked Wrangler dependencies. The suite includes the named entrypoint with mocked CONTROL and an offline local workerd binding check.

Formatting and diff checks passed. The full workspace and hosted provider operations were not run locally.
