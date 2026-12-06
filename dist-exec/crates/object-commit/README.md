# axon-object-commit

Exactly-once object commit for [contract version 3](../../README.md#contract-version-3). Workers and native executors write task output straight to object storage (R2, S3) and the coordinator decides what becomes visible without handling rows.

Exactly-once is a property of **acceptance**, not execution. Any number of attempts and concurrent invocations may run and write. Each task accepts at most one invocation. A stage is readable only through an immutable seal that names one winner per planned task. An execution publishes at most one result. The protocol needs exactly two conditional writes:

- `put_if_absent` (create-only, `If-None-Match: *`);
- `put_if_match` (ETag compare-and-swap, `If-Match`).

It never uses a listing to decide visibility and never renames. The core is wasm32-clean: no Tokio, no `std::time` (an injected `Clock` supplies time), and `?Send` futures on wasm32.

## State machine and invariants

This section is normative: the code and tests implement it, and later pull requests build on it.

### Objects and write authority

| Object | Key | Kind | Written by |
|---|---|---|---|
| execution record `E` | `<root>/_control/<exec>/_execution.json` | CAS | coordinator |
| stage plan `P(s)` | `<root>/_control/<exec>/<stage>/_stage.json` | create-only, immutable | coordinator |
| task fence record `F(s,t)` | `<root>/_control/<exec>/<stage>/<task>/_fence.json` | CAS | coordinator |
| stage outcome `O(s)` | `<root>/_control/<exec>/<stage>/_seal.json` | create-only, immutable: a seal **or** a closure tombstone | coordinator |
| parts, manifest pages, receipt | `<root>/<exec>/<stage>/<task>/<fence>/<inv>/…` | create-only, immutable | executors (one invocation each) |

Executors write only under their own invocation prefix in the data namespace. Everything under `_control/` is coordinator-only. On S3, deny executor principals `<root>/_control/*`. R2 tokens and bindings are bucket-scoped, so to keep that separation on R2, serve `_control/` from a bucket the executors cannot write; a routing store is later work. Identifiers never start with `_`, so `_control` cannot collide with an execution id.

### Transitions and their linearization points

Each transition commits in exactly one store operation. The **linearization point** is that operation.

| Transition | Precondition (re-checked at the commit) | Linearization point |
|---|---|---|
| `start_execution` | none | create `E` = `Running`, `stages = []` |
| `register_stage` | `E` is `Running`; plan matches `E`'s plan digest and the coordinator root | CAS `E` adding the stage. `P(s)` is created before; `F(s,t)` (fence 0, `E`'s deadline copied in) after |
| `begin_attempt` | `F` has no winner and is not closed; `now + skew < deadline`; `fence + 1` does not overflow | CAS `F`: `fence + 1`, new unique `grant_id`, lease |
| `accept` | the receipt and **every page and part** verify; `F` is at the receipt's fence, has no winner and is not closed; `now + skew < deadline` | CAS `F`: `winner` set (then frozen) |
| `seal_stage` | `E` is `Running`; every planned task's `F` has a winner; `now + skew < deadline` | create `O(s)` = seal of exactly those winners |
| `publish` | the seal verifies and equals the seal rebuilt from `P(s)` and the frozen winners; `now + skew < deadline` | CAS `E`: `Running` → `Published` |
| `cancel` | `E` is `Running` (or already `Cancelled`) | CAS `E` → `Cancelled { fenced: false }` decides the race. It then CASes every unwon `F` to `closed` and creates every missing `O(s)` as a closure tombstone, then CASes `E` to `fenced: true` and returns |
| `expire_deadline` | `now ≥ deadline`; `E` is `Running` (or already `DeadlineExceeded`) | same as `cancel`, with `DeadlineExceeded` |

`E` moves only `Running → {Published | Cancelled | DeadlineExceeded}`, exactly once. `F` moves `fence 0 → 1 → … → n`. It can freeze at `n + winner` or become `closed`, never both, and never moves after either. `O(s)` is written once, as a seal or as a tombstone.

A CAS whose outcome is unknown (a lost acknowledgement) is resolved by re-reading. A fence grant is ours only if the record holds our unique `grant_id`. If it holds another grant, the result is `CoordError::Unresolved` and never an assumed success. Other transitions write content that identifies the caller's intent exactly: the winner is the invocation, and the terminal state is the same state.

### Invariants

1. **At most one winner per task.** A winner is set only by a CAS on `F` from "no winner, not closed, at that fence", and is never changed.
2. **A winner's data is fully verified before it is frozen.** Before the accept CAS, the coordinator verifies five things with bounded reads:
   - the receipt;
   - the whole page chain;
   - every part: derived key under that exact attempt prefix, identity, size, SHA-256, and schema fingerprint via the `PartInspector`;
   - the exact totals and the plan's caps;
   - the task's fixed output partition.

   A supersession or close during verification makes the CAS fail.
3. **A seal is exactly the planned tasks' frozen winners.** It is built from `P(s)` and the `F` records. An existing seal is endorsed only if it equals that rebuilt seal byte for byte.
4. **Nothing becomes consumer-visible after `cancel` or `expire_deadline` returns.** By then, every unwon `F` is closed, so no accept can commit, and every `O(s)` is a seal or a tombstone, so no seal can commit. `E` is terminal, so no publish can commit. A commit whose clock check passed before the deadline but which stalled can still land, but only before the expiry that fences it returns.
5. **Only a verified seal is published.** Publish re-reads the seal by size and checksum, checks its plan digest and root against `E` and the coordinator, rebuilds it from the plan and the frozen winners, and commits only from `Running` before the deadline.
6. **GC never deletes anything that is, or can become, a winner, a seal or a record.**
   - It never lists `_control/`.
   - Within the data namespace it deletes only canonical attempt objects (receipt, manifest page, part at their exact derived keys) of planned tasks.
   - The task's `F` must have a validated identity, and the attempt must be a loser of a frozen winner, superseded (fence below `F`'s), or closed.
   - Deletion waits until `F`'s latest lease expiry plus an explicit clock-skew allowance.
   - Unknown, foreign (unplanned or nested-root) and still-winnable objects are preserved.
7. **Consumers see only sealed, verified data.** A part handle is bound to its sealed input (seal, root, partition). The cursor advances only after a read verifies, and structural errors are sticky. Output is provisional until the cursor returns `Ok(None)`, which is returned only after every receipt's totals have been verified.
8. **Bounded memory.** Every read is bounded in the store call before buffering. Each document type has a byte ceiling, and parts are bounded by their declared size and a read budget. At most one manifest page and one part are held at a time.

## Store

```rust
pub trait CommitStore: MaybeSendSync {
    fn put_if_absent(&self, key, bytes) -> StoreFuture<PutIfAbsent>;          // Created | AlreadyExists(etag)
    fn get(&self, key) -> StoreFuture<Option<StoredObject>>;                   // bytes + etag
    fn put_if_match(&self, key, bytes, &etag) -> StoreFuture<PutIfMatch>;      // Updated(new_etag) | PreconditionFailed
    fn delete(&self, key) -> StoreFuture<()>;                                  // idempotent
    fn list(&self, prefix) -> StoreFuture<Vec<ListedObject>>;                  // garbage collection ONLY
}
```

`StoreError` is `Ambiguous` (timeout or lost acknowledgement: the write may have happened), `Unsupported` (the backend cannot do this conditional write: fail closed) or `Failed`. `StoreFuture` is `BoxFuture` on native and `LocalBoxFuture` on wasm32, as for the scan leaf's `RangeReader`.

Implementations:

- `MemoryCommitStore`: linearizable, a fresh ETag per write, modification times from the injected clock.
- `FaultyStore<S>`: wraps **any** store and injects `FailBefore` (nothing happened), `FailAfter` (the write happened, the acknowledgement is lost) and `Delay(n)` (yield points), by rule or by a seeded injector. It records every operation.
- `native::ObjectStoreCommitStore` (feature `native`): any `object_store` backend. It maps `put_if_absent` to `PutMode::Create` and `put_if_match` to `PutMode::Update(UpdateVersion { e_tag })`, and object keys to `Path::parse(key)` (the leaf's `ObjectStoreRangeReader` mapping).
- The local R2 bridge (`examples/r2_parity.rs`, test-only): an HTTP store over a `wrangler dev --local` Worker.

### Conditional-write support

| Backend | `put_if_absent` | `put_if_match` | Evidence |
|---|---|---|---|
| `MemoryCommitStore` | yes | yes | probe + full suite + property test |
| `object_store` `InMemory` | yes | yes | probe + full suite (`tests/native.rs`) |
| `object_store` `LocalFileSystem` | yes (staged file + hard link) | **no**: `NotImplemented` → `StoreError::Unsupported`; the coordinator fails closed | probe + writer scenarios pass; 9 coordinator scenarios skipped with that reason |
| `object_store` `AmazonS3`, AWS S3 (`S3ConditionalPut::ETagMatch`, the default) | `If-None-Match: *` | `If-Match` | object_store source only; **not run here** |
| `object_store` `AmazonS3` → R2 S3 API (`AWS_ENDPOINT`, `AWS_REGION=auto`) | `If-None-Match: *` (R2 answers 412; object_store maps it to `AlreadyExists`) | `If-Match` | object_store source and Cloudflare docs; **not run here** |
| `AmazonS3` with conditional put disabled | `Unsupported` | `Unsupported` | object_store source |
| Local R2 binding (`wrangler dev --local`, Wrangler 4.169.1) | `onlyIf: { etagDoesNotMatch: "*" }` and `onlyIf: Headers { If-None-Match: * }` both honoured | `onlyIf: { etagMatches }` (bare ETag; a quoted one is refused with an error) and `Headers { If-Match: "etag" }` both honoured | `scripts/r2-conditional-parity.sh`: probe + full suite over both spellings |
| Hosted R2 (binding or S3 API) | **unverified** | **unverified** | later gate (needs an account; ambiguous-write behaviour too) |

Run `probe::probe(store, prefix, racers)` before trusting a backend. It checks create-only, the returned ETag, `If-Match` with a wrong, current, stale or missing object, the concurrent create and CAS races (exactly one winner), listing and deletion. It reports each check as honoured, violated or unsupported. A store that silently ignored a precondition would break exactly-once without an error.

## Protocol

```text
 coordinator                       store (one output root)                      executors
 ───────────                       ───────────────────────                      ─────────
 start_execution ──create──▶ <exec>/_execution.json   {Running}
 register_stage  ──create──▶ <exec>/<stage>/<task>/_fence.json  {fence 0} (per planned task)
                 ──create──▶ <exec>/<stage>/_stage.json         (plan: tasks, schema, partitioning)
 begin_attempt   ──CAS─────▶ _fence.json {fence f, lease}  ──── grant f ───────▶ dispatch (inv-1, inv-2 on resend)
                                                                     each invocation, create-only:
                             <task>/<f>/<inv>/<partition>/<seq>.<ext>   ◀── parts
                             <task>/<f>/<inv>/_manifest/<page>.json     ◀── pages (each links the previous)
                             <task>/<f>/<inv>/_receipt.json             ◀── receipt (commit point)
 accept(id, receipt ref)  ◀───────────────────── ObjectsWritten { receipt } ── result (no rows)
                 verify receipt (key, size, sha256, identity, plan), execution Running
                 ──CAS─────▶ _fence.json {fence f, winner = inv}  (only at fence f, only if no winner)
 seal_stage      ──create──▶ <exec>/<stage>/_seal.json  (one winner per planned task, totals)
 publish / cancel / expire_deadline
                 ──CAS─────▶ _execution.json {Published | Cancelled | DeadlineExceeded}
 consumers: SealedInputRefV3 ─▶ seal ─▶ receipts ─▶ pages ─▶ parts (every step size+sha256+identity checked)
```

Task fence record:

```text
 fence 0 ──begin──▶ fence 1 ──begin──▶ fence 2 ──accept(inv @ 2)──▶ fence 2 + winner (frozen)
   attempts at a fence < current: StaleFence      begin after a winner: TaskAlreadyAccepted
   fence > current: FutureFence                   accept of another invocation: NotWinner
                                                  accept of the winner again: idempotent
```

Execution record (exactly one terminal state, only from `Running`):

```text
            ┌── publish(seal) [now < deadline] ──▶ Published { stage, seal }
 Running ───┼── cancel(reason) ─────────────────▶ Cancelled { reason }
            └── expire_deadline / publish [now ≥ deadline] ──▶ DeadlineExceeded
 terminal: begin_attempt, accept and seal_stage refuse (ExecutionTerminal); a late upload is never visible
```

### Writer (`AttemptWriter`)

`AttemptWriter::new(store, &task, &authorized_root, options)` refuses a sink root outside `authorized_root`. `write_part(partition, values, rows, bytes)` checks the partition against the sink partitioning and enforces `max_parts` and `max_bytes` before writing anything. Then it creates `…/<partition>/<sequence>.<ext>` and buffers the entry; every `page_entries` entries (at most 1,024) it creates the next manifest page. `finish()` creates the last page and then the receipt. The receipt holds the identity, output kind, schema fingerprint, partitioning, totals, and a reference (key, size, SHA-256) to the last page. It returns `CompletionReceiptRefV3`, which `task_result` wraps as a bounded `TaskResultV3`. Any error poisons the writer. `max_open_partitions` bounds the format encoders that buffer rows per partition (the sinks in later pull requests); this writer receives finished parts and buffers only the current manifest page.

An ambiguous create is retried as a create. `AlreadyExists` is read back and compared byte for byte. Identical bytes mean the write is acknowledged: a lost ACK, or a duplicate writer with the same invocation and output. Different bytes are `WriteError::Conflict` for a part or page and `ReceiptConflict` for a receipt. An existing object is never replaced.

### Coordinator (`Coordinator`)

It holds no state of its own, so a restarted or second instance continues from the store alone. Immutable records are created idempotently: an identical existing record is accepted and a different one is `Conflict`. CAS records go through one read → decide → `put_if_match` loop. It remembers its last ambiguous write so it can recognise that write when it has landed. For example, `begin_attempt` after a lost ACK returns the fence it wrote and does not bump again. The loop is bounded by `cas_rounds`.

- `begin_attempt` grants `fence + 1` and a lease (`now + lease_ms`). It is refused once the task has a winner or the execution is terminal.
- `accept(identity, receipt_ref)` checks five things: the receipt is at its derived key; the stored bytes match the reported size and SHA-256; the receipt's identity, plan digest, output, schema fingerprint and partitioning match the stage plan; its totals match the report; and the task is planned and the execution is running. Then the fence-record CAS sets the winner, only at the current fence and only if there is none. A second identical accept returns `newly_accepted: false`.
- `seal_stage` needs a winner for **every** planned task, including tasks that wrote no parts. Otherwise it fails with `StageIncomplete { missing, examples }`. It creates the seal once; later calls return the same reference.
- `publish` verifies the seal (key, size, SHA-256, identity). `publish`, `cancel` and `expire_deadline` all CAS the one execution record from `Running`. A call succeeds only if the record ends in its own state; otherwise it is `ExecutionTerminal(state)`. `publish` after the deadline records `DeadlineExceeded` instead.

### Consumer (`SealedInput`)

`SealedInput::open(store, &input_ref, execution_id, plan_digest, &authorized_root)` checks the input root is authorized. It reads the seal and verifies its size and SHA-256 against the reference. It then checks the seal's execution, plan digest, stage, output root and schema fingerprint, and the input partition against the partitioning. `parts()` walks winners in plan order. For each winner it verifies the receipt against the sealed winner (size, SHA-256, identity, derived key, output, schema, partitioning, totals). It then walks the receipt's pages from last to first, holding one page at a time. It checks each page's size, SHA-256, identity, derived entry keys, codec and partitions. It checks that sequences are dense and that pages add up to the receipt's totals. `read_part` verifies a part's size, SHA-256 and the schema fingerprint its bytes declare, through a `PartInspector`; format inspectors come with the sinks in later pull requests. Every failure is a typed `ConsumeError` (`Missing`, `SizeMismatch`, `ChecksumMismatch`, `IdentityMismatch`, `SchemaMismatch`, `ManifestInconsistent`, …), never an empty or partial result.

### Garbage collection (`sweep_stage`)

GC lists one stage prefix. It deletes an attempt's objects only when the attempt can **never** be accepted and the object is older than `lease_ms + grace_ms`:

- a loser of a frozen winner;
- an attempt at a fence below the current one;
- an attempt of a task absent from the immutable stage plan.

It never deletes the winner's objects, the seal, the plan or a task record. It keeps attempts at a task's current fence while there is no winner, since they may still win; they become collectable once a later fence or a winner supersedes them. It also keeps fences never granted, unknown objects, and everything in a stage without a plan. `dry_run` reports without deleting. Expiring whole executions (scratch beyond the maximum recovery time) is a later policy.

## Tests

`cargo test -p axon-object-commit` (the self dev-dependency enables `native` and `conformance`):

- `tests/memory.rs` runs the conformance suite (`src/conformance.rs`, 11 scenarios) on the memory store three ways: plainly, with yields between store operations, and on a multi-thread Tokio runtime. It also checks the probe, fault rules and ETag/listing semantics.
  - `writer_create_only_lost_acks_and_duplicates`: lost ACKs and failed requests on parts, pages and the receipt; exactly the expected objects exist; an identical duplicate converges; a different duplicate conflicts and never overwrites.
  - `writer_limits_and_authorization`: empty parts, partitions out of range, `max_parts`, `max_bytes`, an unauthorized root, `page_entries`.
  - `happy_path_paged_and_empty_tasks`: a three-page manifest, a single part and an empty task; seal, read, publish; idempotent re-seal and re-publish.
  - `concurrent_resends_exactly_once`: two invocations of one attempt write and accept concurrently; exactly one wins and only its parts are visible.
  - `dropped_acks_everywhere`: lost ACKs on parts, pages, the receipt, both fence CASes, the seal and publication (10 faults). The fence is bumped once and every object exists once.
  - `stale_and_future_fences_rejected`: covers stale fences before and after the winner, a fence never granted, and an unplanned task.
  - `coordinator_restart_from_store_only`: a coordinator crashes after its accept CAS landed. Fresh instances re-accept idempotently, refuse a conflicting restart, then seal and publish.
  - `cancel_publish_deadline_races`: publish vs cancel; cancel vs expiry vs publish after the deadline; two publishers vs cancel. Exactly one kind wins. Late accept, seal and begin are refused.
  - `corrupt_and_mismatched_inputs_rejected`: covers a seal with the wrong checksum, size, schema, plan or root, and a partition out of range. It tampers with the receipt and a page, flips, truncates and deletes a part, and writes a part declaring another schema. It also checks that the coordinator refuses a mismatched receipt checksum, totals or schema, and a missing receipt.
  - `empty_stages_seal_incomplete_stages_do_not`
  - `gc_never_deletes_winners`: covers losers, superseded fences, orphans, young objects, a dry run, a running attempt that later wins, and a stage without a plan.
- `tests/property.rs` covers 400 seeded random interleavings. Each has 1–3 tasks × 1–3 attempts × 1–3 concurrent invocations, duplicate deliveries, a racing publisher and a cancel or deadline terminator, with random lost ACKs and failed requests (~900 faults). Every store operation is a yield point and a seeded scheduler picks the next actor. After each run it checks five invariants against the store alone, then again after GC:
  - one winner per task, equal to every accept that succeeded;
  - each winner finished writing at the record's fence;
  - at most one terminal kind succeeded, and it is the final state;
  - publication implies a seal;
  - the seal names every planned task's winner and reads back as exactly the winners' parts.
- `tests/native.rs` runs `object_store` `InMemory` (probe + full suite) and `LocalFileSystem` (create-only honoured, every `If-Match` check `Unsupported`, writer scenarios pass, coordinator scenarios skipped with the reason).
- `tests/wasm_guard.rs`: no `std::time`, `SystemTime`, `Instant::now` or Tokio outside the `native` feature. `cargo check -p axon-object-commit --target wasm32-unknown-unknown` builds the core.

### Local R2 parity

```sh
(cd crates/scan-leaf-worker && npm ci)
crates/object-commit/scripts/r2-conditional-parity.sh
```

The script starts `wrangler dev --local` (Miniflare, no account, no deployment) with the test-only bridge `scripts/r2-probe-worker.js`. The bridge exposes the R2 binding's `put` with `onlyIf`, plus `get`, `delete` and `list`, on loopback behind a per-run secret. The script then runs `examples/r2_parity.rs`, which probes both `onlyIf` spellings and runs the full suite over every spelling that passes. Result with Wrangler 4.169.1: both spellings honour create-only, `If-Match`, and the create and CAS races, and the suite passes 11/11 over each. Hosted R2 is a later gate: the S3 API and binding conditional writes, and behaviour under ambiguous (timed-out) writes.
