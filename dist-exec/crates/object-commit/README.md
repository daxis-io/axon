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
| `seal_stage` | every planned task's `F` has a winner; `now + skew < deadline`; `E` is `Running` (checked before the create; a closure tombstone at `O(s)` is what excludes a late seal) | create `O(s)` = seal of exactly those winners |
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
    fn put_if_absent(&self, key, bytes) -> StoreFuture<PutIfAbsent>;              // Created | AlreadyExists(etag)
    fn get(&self, key, max_bytes) -> StoreFuture<Option<StoredObject>>;           // bytes + etag; TooLarge over max_bytes
    fn put_if_match(&self, key, bytes, &etag) -> StoreFuture<PutIfMatch>;         // Updated(new_etag) | PreconditionFailed
    fn delete(&self, key) -> StoreFuture<()>;                                     // idempotent
    fn list(&self, prefix) -> StoreFuture<Vec<ListedObject>>;                     // garbage collection ONLY
}
```

`StoreError` is one of four kinds:

- `Ambiguous`: a timeout or lost acknowledgement; the write may have happened.
- `Unsupported`: the backend cannot do this conditional write, so the protocol fails closed.
- `TooLarge`: the object exceeds the read limit. This is decided in the store call, from metadata or by reading at most the limit, so nothing larger is buffered.
- `Failed`: any other failure.

`StoreFuture` is `BoxFuture` on native and `LocalBoxFuture` on wasm32, as for the scan leaf's `RangeReader`.

Implementations:

- `MemoryCommitStore`: linearizable, a fresh ETag per write, modification times from the injected clock.
- `FaultyStore<S>`: wraps **any** store and injects `FailBefore` (nothing happened), `FailAfter` (the write happened but its acknowledgement was lost) and `Delay(n)` (yield points), by rule or by a seeded injector.
- `native::ObjectStoreCommitStore` (feature `native`): any `object_store` backend. It maps the operations to `PutMode::Create` and `PutMode::Update(UpdateVersion { e_tag })`. Its `get` checks the response's metadata size before reading the body.
- The local R2 bridge (`examples/r2_parity.rs`, test-only): an HTTP store over a `wrangler dev --local` Worker. The Worker checks the object's size with `head` before streaming the body.

### Conditional-write support

| Backend | `put_if_absent` | `put_if_match` | Evidence |
|---|---|---|---|
| `MemoryCommitStore` | yes | yes | probe, full suite, barrier tests, property test |
| `object_store` `InMemory` | yes | yes | probe and full suite (`tests/native.rs`) |
| `object_store` `LocalFileSystem` | yes (staged file + hard link) | **no**: `NotImplemented` → `StoreError::Unsupported`, so the coordinator fails closed | probe; writer scenarios pass, 9 coordinator scenarios skipped with that reason |
| `object_store` `AmazonS3`, AWS S3 (`S3ConditionalPut::ETagMatch`, the default) | `If-None-Match: *` | `If-Match` | object_store source only; **not run here** |
| `object_store` `AmazonS3` → R2 S3 API (`AWS_ENDPOINT`, `AWS_REGION=auto`) | `If-None-Match: *` (R2 answers 412, which object_store maps to `AlreadyExists`) | `If-Match` | object_store source and Cloudflare docs; **not run here** |
| `AmazonS3` with conditional put disabled | `Unsupported` | `Unsupported` | object_store source |
| Local R2 binding (`wrangler dev --local`, Wrangler 4.169.1) | both `onlyIf: { etagDoesNotMatch: "*" }` and `Headers { If-None-Match: * }` honoured | both `onlyIf: { etagMatches }` (bare ETag; a quoted one is refused) and `Headers { If-Match: "etag" }` honoured | `scripts/r2-conditional-parity.sh`: probe plus full suite over both spellings, strict |
| Hosted R2 (binding or S3 API) | **unverified** | **unverified** | later gate (needs an account, including ambiguous-write behaviour) |

Run `probe::probe(store, prefix, racers)` before trusting a backend. It checks:

- create-only;
- the returned ETag;
- `If-Match` with a wrong, current, stale or missing object;
- the concurrent create and CAS races (exactly one winner);
- bounded reads;
- listing and deletion.

## Protocol

```text
 coordinator                       store (one output root)                                executors
 ───────────                       ───────────────────────                                ─────────
 start_execution ─create──▶ _control/<exec>/_execution.json   {Running, stages []}
 register_stage  ─create──▶ _control/<exec>/<stage>/_stage.json  (tasks + assignments, schema, caps)
                 ─CAS─────▶ _execution.json  {stages += stage}                     ◀── the registration point
                 ─create──▶ _control/<exec>/<stage>/<task>/_fence.json  {fence 0, deadline}
 begin_attempt   ─CAS─────▶ _fence.json {fence f, grant_id, lease} ──grant f──▶ dispatch (inv-1, inv-2 on resend)
                                                                            each invocation, create-only:
                            <exec>/<stage>/<task>/<f>/<inv>/<partition>/<seq>.<ext>  ◀── parts
                            <exec>/<stage>/<task>/<f>/<inv>/_manifest/<page>.json   ◀── pages (each links the previous)
                            <exec>/<stage>/<task>/<f>/<inv>/_receipt.json           ◀── receipt (commit point)
 accept(id, receipt ref) ◀──────────────────────── ObjectsWritten { receipt } ─────── result (no rows)
                 verify receipt, every page and every part (bounded reads)
                 ─CAS─────▶ _fence.json {winner}   (current fence, no winner, open, before deadline)
 seal_stage      ─create──▶ _control/<exec>/<stage>/_seal.json  (exactly the planned tasks' frozen winners)
 publish         ─CAS─────▶ _execution.json  Running → Published  (verified seal, before deadline)
 cancel/expire   ─CAS─────▶ _execution.json  Running → Cancelled|DeadlineExceeded {fenced: false}
                 ─CAS─────▶ every unwon _fence.json {closed};  ─create──▶ every missing _seal.json = closure
                 ─CAS─────▶ _execution.json {fenced: true}  → return
 consumers: SealedInputRefV3 ─▶ seal ─▶ receipts ─▶ pages ─▶ parts (every step: bounded, size + sha256 + identity)
```

### Writer (`AttemptWriter`)

`AttemptWriter::new(store, &task, &authorized_root, options)` refuses a sink root outside `authorized_root`. It binds a `RunPartition` task's `output_partition`; `AttemptWriter::for_sink(..)?.assigned(p)` does the same explicitly. `write_part(partition, values, rows, bytes)` checks the following before writing anything:

- the partition against the sink partitioning and the assignment (`OutsideAssignment`);
- the partition values' size bound;
- `max_parts` and `max_bytes`.

It then creates `…/<partition>/<sequence>.<ext>` and buffers the entry. Every `page_entries` entries (at most 1,024) it creates the next manifest page. `finish()` creates the last page, then the receipt (identity, output kind, schema fingerprint, partitioning, output partition, totals, and a reference to the last page). It returns `CompletionReceiptRefV3`, which `task_result` wraps as a bounded `TaskResultV3`. Every document is checked against its byte ceiling before it is created. Any error poisons the writer. `max_open_partitions` bounds the format encoders that buffer rows per partition (the sinks in later pull requests); this writer receives finished parts and buffers only the current manifest page.

An ambiguous create is retried as a create. `AlreadyExists` is read back, within the document's ceiling, and compared byte for byte:

- identical bytes acknowledge the write (a lost ACK, or a duplicate writer with the same invocation and output);
- different bytes are `WriteError::Conflict` for a part or page, and `ReceiptConflict` for a receipt.

An existing object is never replaced.

### Coordinator (`Coordinator`)

`Coordinator::new(store, root, clock, inspector, options)` holds no state of its own. A restarted or second instance continues from the store alone. `CoordinatorOptions` sets:

- `lease_ms`;
- `cas_rounds` and `retries`;
- `instance_id`, which must be unique among live coordinators;
- `clock_skew_ms`, the fail-closed margin at every deadline check;
- `max_part_bytes`, the per-part read budget during acceptance.

Immutable records are created idempotently: an identical existing record is accepted and a different one is `Conflict`. CAS records go through one read → decide → `put_if_match` loop. When a write's outcome is unknown, the loop knows whether the record still has the ETag that write was conditioned on.

- `begin_attempt` writes `fence + 1`, checked, so `u64::MAX` is `FenceExhausted`, never a wrap. It also writes a unique `grant_id` and a lease. After an ambiguous write it claims the grant only if its exact `grant_id` landed. It retries if the record is unchanged, and otherwise returns `Unresolved`. It is refused for won or closed tasks, unregistered stages, terminal executions and past the deadline.
- `accept` checks the five invariant 2 conditions (receipt, page chain, every part, totals and caps, assignment), then commits by CAS on the fence record. Rejections are `CoordError::Rejected(VerifyError)`. Admission (winner, closed, fence) is checked before the costly verification and again at the commit. Accepting the existing winner again returns `newly_accepted: false`.
- `seal_stage` needs a winner for every planned task, including empty ones; otherwise it returns `StageIncomplete { missing, examples }`. An existing outcome is endorsed only if it equals the seal rebuilt from the plan and the frozen winners. A different seal is `SealMismatch`; a closure tombstone is `StageClosed`.
- `publish` verifies the seal reference (size, SHA-256), rebuilds the expected seal (plan digest and root checked against the execution and the coordinator) and commits from `Running` before the deadline. Re-publishing the same seal is idempotent.
- `cancel` and `expire_deadline` decide by CAS on the execution record, fence every registered stage, and return only once the record says `fenced: true`. Repeating either completes an interrupted close. `expire_deadline` before the deadline is `DeadlineNotReached`.

### Consumer (`SealedInput`)

`SealedInput::open(store, &input_ref, execution_id, plan_digest, &authorized_root)` checks that the input root is authorized. `open_with` additionally takes `ConsumerOptions { max_part_bytes, retries }`. It reads the seal within its ceiling and verifies size and SHA-256 against the reference. It then checks the seal's execution, plan digest, stage, output root and schema fingerprint, and the input partition against the partitioning.

`parts()` walks winners in plan order. For each winner it verifies the receipt against the sealed winner, then walks its pages from last to first, one page in memory at a time. It checks each page's size and SHA-256, identity, derived entry keys, codec, partitions and assignment. It also checks that sequences are dense and that checked totals add up.

The cursor commits progress only after a step verifies, so it is cancellation-safe. Structural errors are sticky. `Ok(None)` means every receipt verified; output read before that is provisional.

`read_part` refuses a `VerifiedPart` bound to another input, seal or partition (`ForeignPart`). It reads within the part budget, then checks size, SHA-256 and the schema fingerprint the bytes declare, through a `PartInspector`; format inspectors come with the sinks in later pull requests. Every failure is a typed `VerifyError` (alias `ConsumeError`).

### Garbage collection (`sweep_stage`)

`sweep_stage(store, root, clock, execution, stage, GcOptions { max_clock_skew_ms, dry_run })` refuses (`NotOwned`) unless the execution record registers the stage and the stage plan names this execution, plan digest and root.

It lists only the stage's data prefix. It deletes only canonical attempt objects of planned tasks whose fence record validates (receipt, page or part at exactly its derived key). The attempt must be a loser of a frozen winner, superseded, or closed. Deletion waits until `now ≥ max_lease_expires_at_ms + max_clock_skew_ms`, a durable cutoff from the record.

It preserves, and reports as `foreign`, unplanned tasks, nested roots, unknown tails and missing or foreign records. It keeps current-fence attempts of open, unwon tasks as `pending`. `dry_run` reports without deleting. Expiring whole executions is a later policy.

## Tests

`cargo test -p axon-object-commit` (the self dev-dependency enables `native` and `conformance`):

- `tests/memory.rs` runs the conformance suite (`src/conformance.rs`, 11 scenarios) on the memory store three ways: plainly, with yields between store operations, and on a multi-thread Tokio runtime. It also checks the probe, fault rules, ETags, listing and bounded reads. The scenarios:
  - writer create-only, lost ACKs and duplicates;
  - writer limits, authorization and output-partition assignment;
  - happy path with paged and empty tasks;
  - concurrent resends;
  - dropped ACKs everywhere;
  - stale and future fences;
  - coordinator restart;
  - cancel, publish and deadline races;
  - corrupt and mismatched inputs: tampered receipt and page; flipped, truncated, grown and missing parts. A wrong-schema part is rejected **at acceptance**, and still caught by a consumer when acceptance is bypassed;
  - empty and incomplete stages;
  - GC never deletes winners.
- `tests/races.rs` holds deterministic barrier tests for the races found in review of `ec254cc`. Each pauses one store call, runs the competitor to completion, then releases it. Every one of them failed on `ec254cc`. They cover:
  - accept vs cancel, seal vs cancel;
  - publish and accept vs the deadline;
  - same-tick fence grants, an ambiguous grant claimed once, fence exhaustion;
  - a nested root under GC;
  - a foreign part handle, sticky cursor errors, a dropped `next()`;
  - full verification before freezing (wrong schema, corrupt part, missing page, missing part);
  - assignment and caps bound at acceptance, a `RunPartition` writer's assignment;
  - recovered seals bound to the winners;
  - bounded reads;
  - `job:1`-style identifiers end to end.
- `tests/property.rs` runs 400 seeded random interleavings. Each has 1–3 tasks × 1–3 attempts × 1–3 concurrent invocations, duplicate deliveries, a superseder granting newer fences mid-flight, a garbage collector sweeping mid-flight with every lease expired, a racing publisher, and a cancel or deadline terminator. Random lost ACKs and failed requests are injected (~2,200 faults). A recorder logs every write in commit order. After each run the invariants are checked:
  - one winner per task, equal to every successful accept;
  - each winner finished writing;
  - at most one terminal kind, and it is the final state;
  - no winner, seal or publication committed after closing fenced;
  - GC never deleted a winner's object;
  - the seal names every planned task's winner and reads back as exactly the winners' (partition, task, sequence, payload);
  - all of the above again after a final GC.
- `tests/native.rs` runs `object_store` `InMemory` (probe and full suite) and `LocalFileSystem` (create-only honoured, every `If-Match` check `Unsupported`, writer scenarios pass, coordinator scenarios skipped with the reason).
- `tests/wasm_guard.rs` checks there is no `std::time`, `SystemTime`, `Instant::now` or Tokio outside the `native` feature. `cargo check -p axon-object-commit --target wasm32-unknown-unknown` builds the core.

### Local R2 parity

```sh
(cd crates/scan-leaf-worker && npm ci)
crates/object-commit/scripts/r2-conditional-parity.sh            # strict
crates/object-commit/scripts/r2-conditional-parity.sh --allow-skips
```

The script starts `wrangler dev --local` (Miniflare, no account, no deployment) with the test-only bridge `scripts/r2-probe-worker.js`. The bridge exposes the R2 binding's `put` with `onlyIf`, a size-checked `get`, `delete` and `list` on loopback behind a per-run secret. It then runs `examples/r2_parity.rs`, which probes both `onlyIf` spellings and runs the full suite over every spelling that passes.

By default the run **fails** (non-zero exit) if any spelling lacks full support or any scenario is skipped. With Wrangler 4.169.1, both spellings honour create-only, `If-Match`, both races and bounded reads, and the suite passes 11/11 over each.

Hosted R2 is a later gate: the S3 API and binding conditional writes, and behaviour under ambiguous (timed-out) writes.
