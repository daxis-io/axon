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

### Transitions

`start_execution`, `register_stage`, `register_stage_pair`, `begin_attempt`, `accept`, `seal_stage`, `publish` and the **terminal decision** each commit in exactly one store operation: their linearization point. Closing (`cancel`, `expire_deadline`) is not a single linearization point. It is **two-phase**, an atomic decision followed by fencing; see [Closing](#closing-two-phase).

| Transition | Precondition (re-checked at the commit) | Commit |
|---|---|---|
| `start_execution` | none | create `E` = `Running`, `stages = []` |
| `register_stage` | `E` is `Running`; plan matches `E`'s plan digest and the coordinator root | CAS `E` adding the stage. `P(s)` is created before; `F(s,t)` (fence 0, `E`'s deadline copied in) after |
| `register_stage_pair` | Same identity and digest, distinct stages, both plans valid, enough stage capacity | Persist both immutable plans in order. One CAS on `E` appends missing stages in argument order. Initialize up to two task fences at a time and recheck `E` before dispatch. |
| `begin_attempt` | `E` is `Running` (checked before); `F` has no winner and is not closed; `now + skew < deadline`; `fence + 1` does not overflow | CAS `F`: `fence + 1`, new unique `grant_id`, lease |
| `accept` | `E` is `Running` (checked before); the receipt and **every page and part** verify; `F` is at the receipt's fence, has no winner and is not closed; `now + skew < deadline` | CAS `F`: `winner` set (then frozen) |
| `seal_stage` | every planned task's `F` has a winner; `now + skew < deadline`; `E` is `Running` (checked before the create; a closure tombstone at `O(s)` is what excludes a late seal) | create `O(s)` = seal of exactly those winners |
| `publish` | the seal verifies and equals the seal rebuilt from `P(s)` and the frozen winners; `now + skew < deadline` | CAS `E`: `Running` → `Published` |
| `cancel`, phase 1 (decision) | `E` is `Running` (or already `Cancelled`) | CAS `E` → `Cancelled { fenced: false }`: the execution is **closing** |
| `cancel`, phase 2 (fencing) | `E` is `Cancelled` | CAS every unwon `F` to `closed`; create every undecided `O(s)` as a closure tombstone; CAS `E` to `fenced: true` (**closed**); return |
| `expire_deadline` | `now ≥ deadline`; `E` is `Running` (or already `DeadlineExceeded`) | the same two phases with `DeadlineExceeded` |

`E` moves only `Running → {Published | Cancelled | DeadlineExceeded}`, exactly once, then from `fenced: false` to `fenced: true`. `F` moves `fence 0 → 1 → … → n`. It can freeze at `n + winner` or become `closed`, never both, and never moves after either. `O(s)` is written once, as a seal or as a tombstone.

A CAS whose outcome is unknown (a lost acknowledgement) is resolved by re-reading. A call stays "ambiguous" for its whole duration, even after a retry fails its precondition, because the earlier write may land late. On **every** re-read, a fence grant is claimed only if the record holds this call's unique `grant_id` (`<instance_id>:<ms>:<sequence>`). If the record changed to another grant, the result is `CoordError::Unresolved`, never an assumed success, and one call never spends two fences. `instance_id` is required and must be unique per coordinator process incarnation; `native::random_instance_id()` draws 16 bytes from the OS random number generator. Other transitions write content that identifies the caller's intent exactly: the winner is the invocation, and the terminal state is the same state.

### Closing (two-phase)

The tech-lead decision is to use an explicit two-phase contract rather than one global atomic authority:

1. **The terminal decision is atomic.** Publish, cancel and deadline expiry race on one CAS of `E` from `Running`, and exactly one wins. Publication is decided by its own CAS; it has no second phase.
2. **While closing** (`Cancelled`/`DeadlineExceeded` with `fenced: false`, observable via `ExecutionStateV3::is_closing`):
   - An accept or seal that **passed its checks before the decision** may still land, but it can never lead to publication: `publish` commits only from `Running`. "Passed its checks" is precise. An accept re-reads `E` after verifying the receipt, pages and parts, immediately before its winner CAS. A seal re-reads `E` after rebuilding the complete seal, immediately before its create. Only a call that still sees `Running` there may race the per-key fence. A call that sees closing at either read became eligible only after the decision and takes the settled outcome. The closure is handled **before** the deadline check, which applies only on the `Running` path. So a cancel decided before the deadline still settles the stage as `StageClosed(Cancelled)` even if the clock passes the deadline while the seal is being rebuilt. So a seal whose last winner landed after the decision is never created.
   - Every **later** call returns the decided outcome and helps close, never `ExecutionTerminal` now followed by a success later for the same task or stage. A request delivered during closing is classified only on the **settled** record: the task is closed first if still open. It never gets a fence verdict such as `StaleFence`, so an identical request always gets the same answer.
     - `accept` returns:
       - the existing winner (`newly_accepted: false`) if this invocation already won;
       - `NotWinner` if another invocation won;
       - `TaskClosed(closure)` after closing an open task.
     - `seal_stage` returns the stage's outcome: `Ok(seal)` if a seal landed, else it creates the closure tombstone and returns `StageClosed(closure)`.
   - `begin_attempt` and `publish` return `ExecutionTerminal`.
3. **Once close returns `Ok`** (`fenced: true`, observable via `is_closed`), no accept, seal or publish commits.
4. **Only a `Published` execution's seal is externally visible output.** Consumers and downstream stages must treat any stage of a non-`Running` execution as non-authoritative, even if it was sealed while closing. External results must be read through the execution record's `Published { stage_id, seal }`, the exact stage and seal reference. `SealedInput::open_published(store, root, execution, plan, schema, partition, authorized)` enforces this and returns `VerifyError::NotPublished` otherwise. `open_published_with` does the same with `ConsumerOptions`, for example a larger part budget.

The same "decided outcome" rule applies after publication. An open task or undecided stage of a `Published` execution is decided as closed (`ClosureV3::ExecutionPublished`) when an accept or seal reaches it. A repeated or interrupted `cancel`/`expire_deadline` resumes fencing from the record. A stage is registered only after every key it can ever need has been derived and validated: records, outcome, and the longest attempt keys of any valid invocation. So a registered stage is always closable.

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
4. **Closing is two-phase, and nothing commits after it returns.** Once `cancel` or `expire_deadline` returns `Ok`, every unwon `F` is closed, so no accept can commit, and every `O(s)` is a seal or a tombstone, so no seal can commit. `E` is terminal, so no publish can commit. Between the decision and that return, an in-flight accept or seal may land, but nothing can be published, and later calls see one decided outcome per task and stage. A commit whose clock check passed before the deadline but which stalled can land late, but never after the close that fences it returns.
5. **Only a verified seal is published.** Publish re-reads the seal by size and checksum, checks its plan digest and root against `E` and the coordinator, and compares its bytes with the canonical bytes of the seal rebuilt from the plan and the frozen winners. This is the same comparison `seal_stage` makes. It commits only from `Running` before the deadline.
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

### Private COUNT store client (`count_store`, feature `native`)

An opt-in, typed `CommitStore` client for the scoped COUNT store Worker (#238, `count-store.js`; interop-tested against 7b52940, `count-store.js` sha256 `6fa7c4ca...8cc`). It is a **component seam with no production caller**: not an S3 client, no SigV4, no credentials, no bucket/profile/endpoint choice, no retries, no redirects or proxy discovery. A `CountStoreTransport` carries typed requests to one fixed loopback forwarder (`LoopbackEndpoint`: IP-literal loopback, `POST /v1/count-store` only) that pins role, root, execution and buckets server side. The wire is JSON with hex bodies (`CountRequest::to_wire`, `CountReply::from_wire`: strict, bounded to `MAX_REPLY_BYTES`).

Outcomes are translated, never synthesized (see the module docs for the full table): `created`/`duplicate`/`conflict`/`swapped`/`stale` map to the trait's variants; `stopped`, `stop_unknown` and `rejected` are `Failed` (the Worker wrote nothing); `unknown`, a lost or timed-out call and an impossible reply to a write are `Ambiguous`; a refused connection is `Failed`. Writes are attempted once.

The coordinator can probe the legacy marker, read/create/CAS the owner slot, and read/create/remove the exact generation marker. Neither the #238 nor the #247 Worker policy grants the executor these areas. The front door uses the legacy key only for the pre-upgrade conflict probe in [`mark_running`](src/ops.rs#L189) and uses [`unmark_running`](src/ops.rs#L258) for generation-specific release. #238's legacy create/remove RPCs remain covered directly in its interop fixture.

The front door derives the marker URI from its configured output URI and the same execution ID used in the key. For example, `s3://exchange/axon/` and `q` yield `s3://exchange/axon/x/q/`. The client checks the payload's execution ID, owner token and decoded `<root>x/<execution>/` prefix before the marker create. The binding supplies a prefix and execution ID. The trusted front door configuration supplies the URI scheme and bucket. The [STOP fence](src/ops.rs#L321) also checks the payload identities and full authorized-root containment before using the URI to load or close the execution record.

An unconfirmed slot create with absent readback returns a conflict. An unconfirmed marker create with absent or different readback leaves the confirmed slot held and returns an ambiguous result. An ambiguous remove never proceeds to the slot release CAS. On a separate, authorized release attempt, a `removed` acknowledgement can precede the slot CAS. `absent` is a read reply and is invalid for `remove`. Safe reconciliation requires coordinator authority to establish that an earlier marker create cannot still settle before releasing its slot. #247 leaves reads enabled and refuses all writes with `durable_authority_required` until a durable authority orders STOP, slot transitions, and in-flight marker writes.

Mismatches with the current #238 Worker (surfaced as typed errors, no workaround):

| Existing protocol need | #238 behaviour | Effect |
|---|---|---|
| `delete` of attempt objects (`gc::sweep_stage`, `replace` in conformance) | `remove` only for `_ops/running/<execution>` | GC and the tamper scenarios fail locally; GC needs a separate capability |
| `list` of everything under a prefix | one page, at most 100 objects, `truncated`, no cursor | a truncated page is `Failed` ("truncated"); never a partial list or a paging loop. Stage prefixes over 100 objects need a cursor or a count-bound |
| `mark_running`, `unmark_running` and `fence_running` | #238 only understands the legacy marker. The generation marker and owner slot require separate Worker support. The running-marker LIST prefix is out of scope. | Rust lifecycle coverage uses a recording transport. Fencing requires a separate enumeration contract. |
| `ListedObject::last_modified_ms` | not returned (`uploaded_ms` accepted if added) | `0`; nothing in the protocol reads it (GC uses fences) |
| Any once-decoded key | segments `[A-Za-z0-9._=-]` only, `_ops`/`_control` never in free-form tails, 512 bytes relative / 1024 full | other keys are `Failed` before any call; execution/stage/task ids with other characters cannot use this store |
| Many executions per store | exactly one execution id and owner per deployment | `terminal_races` (race-1..3) and `corrupt_inputs` (two executions) are not applicable; each other scenario runs on its own pinned execution |
| `get` bound below 256 KiB | Worker caps all bodies at 256 KiB and returns them | `TooLarge` is decided after the (<=256 KiB) body arrives, not before |
| `StoreError` has no STOP variant | `stopped`/`stop_unknown` | `Failed` with a `stopped`/`stop_unknown` message prefix |

Wiring still needed before real Container use: a production forwarder (trusted caller -> Service binding, not built here; the Node stub in `tests/support` is test-only), a transport with a deadline and bounded reads (the reqwest one in `tests/count_store_interop.rs` is the reference), construction of the client from deployment config in the Container, `StopFencedStore` wrapping, a cursor or marker-listing path for #238 if fencing/GC are needed, and hosted qualification.

Scope pairing uses the trusted adapter's immutable `ScopeBinding` (role, root, execution). `CountStoreClient::new(transport)` takes that scope from `CountStoreTransport::binding()`. `new_expecting(transport, &expected)` refuses any different scope before the first operation. The binding must come from the adapter's deployment-pinned configuration, such as the forwarder's answer to the startup `{"op":"binding"}` handshake. The execution ID follows the front door's 1–64 byte `[A-Za-z0-9_-]` grammar with no leading underscore. The front door generates a 33-byte owner token (`r` and 32 lowercase hex digits). The marker key accepts the producer's broader token alphabet `[A-Za-z0-9_-]` within the Worker adapter's 1–128 byte bound.

Interop run (opt-in). The `count_store_interop` target needs feature `count-store-interop` (which implies `native` and `conformance`) AND its tests are `#[ignore]`d, so neither ordinary, `--workspace` nor `--all-features` runs execute them (the latter only compiles it). Run explicitly with `-- --ignored`; the tests then hard-fail, never skip, if node, the Worker source or the pinned tools are missing. Inputs, none installed or fetched by CI: node; the exact #238 Worker source (`git archive 7b52940 dist-exec/crates/front-door/worker/src` into a scratch dir); and the pinned tools (`npm ci` of `crates/scan-leaf-worker`, wrangler 4.169.1). Then:

```
export AXON_COUNT_STORE_WORKER_DIR=<scratch>/dist-exec/crates/front-door/worker
export AXON_PINNED_TOOLS=<dir holding scan-leaf-worker's package.json/package-lock.json after npm ci>
CARGO_TARGET_DIR=<shared target> cargo test -j2 -p axon-object-commit --locked --features count-store-interop --test count_store_interop -- --ignored
```

The offline client tests (`--test count_store`, `required-features = ["native"]`) run in default coverage.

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
- `instance_id`: **required** (`CoordinatorOptions::new(id)`), unique per process incarnation, for example `native::random_instance_id()`. That draws 16 bytes from the OS random number generator (`getrandom`). If the OS generator fails, it falls back to two 64-bit values from the standard library's OS-seeded hasher keys mixed with the process id and the wall clock: still random per process, but not a direct OS draw;
- `clock_skew_ms`, the fail-closed margin at every deadline check;
- `max_part_bytes`, the per-part read budget during acceptance. It defaults to `DEFAULT_MAX_PART_BYTES` (256 MiB), the same as the consumer's; raise both together, and the plan's `max_bytes` still caps it.

Immutable records are created idempotently: an identical existing record is accepted and a different one is `Conflict`. CAS records go through one read → decide → `put_if_match` loop. When a write's outcome is unknown, the loop knows whether the record still has the ETag that write was conditioned on.

- `begin_attempt` writes `fence + 1`, checked, so `u64::MAX` is `FenceExhausted`, never a wrap. It also writes a unique `grant_id` and a lease. After an ambiguous write it claims the grant only if its exact `grant_id` landed. It retries if the record is unchanged, and otherwise returns `Unresolved`. It is refused for won or closed tasks, unregistered stages, terminal executions and past the deadline.
- `accept` checks the five invariant 2 conditions (receipt, page chain, every part, totals and caps, assignment), stopping as soon as running page totals exceed the receipt's, then commits by CAS on the fence record. Rejections are `CoordError::Rejected(VerifyError)`. Admission (winner, closed, fence) is checked before the costly verification and again at the commit. Accepting the existing winner again returns `newly_accepted: false`.
- `seal_stage` needs a winner for every planned task, including empty ones; otherwise it returns `StageIncomplete { missing, examples }`. An existing outcome is endorsed only if it equals the seal rebuilt from the plan and the frozen winners. A different seal is `SealMismatch`; a closure tombstone is `StageClosed`.
- `publish` verifies the seal reference (size, SHA-256), rebuilds the expected seal (plan digest and root checked against the execution and the coordinator) and commits from `Running` before the deadline. Re-publishing the same seal is idempotent.
- `cancel` and `expire_deadline` follow the [two-phase contract](#closing-two-phase): decide by CAS on the execution record, fence every registered stage, and return only once the record says `fenced: true`. Repeating either completes an interrupted close. `expire_deadline` before the deadline is `DeadlineNotReached`.
- While the execution is closing or terminal, `accept` and `seal_stage` return the task's or stage's decided outcome, closing it if it is still open. Both re-read the execution state after their checks, immediately before their conditional write.
- `publish` classifies a single snapshot of the execution record, so a concurrent identical publication is reported as success, not `ExecutionTerminal`.

### Consumer (`SealedInput`)

`SealedInput::open(store, &input_ref, execution_id, plan_digest, &authorized_root)` checks that the input root is authorized. `open_with` additionally takes `ConsumerOptions { max_part_bytes, retries }`. It reads the seal within its ceiling and verifies size and SHA-256 against the reference. It then checks the seal's execution, plan digest, stage, output root and schema fingerprint, and the input partition against the partitioning.

`parts()` walks winners in plan order. For each winner it verifies the receipt against the sealed winner, then walks its pages from last to first, one page in memory at a time. It checks each page's size and SHA-256, identity, derived entry keys, codec, partitions and assignment. It also checks that sequences are dense and that checked totals add up.

The cursor commits progress only after a step verifies, so it is cancellation-safe. `PartCursor::next_budgeted(reserve)` is `next` with a callback that receives every document it is about to read (a winner's receipt or a manifest page, with its declared size) before the read, so a consumer can reserve its memory first; an error from the callback is returned without reading or advancing. Structural errors are sticky. `Ok(None)` means every receipt verified; output read before that is provisional.

`SealedInput::entries()` returns an `EntryCursor` that walks the same seal, receipts and pages with the same verification and `next_budgeted` reservations, but yields every partition's `(task id, PartEntryV3)`, never a readable part handle: a coordinator's per-partition histogram (the hash join's skew controls) reads manifests only, through it.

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
- `tests/close.rs` covers the two-phase close contract and the round-2 findings. The barrier tests pause the close's first CAS, its tombstone write, the accept's winner CAS and the seal's create:
  - a paused seal and a fresh seal agree during closing, whichever lands first, and the landed seal is never publishable;
  - an accept lands between the close decision and task close, then later calls return `NotWinner`, `TaskClosed` and `StageClosed`;
  - expiry is observable as closing, and a retry completes an interrupted expiry;
  - a late ambiguous grant spends exactly one fence, and one superseded before the call's reread is `Unresolved`;
  - an over-long derived key leaves the stage unregistered and the execution closable;
  - publish compares canonical seal bytes;
  - a superseded receipt delivered during closing, or after another stage published, gets the settled outcome;
  - a seal that becomes complete only after the decision is not created, and an accept still verifying at the decision does not land;
  - concurrent identical publishes both succeed;
  - published results are readable only through the execution record (a stage sealed while closing is never one);
  - a seal or accept that completes its checks after the cancel decision and past the deadline settles as closed (cancelled), not `DeadlinePassed`.

  The five round-3 cases failed against `ddc7b04`. Six of the round-2 cases failed against `037f28a`. The paused-seal-lands-first case already held there and guards the contract. The superseded late grant was added after a mutation check: it fails when a failed retry clears the call's ambiguity, which is `037f28a`'s behaviour.
- `tests/property.rs` runs 400 seeded random interleavings. Each has 1–3 tasks × 1–3 attempts × 1–3 concurrent invocations, duplicate deliveries, a superseder granting newer fences mid-flight, a garbage collector sweeping mid-flight with every lease expired, a racing publisher, and a cancel or deadline terminator. Random lost ACKs and failed requests are injected (~2,200 faults). A recorder logs every write in commit order. After each run the invariants are checked:
  - one winner per task, equal to every successful accept;
  - each winner finished writing;
  - at most one terminal kind, and it is the final state;
  - no winner, seal or publication committed after closing fenced;
  - task records are monotone (fences never go back, grant ids are never reused across fences, winners and closures never change);
  - once closed, every task is won or closed and the stage is decided;
  - every reader gets only the partition it asked for;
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


### Paired stage registration and reads

A reduction registers its partial and final stages together. The execution
record is authoritative for stage membership. A plan left behind before the
CAS does not authorize dispatch. Closing can see both newly registered
stages before all their fences exist. It can create a missing fence closed,
as with single-stage registration. Replaying registration after an interruption
verifies existing plans and task identities without resetting grants or winners.
The two-fence limit applies independently of seal verification.

`Coordinator::with_paired_io(true)` allows a grant to read the current execution
and task fence concurrently. A prefetched fence can only seed a conditional
update. On acceptance of a running task, plan and fence reads may overlap.
Plan errors retain precedence. Receipt verification may fetch two adjacent
parts together when their combined declared size fits the original part budget.
Each fetch keeps its individual declared length limit. Inspection and error
reporting follow manifest order. A failed operation may have started one extra
read. All requests are polled inline. An interrupted write may still have
reached storage and is reconciled by the ordinary conditional-write protocol.

A coordinator dedicated to one reduction can opt into
`Coordinator::with_paired_plan_reuse(true)`. After a successful paired
registration it keeps at most two immutable plans (16 KiB of encoded data per
plan, plus bounded keys and digests). The running execution must still have the
same identity, digest and stage. Acceptance and new seal construction may
decode those bytes again instead of fetching each plan. Failed registration
cannot populate this state. A new coordinator recovers from storage alone.

This assumes create-only stage plans stay immutable for the execution.
Recovery, closure and the public stage-plan reader always consult storage.
Publication still checks the stored seal against a fresh reconstruction.
None of these settings changes the serialized records, deadlines, task limits,
or the final state and version checks at the commit points.
