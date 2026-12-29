# First-submission coordinator placement

The default policy is `hash`. An execution ID's unsigned FNV-1a hash modulo the pool width picks its initial coordinator. Both policies persist the owner in the Execution Durable Object before the first query dispatch. A saved index remains authoritative for status, cancellation, deadline alarms and resubmission, even when the process refuses or a reply is lost. A pool resize that removes the saved owner fails closed. Previous singleton records retain owner zero.

## Opt-in experiment

Configure a multi-coordinator pool with two, three or four instances and corresponding origins. The local qualification entry also supports eight instances. Set the Worker variable `COORDINATOR_PLACEMENT` to `two-choice` and bind the Durable Object namespace `PLACEMENT_HINTS` to class `PlacementHints`. The local and public hosted entries export that class. The private and bounded export paths are outside this experiment. No production deployment, binding or Durable Object migration is enabled by default. Provision a new class through the deployment's normal migration process if enabling a real namespace. The harness uses this Miniflare configuration alongside its existing bindings.

```js
bindings: { ...bindings, COORDINATOR_PLACEMENT: "two-choice" },
durableObjects: {
  ...durableObjects,
  PLACEMENT_HINTS: { className: "PlacementHints", useSQLite: true },
}
```

For the local eight-lane trial, set `LOCAL_CONTAINER_STUBS` to `"1"`, `COORDINATOR_INSTANCES` to `"8"` and `COORDINATOR_URLS` to the JSON string encoding eight distinct `http://127.0.0.1:PORT` origins. Run one coordinator and its scan service per index with the same exchange, STOP and spend ledger. Verify actual process and scan ownership separately. Distinct loopback ports alone cannot demonstrate independent execution. Keep per-process caps constant across the four- and eight-lane trials. Use fresh execution namespaces between trials because a replay keeps its saved owner. Public hosted pools still reject width eight.

For pool width W and unsigned hash H, the two candidates are computed as follows.

- primary = H % W
- secondary = (primary + 1 + ((H >>> 8) % (W - 1))) % W

Choose the less loaded candidate, preferring the primary on ties. The advisory object increments the selected count synchronously with the decision so two simultaneous arrivals need not both see a free lane. It counts participating first submissions with outstanding front-door requests. It does not measure actual CPU availability, supervisor capacity, retry activity or host health. Admission, reservations and budget enforcement remain unchanged. When a status or cancellation arrives before the choice has been saved, the adaptive path returns coordinator unavailable instead of guessing a target.

A single hint object serves a pool width in its namespace. Its in-memory map holds up to 64 random per-attempt tokens, with TTL bounded by both the requested duration and ten seconds. The caller releases the token after reading the response or encountering an error. Eviction can lose a hint. A lost release, timeout or crash can overcount until expiry. Both outcomes affect only the accuracy of future first choices. The hint never dispatches a query or grants permission. Missing binding, saturation, invalid replies or a hint call exceeding its time budget cause a first submission to use the original hash. Once assigned, an execution cannot change owners via this fallback.

## Hint deadline

Only a new adaptive submission with at least 100 ms remaining consults the hint service. Its timer is the smaller of 50 ms and one tenth of the remaining budget, rounded down to milliseconds. The lease release runs as best-effort background work. Expiration and process eviction can make load hints inaccurate, but never change a saved owner.

The time budget begins when the Execution object receives the submission. It includes parsing, storage reads, placement and dispatch. When a hint is attempted for a relative-only request, the Worker inserts a top-level `deadline_at_ms` equal to receipt time plus the requested duration. The Rust coordinator takes the earlier of that cutoff and its own receipt time plus `deadline_ms` (see `query_deadline_at_ms` in `../src/server.rs`). The original relative duration remains available for wall-cap checks and planning. The Worker preserves the rest of the JSON bytes, including the execution ID, query literals outside the JavaScript safe-integer range and any budget fields. An existing absolute deadline is never rewritten.

If a hint or durable write runs past the cutoff, the Worker refuses dispatch with HTTP 504. A pre-dispatch refusal does not cache a terminal answer. A retry keeps the existing owner and bypasses placement. The advisory timer cannot preempt a stalled event loop, and the cross-host cutoff depends on synchronized clocks. This is not an end-to-end deadline guarantee for time spent before reaching Execution. Use an explicit absolute deadline to account for that earlier time and retries.

The primary hash is used without a hint when remaining time is short, the duration cannot be represented safely, an explicit cutoff is later than the relative budget or null, or inserting a cutoff would exceed the 64 KiB transport limit. These cases retain the original wire body and coordinator validation. The default hash path is unchanged.

## Diagnostic record

For the adaptive path only, Execution stores `placement_decision` alongside its authoritative index in the same write. It records numeric primary, secondary and choice fields plus primary_load and secondary_load before increment. Null load fields indicate fallback or a deliberately bypassed hint. The record is diagnostic and never consulted to authorize a request. Check fallback counts, the rate of secondary choices, owner imbalance, queueing, throughput, refusals and replay correctness against the default at identical traffic rates before adopting the policy. The additional shared object and two internal calls per new execution also need independent load and cost measurements.

Run `node --test test/front-door.test.mjs test/placement.test.mjs` under Node 22.17 or later for the placement invariants.
