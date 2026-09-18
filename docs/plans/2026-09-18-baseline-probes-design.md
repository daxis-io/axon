# Baseline measurement probes

This implements the already approved remaining-stack Stage 1 measurement work.
It changes observations in an isolated instrumented control, before any engine
behavior change. Acceptance still requires paired instrumentation-overhead
observations and independent review.

Existing progress spans include initialization and bootstrap, so they cannot
supply pure planning times or a first root batch. Adding public command/metric
arms would expand the agreed interface. Use a bounded private observation channel
behind a build-time qualification switch instead; the switch is absent from the
shipping control. Preserve the existing public worker envelopes and execution.

Record logical/physical planning and the first successful root batch at their
existing Rust boundaries. A zero-row batch counts; no batch leaves the milestone
absent. Preserve worker monotonic clock identity and export records after query
measurement. Reject unavailable/invalid clocks in the measurement receipt.
Schema IPC can precede the first root batch, so do not call this a pre-serialization
milestone. Keep script readiness, WASM/session initialization, SDK completion,
and table discovery as separate intervals.

For retained memory, a probe-only MessageChannel barrier runs behind the existing
child command queue. It must observe no active/queued child query and no active or
forwarded coordinator request, without creating a child or session. Bind replies
to a nonce and current child generation; a replacement invalidates the request.
Retain the same initialized session through the five-second sampling interval
and sampler acknowledgement. Release harness IPC captures before that interval.

Preventing checks cover delayed initialization/planning, exactly one first-batch
observation, zero-row/no-batch results, delayed cursor/spill cleanup, concurrent
queued commands, stale replies, and an uninitialized child. Existing relation,
identity, cancellation, and cleanup checks remain mandatory. Linux builds and
Chromium/Firefox execution use the guarded retained instance; persistent macOS
WebKit consumes Linux-built assets. No macOS native build is introduced.

Builds with probes on and off have separate source/build/artifact identities.
Neither a diagnostic timestamp nor a barrier alone qualifies performance or
memory. No baseline acceptance is asserted by this design or its implementation.
