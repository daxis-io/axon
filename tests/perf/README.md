# Performance Tests

This directory defines the performance gate contract for the browser engine slice.

Current expectations:

- CI compiles `wasm-http-object-store`, `wasm-parquet-engine`, `wasm-delta-snapshot`, `wasm-query-runtime`, `wasm-query-session`, `browser-sdk`, and `browser-engine-worker` for `wasm32-unknown-unknown`, runs host tests for the split browser crates, and runs dedicated `wasm32-unknown-unknown` smoke suites for `browser-sdk`, `wasm-parquet-engine`, `wasm-delta-snapshot`, `wasm-query-runtime`, and `browser-engine-worker`.
- `crates/wasm-http-object-store` now exposes transport-local metrics for extent-body bytes fetched, bytes reused from cache, and validation misses caused by object-identity drift.
- Delta snapshot reconstruction is already repo-owned in `crates/wasm-delta-snapshot`.
- `crates/wasm-query-session` keeps repeated legacy narrow browser-query bootstrap costs in-memory only; persistent-cache hooks may exist lower in the stack, but OPFS / IndexedDB backends remain deferred. The Daxis-facing app worker is browser DataFusion-backed through `wasm-datafusion-session`.
- The blocking artifact budget now targets the real `target/wasm32-unknown-unknown/release/browser_engine_worker.wasm` bundle through `tests/perf/report_browser_worker_artifact.sh`.
- `tests/perf/report_exec_contract_worker_artifact.sh` enables the off-by-default `exec-contract-size-probe` feature, verifies the worker links `axon-contract-proto`, `buffa`, and `buffa-types`, confirms the probe export survives linking, and applies the same artifact budget. Normal worker builds do not enable this proof-only feature.
- CI publishes a report-only host-proxy worker startup and memory baseline from `cargo test -p browser-engine-worker --locked report_worker_artifact_baseline -- --exact --nocapture`, while the wasm smoke validates the same report path on the browser target and the legacy narrow worker artifact report states `session_shell = true` and `browser_datafusion = false`. The DataFusion default worker artifact report states `browser_datafusion = true`, and its size evidence is captured through the `axon-web-wasm` DataFusion size report in the release process.
- Local crate coverage still matters for regression detection:
  - `cargo test -p wasm-http-object-store --locked`
- `cargo test -p wasm-parquet-engine --locked`
- `cargo test -p wasm-delta-snapshot --locked`
- `cargo test -p wasm-query-session --locked`
- `cargo test -p browser-sdk --locked`
- `cargo test -p browser-engine-worker --locked`

Supporting docs:

- `README.md` documents the transport cache contract, cache-mode reporting, and the current persistent-cache deferral.
- `docs/program/browser-release-integration-runbook.md` covers the repo-owned transport troubleshooting path.

Useful local commands:

- `bash tests/perf/report_browser_worker_artifact.sh`
- `bash tests/perf/report_exec_contract_worker_artifact.sh`
- `cargo test -p wasm-http-object-store --locked`
- `cargo test -p wasm-http-object-store --target wasm32-unknown-unknown --locked --test wasm_smoke`
- `cargo test -p browser-engine-worker --target wasm32-unknown-unknown --locked --test wasm_smoke -- --nocapture`
- `cargo test -p browser-engine-worker --locked report_worker_artifact_baseline -- --exact --nocapture`
- `cargo test -p browser-engine-worker --locked report_worker_memory_baseline -- --exact --nocapture`

## Browser DataFusion worker size

The repeatable DataFusion size report requires local `cargo`, `wasm-bindgen`, `wasm-opt`, `gzip`,
`brotli`, and `twiggy` tools. It writes generated artifacts under `target/df-size`.

The shipped `axon-web-wasm` worker and its 6 MiB Brotli budget are the defaults:

```bash
bash tests/perf/report_datafusion_wasm_size.sh
```

CI runs that exact default-SKU gate for pull requests and `main`. Set
`AXON_DF_SIZE_PACKAGE` and `AXON_DF_SIZE_WASM_STEM` only for exploratory
non-default reports; those reports are report-only unless they also provide an
explicit `AXON_DF_BROTLI_BUDGET_BYTES`.

```bash
AXON_DF_SIZE_PACKAGE=wasm-datafusion-planner-poc \
  bash tests/perf/report_datafusion_wasm_size.sh
AXON_DF_SIZE_PACKAGE=wasm-datafusion-planner-poc \
  AXON_DF_SIZE_CARGO_FLAGS="--features optimizer" \
  bash tests/perf/report_datafusion_wasm_size.sh
```

## Browser query performance

The release-facing browser probe builds the shipped WASM worker and runs a deterministic
Chromium query against the checked-in prod-like Delta/Parquet fixture:

```bash
bash tests/perf/browser_query_performance.sh
```

It writes `target/perf/browser-query-performance.json` with:

- worker/open startup duration;
- cold, warm, and five repeated query durations plus `arrow_ipc_ready`;
- result byte and chunk counts;
- exact coordinator staging and Rust cursor/transport peaks;
- a post-GC retained user-agent memory delta across the page and workers;
- an over-limit query proving that no public Arrow IPC chunk escapes before failure.

The browser probe does not assert that the warm query is faster than the cold query. It records
both and applies independent checked-in ceilings, because the current public-storage evidence
does not prove a cache or readahead latency win. `browser_datafusion_engine_smoke.sh` remains a
Rust host diagnostic and is not browser-performance evidence.

Further benchmark work:

- bytes fetched versus bytes reused for extent-cache hit ratio
- validation-miss rate when object identity drifts underneath cached extents
- candidate-file pruning effectiveness
- bundle-size trend lines for the shipped worker artifact and any future app-level bundle

These docs do not imply that live dashboards exist in this repository. Dashboarding remains external until a service-side telemetry pipeline exists.
These docs also do not claim signed URL issuance, proxy-mode request issuance, audit logging, or production CORS/origin validation. Those remain external blockers outside repo-owned performance claims.

## Temporary compute shutdown

Every temporary qualification VM or other paid compute job must have a finite,
provider-enforced stop or cancellation deadline verified before work starts.
The guard must survive loss of the local controller or Codex session and target
only the owned resource. A shell trap alone is insufficient. If the independent
guard cannot be verified, do not start compute.

Bound guest jobs and install a guest shutdown timer as an additional safeguard.
On success, failure, cancellation, or controller exit, request an early stop in
cleanup and verify the provider reports the resource stopped or terminated.
Keep the provider guard until that terminal-state receipt exists. A retry or
deadline extension requires a newly reviewed bounded operation; never leave a
host running for later work. Preserve retained disks and evidence, and report
their continuing storage charges separately from stopped compute.

## Remaining-stack baseline preparation

The isolated qualification runner serves an immutable `dist` through
`serve_dist.py`, with COOP/COEP and hashes of the response bodies actually sent.
Set `AXON_QUALIFY_DIST`, `AXON_CHECKPOINT_TAIL_FIXTURE`,
`AXON_QUALIFY_HTTP_RECEIPTS`, and `AXON_QUALIFY_OUTPUT` to separate input and new
output paths. Set `AXON_QUALIFY_CHECKPOINT_TAIL=1`, `AXON_QUALIFY_CAPTURE_IPC=1`,
`PLAYWRIGHT_BASE_URL=http://127.0.0.1:4189`, and `AXON_EDITOR_SMOKE_BROWSER` to the
selected browser; persistent macOS WebKit additionally requires
`AXON_QUALIFY_PERSISTENT_WEBKIT=1`. Run Playwright with
`apps/axon-web/playwright.qualification.config.ts` from the web app directory.
The runner rejects reused/overlapping output paths before Playwright can clear
anything, and does not attach to an existing server.

`browser-query-capture.ts` observes existing workers without replacing their
constructors. It retains at most 8 MiB of IPC and 10,000 events, and releases its
references when the harness exports the capture. `check_browser_query_capture.py`
uses pinned PyArrow to compare the complete ordered relation and full schema,
including nullability and metadata, against a separately frozen Arrow oracle.
`check_loaded_assets.py` verifies the browser-requested worker/WASM response
hashes. Combine these receipts with the recorded worker URLs and executed query;
HTTP receipts alone do not prove worker execution.

A single-buffer result has no public chunk milestone. Raw worker terminal time
also precedes SDK result finalization. Neither is a substitute for the first root
result batch, SDK completion, or a same-session cleanup barrier. These helpers are
methodology preparation: overhead pilots, sampled memory, cache conditions, and
independent baseline acceptance remain mandatory before performance claims.

The browser observer and output-path guard have a focused regression command:
`npm run test:research:query-capture` in `apps/axon-web`. Run Python checks on the
approved Linux lane with `tests/perf/requirements-qualification.txt`; macOS is
reserved for browser execution and evidence inspection in this campaign.

### Paired total-instrumentation overhead

The separate `playwright.calibration.config.ts` harness prepares Firefox-only
engine and product comparisons through their respective existing entry points.
Its zero/actual/maximum controls retain at most 1 MiB and 10,000 captured events.
The charge scope is the whole Playwright command, including the static server's
HTTP receipt writes and the marker/ACK protocol in every mode. New query result,
capture and observer files are written after retained-end ACK. The controls
quantify observer effects; they do not remove that overhead, admit a memory
threshold, or qualify performance. Engine post-return residual and product
live-session charge are separate comparisons, with no cross-family ratios.
`check_engine_calibration_assets.check_engine_assets` verifies the standalone
driver's exact page-module/WASM receipts and rejects Worker traffic. Product
observations continue to use the unchanged `check_loaded_assets.check_assets`.

`browser_query_performance.sh --overhead-manifest /absolute/python MANIFEST OUTPUT` runs the
qualification Python collector using the Python environment with the pinned
qualification requirements installed. This path consumes existing production
assets; it does not build them. The manifest binds both arms' source, artifact,
fixture, browser and guard identities, commands, exact 100-pair schedule seed,
fresh-process/profile cache state, and a finite session deadline. Its commands
must invoke the retained platform capacity/deadline guard. Use a new OUTPUT.
The admitted seed is 2026091401, environments are linux-chromium/linux-firefox,
and `measurement_scope` is `public-dom-query-overhead`. `python` names the
absolute interpreter used by every arm, including corroboration. Freeze
`analysis_sha256` for python, node, verifier, sampler, cli and statistics sources; the
report command checks those actual bytes before analysis.
All Python commands use the explicit pinned environment with `-E -s -B`;
set `AXON_QUALIFY_PYTHON` to that absolute executable for the owned server.
Each command receives only its declared environment. Set HOME, PATH, locale,
timezone, loopback NO_PROXY, PLAYWRIGHT_BROWSERS_PATH, PYTHONNOUSERSITE=1 and
PYTHONDONTWRITEBYTECODE=1 explicitly. No ambient variables are inherited.

Freeze `runtime_roots` and their `runtime_snapshot` in the manifest, covering
Python and its libraries/site packages, Node, the installed Playwright runtime,
and the complete selected browser tree. Directory symlinks must be resolved
and declared separately. The collector verifies the entire closure before and
after the study, outside individual observations. Per-observation input hashes
continue to bind the harness, fixtures and served assets.

Before collecting, independently review the manifest and capacity forecast.
The runner performs an unmeasured complete-IPC oracle check on the same off
artifact, then launches each arm as a separate process with exclusive outputs.
Every observation validates the public result, served asset hashes and guard;
on-mode also validates the complete IPC relation and sampler cleanup. A failure
stops collection without retrying or excluding the failed attempt. Completed
pairs are flushed to `pairs.jsonl`; negative raw timing differences are retained.

Each arm records Linux process inventories before launch and after a one-second
cleanup grace, outside public timing. Freeze `process_markers` to the selected
browser and Node paths plus the owned server/sampler scripts. Preexisting
matching processes block launch. Survivors fail the arm and are terminated
using PID file descriptors after checking their recorded start time.

### Linux disappeared-process investigation

`process_memory_sampler.py --linux-disappearance-diagnostic` is a Linux-only
investigation mode requiring `os.pidfd_open`. Use the existing sampler command
with this flag before OUTPUT, under a newly frozen diagnostic manifest. Retain
failed trials. The current investigation permits at most one new Firefox run.

The separate `diagnostics.jsonl` binds each sampling cycle and process identity
to raw enumeration stat/time, pidfd acquisition and a subsequent identity read,
the same enumeration's parent identity, and any first-state-read failure. Exact
ENOENT on that first stat read additionally retains two ordered stat/task checks
and pidfd readiness. Readiness is an exit notification; it supplies no memory
value. Failed binding, out-of-order new descendants, PID reuse, descriptor
limits, and unavailable reads remain explicit evidence gaps. Missing RSS/PSS
stay unavailable, and ordinary samples and aggregate rules retain their schema.

Each cycle limits pidfd attempts to 128, including failed opens, deduplicates
PIDs, and closes its descriptors even on failure. Enumeration is bounded to
4,096 records. Default sampling opens no diagnostic descriptors. Diagnostic
results/streams and campaign commands containing the flag are rejected by the
qualification readers. A successful diagnostic command is not memory admission.
Real Linux child-lifecycle tests, independent trace review, a defensible
measurement rule and new overhead validation remain required before admission.

### Linux cgroup charge proposal

`process_memory_sampler.py --linux-cgroup-parent /sys/fs/cgroup/NEW_PARENT
--linux-cgroup-launcher /ABSOLUTE/PINNED_LAUNCHER ...` adds the separate
`linux-cgroup-v2-charge-v1` proposal. The parent must be a fresh, already memory
enabled, unpopulated direct child of the single cgroup-v2 root. The module does
not enable controllers in shared ancestors. Build `linux_cgroup_launcher.c`
with the frozen host compiler; Linux x86_64, root, clone3 and a private mount
namespace are required. There is no migration fallback.

The workload is born in an exclusive group, drops to UID/GID 65534 with no
capabilities and a read-only cgroup view, and receives fresh writable HOME/TMP
and output paths. Preexisting processes with that UID reject the run. Use an
additive readable browser runtime; `/root/.cache` is inaccessible to this UID.
The controller, sampler and native helper stay outside the measured group.

`linux_cgroup_v2_charge_bytes` includes charged anonymous, file-cache and kernel
memory. Shared pages remain charged to their instantiating cgroup; this metric
does not replace RSS/PSS or reconstruct their missing values. The kernel peak
covers clone request through a synchronous peak read after the retained-end
marker and before ACK. Retained current median requires ten complete cycles
over the existing five-second, same-writer context-hold protocol. Cleanup and
post-ACK peak reads are excluded from that peak. Raw reads bind leaf/parent,
boot/kernel/mount, launch binary, command, environment and individual clocks.

The exact Ubuntu `7.0.0-1012.12~24.04.1` source uses racy watermark updates
and batched precharge. `kernel_peak` is the kernel-reported cgroup charge
high-water mark, not an exact concurrent maximum or live physical-memory
measurement. Observed monotonicity checks do not detect every lost peak update.
The terminal read's start/end timestamps bracket an observation before ACK;
they do not make the current, peak and statistics reads atomic. See the
[vendor semantic review](../../docs/program/linux-cgroup-kernel-semantics-20261022.md)
for the source identity, ownership limitations and remaining admission gates.
No cgroup memory ceiling, regression ratio or uncertainty margin has been
admitted. Public-DOM timing thresholds and Chromium heap budgets do not apply.

Cancellation latches signals through cleanup and durable atomic result writing.
Failed runs kill and census the exact owned group, reap the helper and remove
only the empty kernel directory. Source, results and failed receipts remain.
The parent may temporarily retain one dying cgroup after removal; its raw
census is recorded, with no visible descendants or remaining processes.

`qualification_pairs.verify_cgroup_proposal_memory` checks frozen verifier,
sampler, module and launcher-source bytes, launcher binary, the full run
contract, raw marker/ACK protocol and removal proof. It returns only
`verified-proposal`. Legacy memory admission and campaigns reject this method;
proposal evidence cannot contain `measurement.json` or `pairs.jsonl`.
Run `python -B -m unittest test_linux_cgroup_memory` from `tests/perf`. Native
cases additionally require fresh `AXON_CGROUP_TEST_PARENT`, pinned
`AXON_CGROUP_TEST_LAUNCHER`, and a new retained `AXON_CGROUP_TEST_RECEIPTS` root.
Independent kernel/host proof and new control/candidate baselines remain
required before accepting this methodology or starting overhead qualification.

The collector fsyncs running status and each completed pair. SIGINT/SIGTERM
wait for owned guard cleanup before retaining failed status and a partial seal;
hard SIGKILL can only leave a running receipt, which analysis rejects.
Completed and failed attempts receive a hash closure of all regular evidence
files, including raw HTTP/capture/sampler and copied guard receipts. Symlinks
are rejected. The analyzer requires collected status, exactly 100 pairs, the
exact seeded schedule, unchanged closure and runtime checks, corroboration,
and agreement between each journal entry and its public timing receipt.
Write reports outside OUTPUT to keep the sealed directory immutable.

Analyze the sealed study using Node 22 with type stripping:

```sh
node --experimental-strip-types tests/perf/analyze_qualification_pairs.mjs \
  /absolute/python OUTPUT overhead-report.json
```

The report reuses whole-pair bootstrap ratios of marginal quantiles, with
20,000 resamples and 95% intervals. The median upper bound must be at most 1.01,
and p95 at most 1.02. Both order strata must independently meet those same
upper bounds, and their corresponding intervals must overlap. Stratum crossing
or nonoverlap is inconclusive; an aggregate lower bound above a limit is failed. This narrow checkpoint query measures public DOM completion
overhead. It does not establish startup or memory overhead, A/A acceptance,
engine performance, or complete Stage 1 baseline acceptance.

Memory completeness is required in both live collection and sealed offline
verification. Freeze `memory_contract` with the sampler receipt's `argv`,
`platform`, `interval_ms`, `timeout_seconds`, `drain_seconds`,
`browser_executable_allowlist`, `required_browser_executables`, and
`exclusive_executable_root`, matching the admitted command. Each total-on run
must bind its single estimate and retained interval to the browser's sole
`retained-interval.json` execution ID. All four Linux RSS/PSS tree and browser
metrics require finite nonnegative peak/retained values, at least ten retained
samples, and retained <= peak. Zero remains an absolute value; it does not
supply a ratio denominator. Missing samples fail the observation before its
measurement or pair is written; raw failed evidence remains retained.

Both live admission and offline verification recompute Linux RSS/PSS from
retained process reads, then recompute cycle totals, cadence, marker intervals,
and estimates. The sampler source hash is checked before offline loading.
Old receipts without raw evidence cannot qualify under this revised method.

A terminal address-space zero requires the same PID/start identity in both
leader reads, zombie state with one thread, two complete task censuses containing
only that same zombie leader, exactly seven zero `statm` fields, and an exact
`smaps_rollup` ESRCH error. Other failures remain unavailable. This does not claim
zero kernel memory or allow zombie state to establish process ownership. Retain
the running kernel/source mapping before admitting this method on a new kernel.

These checks do not establish memory qualification. Sampling methodology and
fresh instrumentation overhead still require independent acceptance.
