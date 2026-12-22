# Ballista hosted Workers qualification

Wrangler rejects the checked-in Worker and bucket names as invalid placeholders.
The pull request rehearsal renders disposable names and uses local Wrangler
on a GitHub runner. The hosted run is a
separate, owner-approved operation.

## Private door

A service-binding caller constructs a fresh request to
`https://door.internal/v1/query` with `x-axon-door-secret` and
`x-axon-execution-id`. Send an empty POST to attempt the query. GET reads the
claim, progress, or saved answer for that ID. Both methods require the same
authorization. The incoming Host may be absent or match the fixed
`door.internal` authority with its default HTTPS port. It never selects a
Container destination. The single Durable Object admits one execution ID.
Another request for that ID reads its state. A different POST ID receives
`409 already_claimed`. Create fresh temporary resources for a future approved
attempt.

The atomic claim includes a five-minute alarm. The door checks STOP on admission,
immediately before `start()`, after readiness before submitting the query,
and before saving. An unavailable STOP authority refuses the answer. STOP and
the Container start are separate operations, so a STOP written just after the
last pre-start check can race the actual start. Before submission, the remaining
readiness budget is at most 60 seconds, followed by up to two one-second STOP
checks and six seconds of shutdown grace before destruction. After submission,
the remaining query budget is at most 40 seconds, followed by one STOP check
and the same shutdown grace. The door does not poll STOP during those budgets.
The leaf checks STOP on scan admission.

The door uses port 8080 with fixed requests for `GET /healthz`, empty
`POST /query`, and `GET /result`. Readiness is bounded by 60 seconds from start.
Result polls are scheduled 400 ms apart within the 500 ms budget. The first
terminal answer or failure is saved once. A new DO generation fails an
unfinished execution and handles any remaining shutdown. The durable claim
continues to prevent another start.

The door records whether it requested shutdown, then gives SIGTERM at least six
seconds before forcing destruction. An alarm can stop the Container when a
receipt write fails and rearms if teardown is in progress. Hosted
`monitor()` can resolve cleanly after `destroy()`. The emulator can report
137 for the same operation. The door records its force intent before destruction.
Both monitor outcomes are recorded as forced teardown without a process exit
code, including recovery when the DO restarts before observing the exit. The image may report `shutdown` after child loss. Review
the saved answer, whether the door asked for the stop, and the image's final
exit event together. The door config enables Workers observability for hosted
Container logs.

The outbound interception accepts only canonical `POST /scan` bodies matching
the two sealed templates. Ballista supplies the bounded job ID and initial
task identity at runtime. The DO admits one scan per partition, only while the
query is active, and persists the admission before the service call. The
handler builds fresh headers using its Worker secret and calls the private leaf
binding. The leaf wraps the existing scan WASM to count real TABLES GETs per
request and record leaf wall time. The handler records its own elapsed time,
the leaf elapsed time, R2 GET attempts, bytes fetched, and the status. The
separate STOP Worker serves the exact output root status from CONTROL.

## Port boundary

Loopback binding does not isolate Ballista from the Durable Object in the
emulator. Hosted loopback behavior is unknown. The door is the boundary and
must never become a general proxy. Its normal operations pass no caller
destination, request method, body, or header through to the Container. The
Workers have no route, workers.dev address or preview URL. The application
Container publishes no host port. The Docker runner checks direct TCP
connections to 15000-15003 on host loopback and the application's bridge IP.
Port 8080 at the same bridge address is the positive control.
The emulator's sidecar publishes its own control-plane ingress to the runner.
A caller with access to that ingress or the Docker daemon is within the
emulator's trust boundary. The probe covers direct application-port exposure.

An operator may set `OBSERVE_BALLISTA_PORTS = "1"` at configuration time. The
door then makes a separate, read-only TCP connection observation for ports
15000-15003 while the Container is ready, sends no bytes, and records
`reachable`, `refused`, or `error` per port in storage and operator logs.
There is no diagnostic route or per-request switch. Expect `reachable` in the
emulator. The observation does not decide the query verdict.

## Rehearsal

The pull request job rebuilds the PR 1 image locally using its sealed release
inputs. It builds the real scan Worker from Axon
`1f49645f0b7f7d6f264b44a698271128a05b5ac1` using the retained build recipe,
loads the hash-checked fixture into emulated R2, and uses a random synthetic
binding in the local Workers. The job does not depend on the expiring Worker
artifact. Two clean builds use the same `CONST_RANDOM_SEED` and record both WASM
digests and their equality. The hosted bundle still needs its exact digest
pinned. The job checks that the normal Container uses the PR 1 image layers
and entrypoint. The test-only derivative waits 65 seconds before starting that
entrypoint for the readiness and alarm cases. The slow case delays one actual
R2 GET. For STOP-before-save, the runner puts STOP back after the last real
leaf result and before returning it to the Container. The scan gate case
injects requests through the same outbound handler and writes real WASM/R2
receipts. The runner confirms that credentials stay out of application
environment, images' runtime logs, and receipts. A reachable runner-local
HTTP witness outside the Docker bridge subnet gives the blocked-egress case an
independent positive control without contacting a public endpoint.

Most rehearsal requests call the door application directly from a loopback
wrapper that selects a test DO and removes the listener-generated Host.
A separate Worker service-binding test carries the canonical Host and tests a
caller override. Hosted requests use the private service binding and the fixed
DO. The runner builds the image locally, disables Docker's automatic restart
policy, and applies 0.5 CPU and 4 GiB after the app starts. The hosted config
selects `standard-1` and receives an image pinned by digest. Restart cases stop
Wrangler during readiness and during a scan, then reopen the same persisted
state. Wrangler owns local Docker cleanup across those restarts. The unit
test covers a new DO generation with a Container that is still running.
The job stops the emulator and verifies runner inventories before retaining
bounded receipts.

Hosted startup and placement, performance at the actual hosted instance
limits, outbound interception with internet disabled, private service-binding
reachability, R2 permissions and billing, port reachability, alarms and
teardown on the hosted control plane require the approved hosted run.

## Operator kit inputs

PR 3 must render the unique private Worker names and three temporary R2 bucket
bindings. TABLES holds the sealed object keys, OUTPUT supplies the canonical
output root, and CONTROL holds that root's `_ops/stop.json` key. Set
`DOOR_SECRET` on the door and the same `LEAF_SHARED_SECRET` on the door and
leaf. Supply the scan build and an image by digest. Use an operator-owned
loopback bridge to the private door. Keep the diagnostic flag off by default.

The kit must verify merged source, artifact and fixture identities, available
allowances, unused resource names, and private bridge access. Deploy the three
Workers in STOP, scan, door order with STOP present. Probe the bridge with
GET for an unused execution ID and expect `404 no_claim`. First prove STOP refuses
with no claim, start, or scan. Remove STOP for one request with a fresh ID and
read back under that ID. Save receipt evidence before cleanup, including both
scan receipts, typed answer, DO timings, requested stop, process events and exit
code, instance details, and before/after inventories. Apply the plan's
operator-approved $1 expected-usage limit, one attempt, and ten-minute cutoff.

On completion or failure, restore STOP, stop the instance, save evidence, then
delete the Container app, Workers, registry image, R2 objects and buckets.
Compare inventories and revoke short-lived credentials last. Verify the private
bridge and control-plane actions during the approved operation. A dry run must
contact no provider, and teardown must be exercised against stubs first.
