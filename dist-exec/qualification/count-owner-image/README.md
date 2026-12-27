# Offline COUNT owner and image qualification

The hosted gate runs the COUNT launcher and lifecycle from the exact qualification
head in Workerd `1.20261127.1` with a named SQLite Durable Object. Axon base
`559a23a9058732d27b52dea952ee80e0747c0be8` remains the required ancestor.
The gate checks the supplied head, verifies each loaded module against its Git
blob at that head, and records the byte length and SHA-256 of the module closure,
host harness, and runtime manifests. Workerd resolves imports within that module
set and its built-ins. The Workerd dependency lock remains byte-for-byte pinned
to the original base. The independent [image PR #234][image-pr]
supplies source commit `2a4ed207e8dda9abfb7bd1baead4f845daf0e358` and tree
`7f77af06551f5bf00ea91655c1d67ba8aaab3e17`. The runner checks out that
commit separately and runs its no-push `image-gate.sh`. Each run verifies that
the local Linux/amd64 image and the running container match that run's image
receipt. The adapter represents the observed image config ID as a digest-shaped
`.invalid` reference inside the Worker. This is a repeatable procedure with
exact provenance per run. Equivalent source builds may produce different
image config IDs and image bytes.

The build can download pinned base images and dependencies. During the test,
Workerd listens on loopback and reaches the Docker adapter through a local
service binding. Its global fetch outbound service denies requests and counts
them. The Linux guest uses Docker network mode `none`, exposes only loopback
listeners inside the guest, and has no published ports.

The gate runs the pinned native fixture exporter after the image build. It
verifies the original bytes against the export's digest, specializes only the
receiver port from `0` to `18081`, and pins the resulting bytes. The forwarder
uses `18080`. The export's launch ID and deadline carry through unchanged.
The runtime fixture mount is read-only and contains the original STOP record
and synthetic configuration. The raw profile and readiness credential stay
outside that mount. Workerd delivers them over the two fixed helper stdin pipes.

Workerd must return the boot ID reported by the actual guest helper after both
exec exits have been observed. The gate disposes Workerd and starts a new
instance of the same named owner using the same SQLite state. Both the original
launch and a correctly re-pinned fresh launch must reach a real SQLite
transaction using the same start-capable simulated handle state as the
original attempt. Test-only instrumentation requires the launcher to read
the exact committed activation row and roll back each transaction at that
point, with zero further adapter calls. Docker supplies the start, inspect,
and exec transport. The harness records simulated interceptor registrations
separately from deny-stub traffic. Cloudflare Container placement, exec
semantics, and continuity remain unqualified.

The same named SQLite owner acquires a real lifecycle generation, settles a
marker against a qualification-only SQLite slot and marker fixture, and
durably pins the ready boot before installing STOP. The ready pin ties the
activation claim, scope, active generation, held marker, immutable Docker
container and image IDs, authenticated launch/profile/boot, and three Linux
process identities together. After another Workerd restart, the owner reads
back the exact STOP epoch, request ID and installation sequence before
allowing one shutdown of the pinned container. A never-started decoy takes
the original name to exercise replacement refusal while the owned guest
continues to be addressed by ID.

At shutdown, the observer rechecks the supervisor and both direct children
using their host PIDs, start times, namespace PIDs and executable paths. It
sends TERM through a Linux pidfd and pins the guest network namespace across shutdown and checks for empty TCP and
TCP6 listener tables there. The host guard reads each PID and start time
independently before signalling and records a separate absence observation
after the supervisor pidfd reports exit. The owner requires one matching
observation for each pinned PID and both supervisor wait results before
recording reaping for this boot. The pinned privileged byte check verifies that the
held profile was zeroed at the same inode and length. The read-only guest
fixture's original STOP object remains byte-for-byte unchanged.

The process receipt commits only if the durable launch, marker, active
generation, STOP installation and observation attempt still match after the
observer returns. Missing, live, ambiguous, superseded and crossed observations
are refused in the focused tests. The real Linux case confirms the receipt and
STOP survive restart, resume is blocked, and the slot, marker and generation
stay held.

Two additional Linux cases install STOP while the launcher's first inspection
is held after its serialized Docker start and before either helper runs, and
while an authenticated readiness observation is held before its durable
commit. The scope records the exact owned start, then grants at most
one containment attempt for that start and STOP. It keeps a separate
containment receipt, with no admitted readiness or process-drain receipt on
either refusal. An unverified result stays held. Both cases use a never-started
same-name replacement and check that replay adds zero adapter calls across
restart.

This is a local process drain. The guest's preseeded object-store STOP and the
SQLite STOP are separate. No admitted query or publication record binds to
this boot, and the guest never receives a query. The receipt does not qualify
#307 execution drain, publication fencing, provider drain, or STOP-scoped
release and resume. Cloudflare Container placement and exec transport also
remain outside this qualification.

## Hosted qualification

The path-filtered workflow runs on pull requests that change the workflow,
qualification directory, one of the seven Worker modules it loads, or the
runtime manifests. It supports manual dispatch from the default branch. A
qualification run requires every step of the joined image job to succeed.

## Reproduce on Linux/amd64

Use a clean qualification worktree, Node 22, Rust 1.95.0, Docker Buildx with a
local daemon at `/var/run/docker.sock`, `jq`, and Python 3 with Linux pidfd support, and noninteractive `sudo` for
the fixture's UID and privileged checks. Choose a scratch disk with at least
20 GiB available after compiling the exporter. Run from the repository root.

```bash
set -euo pipefail
scratch=$(mktemp -d)
image_commit=2a4ed207e8dda9abfb7bd1baead4f845daf0e358
git fetch origin "$image_commit"
git worktree add --detach "$scratch/image" "$image_commit"
npm ci --prefix dist-exec/crates/scan-leaf-worker --ignore-scripts --no-audit --no-fund
(
  cd "$scratch/image/dist-exec"
  CARGO_TARGET_DIR="$scratch/export-target" cargo +1.95.0 test --locked \
    -p axon-orders-revenue --features gate-suite --test count_receiver_supervisor \
    --no-run --message-format=json-render-diagnostics
) > "$scratch/export-build.jsonl"
exporter=$(jq -ser '
  [.[] | select(.reason == "compiler-artifact" and .target.name == "count_receiver_supervisor"
    and .profile.test and .executable != null) | .executable]
  | if length == 1 then .[0] else error("expected one fixture exporter") end
' "$scratch/export-build.jsonl")
mkdir "$scratch/evidence"
"$scratch/image/dist-exec/crates/orders-revenue/scripts/image-gate.sh" \
  --commit "$image_commit" --min-free-gib 20 --receipt "$scratch/evidence/image.json"
export CLOUDFLARE_CF_FETCH_ENABLED=false
export AXON_COUNT_QUALIFICATION_HEAD="$(git rev-parse HEAD)"
node dist-exec/qualification/count-owner-image/qualify.mjs \
  "$scratch/image" "$scratch/evidence/image.json" "$exporter" "$scratch" "$scratch/evidence"
for boundary in first-inspect pin-ready; do
  AXON_COUNT_STOP_DURING="$boundary" node dist-exec/qualification/count-owner-image/qualify.mjs \
    "$scratch/image" "$scratch/evidence/image.json" "$exporter" "$scratch" "$scratch/evidence/stop-during-$boundary"
done
```

The hosted artifact `count-owner-image-evidence-<exact-head>` includes the
focused TAP stream, image gate and Linux gate logs, build and runtime pins,
fixture digests, helper exit records, deny counters, SQLite restart and STOP
observations, process and listener samples, the guest shutdown log and final
result. Verify it using `sha256sum -c receipts.sha256` in the extracted
directory. The artifact excludes the native fixture, raw input bytes and SQLite
files.

[image-pr]: https://github.com/daxis-io/axon/pull/234
