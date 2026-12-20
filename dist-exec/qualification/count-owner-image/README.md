# Offline COUNT owner and image qualification

The hosted gate runs the merged COUNT launcher from Axon base
`5fe6578bf968dab3c9347a52228bcda043418b87` in Workerd `1.20261127.1` with
a named SQLite Durable Object. The independent [image PR #234][image-pr]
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

The guest has exactly the two live child roles under PID 1. The supervisor's
wait results and clean exit establish reaping after TERM. The pinned privileged
byte check verifies the held profile was zeroed at the same inode and length.
The unchanged STOP digest and read-only fixture mount are checked. The guest
cannot write to that mount. The harness submits no query. The proof records
calls at the adapter and deny stubs, which do not observe every potential
guest write attempt. The separate `count-receiver-supervisor.test.mjs` suite
exercises ambiguous and held exec operations without spending another guest
launch from this fixture.

## Hosted qualification

The opt-in workflow runs on pull requests that change the workflow or
qualification directory, and supports manual dispatch once available on the
default branch. A qualification run requires every step of the joined image
job to succeed. Worker-only pull requests do not trigger this path-filtered
workflow. This workflow does not establish a repository merge requirement.

## Reproduce on Linux/amd64

Use a clean qualification worktree, Node 22, Rust 1.95.0, Docker Buildx with a
local daemon at `/var/run/docker.sock`, `jq`, and noninteractive `sudo` for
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
CLOUDFLARE_CF_FETCH_ENABLED=false node dist-exec/qualification/count-owner-image/qualify.mjs \
  "$scratch/image" "$scratch/evidence/image.json" "$exporter" "$scratch" "$scratch/evidence"
```

The hosted artifact `count-owner-image-evidence` contains the image gate
receipt, Git and runtime pins, fixture digests, control operation and helper
exit records, per-source deny counters, SQLite transaction and restart
observations, process table, guest shutdown log, and the result. It excludes
the native fixture, raw input bytes, and SQLite files.

[image-pr]: https://github.com/daxis-io/axon/pull/234
