# Joined qualification from the exact Noble root

This is a manual, no-build synthetic proof. It combines the unchanged Noble OCI manifest
`sha256:2140be0697550cece940bb3679675ceee34f44b5d750a6caee35f8ef904d31d1` from
[#294](https://github.com/daxis-io/axon/pull/294) with the width-one fixture already exercised
on the Ubuntu host in [run 50812954429](https://github.com/daxis-io/axon/actions/runs/50812954429).
Neither prior receipt tested the combination. This is a mounted image-root test, not a hosted
Container run or an OCI engine compatibility test.

The Ballista self-check, scheduler, executor and client run the image's ELF as UID/GID 65532.
They use the exact read-only root and bindings and a separate 64 MiB private tmpfs. The reviewed
relay and Workerd run unprivileged beside them in the same Linux network namespace and share
the clock. Only loopback is present. No host libraries, additional binaries or credentials
enter the native root. Artifact and locked tool preparation finish before the runtime starts.
The packaged image alone cannot start this executor because it contains no CA roots.
The job verifies and mounts a synthetic public CA certificate from outside the image as
read-only `/mnt/ca.pem` and sets `SSL_CERT_FILE` for the native roles. The query uses
plain HTTP on loopback.

Require both actual scan partitions on the single registered executor, stock scheduler assignment
and relay timing, the retained IPC digests and current native writer acceptance, terminal typed
results including NULLs and both counts, and the Worker close and listener/unit teardown receipts.
Measure unit memory peak and CPU, elapsed time, and sampled scratch usage with explicit tmpfs caps.
These are synthetic observations, not a capacity or remote interruption claim.

A pass requires a green job and a `verdict.json` with `"status": "pass"` for that head and run.
`native-root.json` links the root identity attested by the native roles to the verified
image manifest, ELF and external CA digests.

[Run 50983076750](https://github.com/daxis-io/axon/actions/runs/50983076750) failed on the original code.
After review and merge, one new manual dispatch is allowed with separate owner approval.
Use the exact landed main SHA as `reviewed_sha` and verify both pinned artifacts are available.
The retained ELF expires on 2026-12-27 at 00:25:35 UTC.
## Two-executor synthetic qualification

The default width remains one. For width two, reuse the exact #333 image, ELF, external CA, reviewed
bridge and synthetic inputs. One stock push-staged scheduler assigns one scan slice to each of two
one-slot executors. Each executor gets its own scratch directory, loopback relay, Workerd process,
private leaf credential and single-assignment pointer. The relay derives its lane's assignment from
the Running scan-stage view and stock task launch traces. The POST cannot select the lane or the
partition. All roles share a disposable network and clock namespace. This is not a security boundary
against a hostile process inside that namespace.

Both requests hold the first actual emulated R2 range result before returning it to WASM. The
supervisor releases those exact requests only after both hold events. Acceptance requires two
distinct same-stage placements, real overlap at the held ranges, the exact access ranges and IPC per
group, matching native writer rows and terminal slots, and the full typed result with both counts.
The normal 250 ms relay cutoff and absolute bridge deadline still apply. Failed overlap, timeout, a
collapsed assignment or ambiguous evidence fails the run. Both STOP files, Workerd close events,
listener absence and by-unit cleanup are required. Width two does not repeat the cancellation
experiment and does not test real R2, placement on different machines or throughput.

After independent exact-head review and one-shot authorization, check that the landed main SHA and
tree are covered by the review, no matching width-two dispatch exists or is in flight, and both
artifact IDs remain available. Dispatch `ballista-noble-joined.yml` on `main` with that full SHA in
`reviewed_sha` and `proof_width=2`. Do not retry or substitute bytes on expiry. The workflow retains
the existing no-compile preparation, timeout, scratch, non-root, egress and cleanup controls. Review
the actual event/checkout, both clock checkpoints, both native root identities and both scan joins
before recording a pass.
