# Joined width-one qualification from the exact Noble root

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
