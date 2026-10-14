# Linux cgroup memory methodology execution contract

User authority: “ok execute” following the recommendation to develop and independently validate cgroup memory. This is a proposal for a new Linux metric. Existing sealed RSS/PSS receipts, failed observations and thresholds remain retained.

## Owned scope

Implement `linux_cgroup_memory.py`, a small pinned `linux_cgroup_launcher.c`, their tests, and the explicit mode in `process_memory_sampler.py`. Update the existing qualification verifier and README to bind module/launcher bytes and reject proposal evidence from campaigns. No engine/source-artifact tuning or dependency upgrade is part of this change.

The metric is `linux_cgroup_v2_charge_bytes`: memory charged to a fresh group and its descendants, including anonymous memory, charged file cache and kernel/socket memory. It is not RSS/PSS. Shared pages remain charged to their instantiating group; inherited/shared pages charged elsewhere are not reassigned. Both control and candidate require new baselines under identical workload identity, namespace, runtime and cache conditions. macOS methodology remains a separate gate.

## Launch and containment

- Linux x86_64 only for this retained host. Use a pinned native launcher and `clone3(CLONE_INTO_CGROUP | CLONE_NEWNS)` with an opened cgroup-v2 directory descriptor. No process migration fallback.
- Accept a predelegated memory-enabled parent under the single `/sys/fs/cgroup` v2 mount. Do not enable a controller in a shared parent. Create an exclusive UUID child; require zero initial current/peak, no processes/descendants, domain type and no active memory limits/protections.
- The sampler/native launch controller stay outside the measured group. The workload is born inside it. A native child creates its own session, makes mounts private and its cgroup view read-only, clears capabilities/groups, uses UID/GID 65534 and `no_new_privs`, then execs the absolute command. Verify birth, credentials, cgroup membership and containment in the launch handshake; fail before exec if any step fails.
- Supply an additive readable runtime copy and fresh writable result/HOME/TMPDIR/marker areas for UID 65534. Close inherited controller descriptors before workload exec. Freeze this execution identity for both arms.

## Collection and verification

- Keep one peak-file descriptor for the fresh group, without resets. Retain bounded raw current/peak/stat/events/swap/cgroup reads, timestamps, group device/inode, mount/kernel/boot identity and launch receipt.
- Preserve process RSS/PSS as diagnostics, including missing values. Never fill their fields with cgroup values.
- Parse the retained-end marker without acknowledging it, then read and freeze terminal kernel current/peak before ACK. That read defines the new retained-end boundary; include the interval between marker receipt and this read. Do not admit later cleanup peak reads.
- Recompute retained current median from at least ten complete cycles in the same context, validate cadence and marker acknowledgements. The peak is an authoritative kernel counter retained in raw evidence, not a maximum reconstructed from periodic samples.
- Fail closed on malformed/missing reads, group replacement/reuse, unexpected descendants, changed events, swap/zswap, changed limits, membership/credential failure, timeout, cancellation or survivors. Use only the owned group's `cgroup.kill` for failed-run cleanup; retain failure evidence and verify populated zero.
- Offline verification executes exactly the checked module bytes. Bind module, sampler, launcher source/binary and kernel identity. Reject mismatched methods, raw tampering, diagnostic tags and proposal receipts from qualification; the legacy/default verifier remains strict.

## Required evidence and gates

1. Record failing regression tests before implementation; preserve all failed trials. Verify parser/median/terminal peak/marker/cadence/identity/event/swap tampering and old-method compatibility locally.
2. Independent read-only review of source and the concrete host packet before launch.
3. Fresh bounded host session: verify account/host/volume/capacity, independently review a new stop schedule, build/hash the small native launcher without dependency upgrades, freeze exact runtime/module/artifact identities. Run real child/reparenting/isolation/cancellation cases and fresh control/candidate Firefox fixture observations without retry. Preserve raw counters and complete Arrow/schema/no-fallback/cleanup proof.
4. Independently review exact-kernel semantics and host evidence before methodology admission. Freeze separate overhead manifests only after that decision; no proposal receipt may produce `measurement.json`, pairs or baseline acceptance.
5. Complete prescribed overhead/A-A, semantic corpus, persistent WebKit instrumentation and baseline gates before matched performance or engine tuning. Publication/deployment/upstream/provider boundaries remain separate.

Primary reference: [Linux v7.0 cgroup-v2 contract](https://raw.githubusercontent.com/torvalds/linux/v7.0/Documentation/admin-guide/cgroup-v2.rst). The running vendor kernel must still be mapped and validated; upstream source inspection alone is not host proof.
