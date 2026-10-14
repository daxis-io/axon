# Linux cgroup memory proposal: local delivery

## Status

The approved cgroup methodology proposal is implemented, independently reviewed and locally committed. It has **not** received Linux host proof or methodology admission. AWS SSO expired during preparation; the restarted login also expired without authentication. No host was started and no source or outputs were transferred by this task.

The metric is `linux_cgroup_v2_charge_bytes`. It measures kernel charges to a fresh cgroup, including charged anonymous, file-cache and kernel memory. Existing RSS/PSS values and their missing values remain diagnostics. A native `clone3` launcher places the workload in the group at birth, drops credentials/capabilities and protects the cgroup view. The peak boundary is a synchronous kernel peak read after the retained-end marker and before ACK. Failed or cancelled executions remain failed evidence.

## Local DCO commits

Branch: `qualify/baseline-cgroup-memory-20261013T050439Z`, isolated from the retained roots.

- `a21d9c47af6a4df327cfdb21e5f213d271b3866e`: proposal implementation, tests, documentation and legacy admission fences.
- `e40b1d884c0b427204fc9aa2fd7acd4bc0c370de`: real CLI parsing, exclusive workload UID and cancellation test coverage.

These commits are local. The final documentation commit is recorded in the evidence packet's `DCO-COMMITS.json`.

## Exact prepared artifacts

Evidence root, relative to `/Users/ethanurbanski/axon`:

```
.worktrees/canonical-native-wasm-stack/target/canonical-native-wasm-phase3/working-20260906T141347Z/full-stack-completion-20260914/baseline-cgroup-memory-20261013T050439Z
```

| Artifact | SHA-256 |
| --- | --- |
| `cgroup-inputs.tar.gz`, 227,917 bytes, 10 regular files | `5db12a77ddd7ac8b403063e0f915e8aa6b0218ac7982a5b1030fbb3fa0694f42` |
| `prepared-payload/source-files.json` | `ba02befbd47eb144e117ad539072e43d4cb2d9e18b08ac19d2ac3f1e67f30e2a` |
| `host-cgroup.py` | `beb3a4242ca0aae893550469797382fbfc399435ddcfe577f5f32a3494cfa070` |
| `test_host_packet.py` | `5e6edfc435919b36581f4002659271201269f88be1e579daca4e41684adbec5e` |
| `linux_cgroup_memory.py` | `7eb9f14f5ecaece72b35431b5ef17435ab10c1072beb91e4a87acabc2e9ffe0d` |
| `linux_cgroup_launcher.c` | `7a7b3e2b386f40ed0200ddf9e5c6e586e525d6ad79f822c3a40396a7daf8f837` |

The private transport packet names bucket `axon-q-452456948477-20260915-021803`, input key `inputs/baseline-cgroup-memory-20261013T050439Z/cgroup-inputs-5db12a77ddd7.tar.gz`, and output prefix `outputs/baseline-cgroup-memory-20261013T050439Z/`. `TRANSFER-PACKET.json` lists the exact payload categories. Transfer is prepared and unsubmitted; account, ownership, public-access protection and authority must be checked before use.

## Verification and gates

| Gate | Outcome | Evidence / limit |
| --- | --- | --- |
| Portable source and legacy compatibility checks | **passed** | `LOCAL-FINAL-CORE`: 44 passed, six Linux native cases skipped, 50 total |
| Host-packet failure simulations | **passed** | `HOST-PACKET-UNIT-v6`: six passed; ownership, cleanup, guard, closure and abort checks |
| Independent source and packet review | **passed** | `INDEPENDENT-SOURCE-REVIEW.json`, `INDEPENDENT-PACKET-REVIEW.json`; material findings fixed |
| Broader macOS invocation | **failed** | Retained negative trial requires Linux `/proc` and the pinned PyArrow environment; focused green checks do not replace it |
| Fresh cloud access / host execution | **blocked** | Expired AWS SSO; no fresh AWS state or host receipt |
| Native compiler, clone3, mount/UID/FD containment, reparenting, cancellation and charge accounting | **untested** | Six real Linux cases must execute without skips |
| Exact vendor-kernel semantics and frozen host manifest | **untested** | Upstream reference and local parsers do not qualify the running host |
| Fresh Firefox fixture observations | **untested** | Packet permits two same-artifact A/A mechanics observations after manifest review |
| New engine control/candidate baselines and overhead acceptance | **untested** | A/A mechanics proof cannot supply these gates |
| Methodology, full-stack baseline and matched performance acceptance | **untested** | Proposal remains fenced from `measurement.json`, pairs and campaigns |
| Public-provider fixture qualification | **untested** | No new public query; retained checkpoint/S3 results remain historical functional proof |
| Release, publication and deployment | **untested** | No push, PR mutation, merge, fixture publication, IAM/provider change, deployment or routing promotion |

Every prior failed receipt and rejected driver draft remains retained. `PRESERVATION-RECHECK.json` verifies all 15 pre-existing dirty paths unchanged across the five retained roots. Their exact heads remain root `b88fbd44`, Axon `214df94d`, Kernel `7be14974`, trace `de017e70`, and delta-rs `b9c16f1e`. No Rust dependency upgrade, large local build or cleanup occurred.

## Resume this packet

1. Complete fresh AWS SSO authentication. Refresh account `452456948477`, retained instance `i-0686fd90840b8a75d`, volume `vol-0cf8a51d8842e8fda`, private bucket, capacity and active writers.
2. Review transport for the concrete packet. Arm and independently verify a new stop schedule before startup: maximum 30-minute session, job cutoff eight minutes before stop. Reuse the scoped stop role; no IAM changes.
3. Extract only into the new, absent `/opt/baseline-cgroup-memory-20261013T050439Z/payload`. Run `host-cgroup.py prepare CUTOFF` with the retained pinned Python. Compilation and the full affected Linux suite must pass first. Preserve failed jobs and do not retry functional observations.
4. Review the exact kernel receipts, compiled launcher, runtime/source closure, controller policies, manifest, descriptor and `owned-parents.json` hash. Run `observe REVIEWED_MANIFEST_SHA256` only after that review. A rejected manifest uses `abort REVIEWED_OWNERS_SHA256`, which validates the same boot, fixed paths and inodes before removing empty owned parents.
5. Retrieve and hash-check the listed private outputs; verify host stop. Independently review the native and Firefox proof before deciding methodology admission. Keep new engine baselines, prescribed overhead/A/A and matched performance separate.

## Ordered continuation queue

1. Full-stack baseline acceptance and matched performance, after the memory methodology and prescribed instrumentation gates.
2. Upstream fork pins and stale/conflicting PR #135; refresh exact remote heads before proposing publication or integration.
3. Page-index v2 public-fixture qualification with immutable provider identities.
4. Daxis/Arco external proof with its own provider authority and receipts.

The broader K2–K5 program remains separate. Brokered checkpoint discovery still requires the grant-service owner's bounded paging, execution-bound cursors and strong object-version identity; an unbounded listing is not discovery authority.
