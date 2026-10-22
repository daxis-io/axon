# Linux cgroup charge: exact vendor semantic review

## Disposition

**The exact vendor source identity and semantic mapping passed review. Cgroup methodology admission remains blocked.** The October 19 native and Firefox results remain `verified-proposal`, with `methodology_accepted=false` and `baseline_accepted=false`.

The source supports using the recorded values as kernel-reported cgroup charge observations. It also exposes limitations that the next admitted contract must state: watermark updates can lose precision under concurrency, and batching can include unused precharged pages. There is no established numeric error bound or admitted memory decision rule. The two A/A proposal observations do not establish fresh control/candidate baselines or calibrate a threshold.

This review changes documentation only. It does not change the collector, verifier, metric fields, campaign fence, thresholds or previously sealed receipts. The [bounded host delivery](linux-cgroup-memory-host-delivery-20261019.md) remains the historical runtime proof.

## Exact source provenance

The retained host reported kernel `7.0.0-1012-aws`, package `7.0.0-1012.12~24.04.1` and Ubuntu upstream signature `7.0.14`. Ubuntu's [Launchpad publication](https://api.launchpad.net/1.0/ubuntu/+archive/primary/+sourcepub/18715809) identifies that exact `linux-aws-7.0` source version in the Noble security archive. The publication is superseded; no newer kernel was substituted.

The [source descriptor](https://launchpad.net/ubuntu/+archive/primary/+sourcefiles/linux-aws-7.0/7.0.0-1012.12~24.04.1/linux-aws-7.0_7.0.0-1012.12~24.04.1.dsc) has a valid signature from fingerprint `9042B277E213AFB7FDAEB57A40E36F4A4F7238C3`. The fingerprint matches the signer linked by the publication and the signer's [Launchpad key collection](https://api.launchpad.net/1.0/~magalilemes/gpg_keys). Verification used an isolated local keyring, without changing the user's keys.

| Identity | SHA-256 |
| --- | --- |
| Signed source descriptor | `b00e9b07dba5cc568bf48389812a25ec16e606e01877131c4721c241f2b5e12d` |
| Complete compressed original, 254,937,830 bytes | `c6343795c8c7e4feff55f5b309365c8e0eaf49cd6abcb412e32315313f149536` |
| Complete vendor diff, 3,810,117 bytes | `3b0af86b38aa408564aeaf265b6ae253a360b24734de5516d1ac2af9809c1934` |
| Selected vendor patch, 3,700,492 bytes | `bfcc4ae8fc270d70b348b9d438b08f04a99fbcf5fcd3ea9a16ebaa3ace20b16b` |
| Reconstructed vendor-source manifest | `d4f1736d1defe63fa69fd7a39c96faab1525aa81a3c1311dbed582e979d4871a` |
| Semantic map | `69973eb047a641aa981ba6b98a4511fcc0295f5545b868647135198b297de3fa` |

The original archive was streamed completely and checked against the signed descriptor's size and SHA-256. Only 18 original files were retained, totaling 1,097,316 bytes. Relevant sections of the checksum-verified vendor diff were applied with zero fuzz and zero offsets. The reconstructed set contains 23 source/packaging files, totaling 4,724,307 bytes. The exact Noble changelog version, inherited amd64 `CONFIG_MEMCG=y` policy and `Makefile` sublevel 14 agree with the recorded host package and version signature.

The full compressed archive and kernel tree were not stored. This is source/package mapping to the host's reported identity. The retained runtime packet did not collect a hash of the installed boot image; this review does not claim reproducible-build or boot-image attestation.

## Semantic findings

Paths and line numbers below refer to `semantic-source/` in the evidence packet.

| Subject | Source | Interpretation and retained corroboration |
| --- | --- | --- |
| Current charge | `mm/memcontrol.c:4254`; `mm/page_counter.c:72` | `memory.current` reads the page counter in bytes; charge/uncharge traverses parents. The metric includes charged descendant usage, rather than summing process RSS/PSS. |
| Charge ownership | `Documentation/admin-guide/cgroup-v2.rst:1958` | Shared or inherited memory already charged elsewhere is not reassigned merely because a process uses it in the fresh group. Hashing and cache warming outside the group affect what it is charged. |
| Batch stock | `mm/memcontrol.c:2358`, `:2493`; `include/linux/memcontrol.h:332` | Allocation can precharge a batch and retain unused charge in per-CPU stock. Current and peak therefore need not equal byte-exact live physical use. No correction or numeric margin is inferred. |
| Peak lifetime and descriptor | `mm/memcontrol.c:4264`, `:4286`, `:4308` | An unwritten peak descriptor reports the global lifetime watermark. The collector holds a read-only descriptor and performs no reset. Rewinding is distinct from writing the reset interface; the native pre/post-ACK allocation case corroborates fresh repeated reads. |
| Peak precision | `mm/page_counter.c:84`, `:142` | Watermark updates intentionally tolerate races. `kernel_peak` is the reported high-water mark, not a guaranteed mathematical maximum of concurrent charges. Observed monotonicity and `current <= peak` checks cannot detect all lost transient updates. |
| Read boundary | Collector `linux_cgroup_memory.py:169`, `:289` | The terminal peak read occurs after the retained-end receipt and before ACK. Its individual read timestamps describe a window. Current, peak, parent and statistics reads are separate; they are not an atomic physical snapshot. |
| Birth in the group | `kernel/cgroup/cgroup.c:6769`, `:6965`; `kernel/fork.c:2477`, `:2694` | Clone resolves the target group, prepares its css set and attaches the child before wakeup. This supports the no-migration launch path. Inherited charges and controller-side setup costs remain outside the measured charge scope where charged elsewhere. |
| Kill and removal | `kernel/cgroup/cgroup.c:4211`, `:4237`, `:6210` | Subtree kill uses process-directed signals and a fork kill sequence; writing it is not proof of completed teardown. The collector additionally checks population/processes and removes only the empty owned directory. Deleted groups can remain dying. |
| Topology counters | `kernel/cgroup/cgroup.c:3875`; cgroup-v2 documentation | `nr_subsys_*` includes the current group's own subsystem. It is distinct from visible and dying descendant counts. This supports the October 19 verifier correction. |
| Accounting limits | `mm/memcontrol.c:4789`; cgroup-v2 ownership contract | Explicit HugeTLB charging is conditional. Uncharged/shared memory and other allocations charged outside this group are outside the metric; it is not a whole-host or complete physical-memory total. |

The signed vendor patch changes memcg stock eviction and statistics handling. It does not change the reviewed peak getter or `mm/page_counter.c`. The reconstructed files, rather than an assumed upstream tag, were used for this review.

The retained host proof passed 79 Linux tests, including all six native cases, and two Firefox A/A fixture observations. Both raw receipts independently verified as proposal evidence, with the terminal peak read between the retained-end receipt and ACK, zero missed sample deadlines and complete cleanup. Those behavioral results corroborate the mapped API behavior. They do not prove an exact maximum, establish an error bound or replace control/candidate calibration.

## Admission boundary

The next versioned admitted contract must bind the counter semantics, batched precharge, shared-cache ownership, cache conditioning and read-window limitations. It must also define which peak/retained metrics govern acceptance, the numeric ceiling or comparative rule, statistical treatment, uncertainty policy and the outcome for missing or inconclusive comparisons. An admitted manifest lacking those terms must be rejected.

No existing rule can be reused silently. The README's 1.01 median / 1.02 p95 limits govern public-DOM instrumentation timing and expressly exclude memory overhead. The Chromium 16 MiB post-GC heap budget and component ownership budgets have different scopes. Historical `RUSAGE_CHILDREN` values are observations from another metric, not cgroup acceptance limits.

The retained plan requires fresh control/candidate proposal observations before method admission. The README also requires new control/candidate baselines before admission or overhead qualification. The later full-stack baseline acceptance gate remains separate. The October 19 same-artifact A/A mechanics run satisfies neither missing control/candidate prerequisite. This review leaves the stricter prerequisites intact; it does not amend their ordering or admit old proposal receipts.

The source gives no bounded error from which to derive a defensible safety margin. On October 21 local time, the user selected **calibration first, with admission blocked**. That authorizes preparing control/candidate calibration inputs; it does not start a host, choose a numeric memory threshold or admit the existing proposal receipts. The metric's quantitative decision rule remains pending calibration. No `measurement.json`, campaign, pairs or baseline-acceptance artifact was produced.

## Prepared calibration scope

The user selected **both engine-baseline versus candidate and product-baseline versus candidate** for the future calibration. This resolves the comparison-family decision. It authorizes input preparation only; a host run and methodology admission remain separate.

`CALIBRATION-INPUT-AUDIT.json` in the evidence packet inventories the retained source, artifact, fixture and oracle identities. It is explicitly non-executable. The three roles remain distinct:

| Role | Retained identity | Remaining binding |
| --- | --- | --- |
| Engine baseline | Phase D source pins and qualified overlays/locks; Kernel `40b7e715…`, DataFusion `5791b64d…` | The retained standalone `datafusion-wasmtest` WASM is not an integrated SDK arm. Reconstruct the baseline through its intended mechanics and bind a fresh matched build. |
| Product baseline | Historical comparison source `a04309bb…` | Reconstructed, historically served and rollback distributions are different identities. Bind one fresh optimized comparison distribution and its complete source closure. |
| Candidate | Local checkpoint source Axon `0d9501b5…`, Kernel `7be14974…`; reviewed generated WASM `bcfe534b…` | The artifact is retained checkpoint qualification proof, not a freshly matched cgroup distribution. Current source matches 3,453 of 3,454 reviewed entries; the preserved OPFS test differs. |

The existing `total-off` / `total-on` artifacts measure instrumentation overhead. The October 19 cgroup proof used the same `total-on` distribution twice. Neither supplies the selected engine or product comparison. `checkpoint-tail-latest-7` is a proposed common fixture, subject to proving each selected arm's supported behavior, open mechanics, ordered rows and schema/nullability through its intended path. Unsupported baseline capabilities cannot become comparative ratios.

Before an executable packet, freeze each arm's complete source/overlay/lock closure, identical instrumentation, optimized build flags, new WASM/coordinator/child hashes, runtime/browser, query/open command, cache conditioning and source-to-artifact freshness. Calibrate sampling and variance before choosing the memory decision rule. No sample count, uncertainty margin or memory threshold is inferred from the earlier public-DOM timing study. Keep incomplete or failed pilot evidence; pilot observations do not pass a performance gate.

| Gate | Status |
| --- | --- |
| Exact published source version, signature and full archive/diff checksums | **passed** |
| Reconstructed vendor files and package/host reported-identity mapping | **passed** |
| Vendor API semantic review, with the limitations above | **passed** |
| Historical native/Firefox proposal mechanics | **passed**; October 19 scope only |
| Comparison-family scope and retained input inventory | **passed** for preparation; both baseline families selected |
| Executable calibration packet | **blocked** by unmatched builds and unbound execution conditions |
| New numeric memory decision rule and fresh control/candidate proposal baselines | **blocked**; rule pending, new baselines untested |
| Full methodology admission | **blocked** |
| Overhead, full-stack baseline acceptance and matched performance | **untested** |
| Current credentialed host-state refresh | **blocked** by expired AWS SSO; no host was started in this continuation |
| Public-provider, release, publication and deployment | **untested** |

## Evidence packet and preservation

Relative to `/Users/ethanurbanski/axon`, the new packet is:

```
.worktrees/canonical-native-wasm-stack/target/canonical-native-wasm-phase3/working-20260906T141347Z/full-stack-completion-20260914/baseline-cgroup-kernel-semantics-20261022T011612Z/
```

`SEMANTIC-MAP.json` binds 14 source interpretations to file hashes and the retained kernel receipt. `VENDOR-SOURCE-VERIFIED.json`, signature logs and Launchpad responses preserve provenance. Failed TLS/archive/PPA fetches and the initial capacity precheck remain retained. Stream extraction capped retained original-file bytes at 8 MiB and enforced a 128 MiB free-space floor; no build gate was relaxed. No cleanup was performed.

All 362 files in the preceding execution seal were rechecked unchanged before this review. The five existing untracked reviewer cache files remain retained and excluded from commits. No native, WASM or browser execution was repeated; no source snapshot was uploaded, host started, provider/IAM state changed, code pushed or artifact published.
