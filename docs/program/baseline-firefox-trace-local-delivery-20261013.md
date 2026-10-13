# Linux Firefox lifetime diagnostic: local delivery, 2026-10-13 UTC

## Result and scope

The authorized v3 session completed **one Firefox observation, without retry**, after fresh Linux tests and independent review of the stop guard and frozen manifest. It reproduced the vanished-process race. The local served query returned the expected four rows through `browser_wasm`, with no fallback, error or late IPC. Diagnostic evidence was correctly rejected from memory qualification. Whole-process memory and full-stack baseline acceptance remain **blocked**.

This is the first continuation item after the canonical checkpoint delivery: baseline investigation. It used the retained baseline probe-on dist, not newly built canonical checkpoint artifacts. The October 8 checkpoint delivery and Chromium/Firefox/persistent-WebKit fixture receipts remain separate. This run changes no engine, memory value/ownership rule, aggregate boundary, dependency or performance policy.

## Source and artifact identities

| Item | Exact identity |
| --- | --- |
| Diagnostic source DCO commit | `3624f5f9880c51b39d4857b9f59a5dbdce419c71` |
| Sampler base / historical preparation DCO commit | `ad578cf1b1ff86954b69b9a781f9afefc88311f1` / `030853913c480dd7d2951382981d66eb1cf0e6ab` |
| Sampler SHA-256 | `b6772efbfc47e9e44acf9e052980290f94e286aa6656475a75b70a310f560008` |
| Qualifier SHA-256 | `ee5eaf00e36e28a6219fe2afc76fa1f0ec03e4bb0177bb23defe9983f26700fd` |
| Diagnostic test SHA-256 | `f648c8d93df2709a51f3ba330d123b6edc6978253d88ae5a5f71fc8d183d5792` |
| V3 driver / input archive SHA-256 | `b2456b1023a92686fd1ce5e1730aaab39d44a5bb9b394d73ca50a71a8487b66e` / `b9dd0c01917aee37961b3276a1ee0009e4da382eb7feff032ea7742849b84a6f` |
| Frozen diagnostic manifest SHA-256 | `50949113d0111a2b4f5799361b528b307304d7e31c38a869cbf65ad38a823861` |
| Parent Firefox manifest SHA-256 | `546e0ff5aacd6006c55cc30aa1b1b696d5d460b3a7347cc6ec78e2c6094daa19` |
| Actually served baseline WASM SHA-256 / bytes | `38212eaa13b1313c546afd2289d3d25aaca99ac3b033245350876645e6bb7c17` / 77,013,059 |
| Served child / coordinator JS SHA-256 | `30842d2afb660b91995c670b8f22123a6e28e3566604ecbc73234840fd0a5aa7` / `4f7988d292eaad7aa6bf0732ab63ad90e25dd2b76aaf20e49f3deee98ae41732` |
| Output archive SHA-256 / bytes / payload files | `2cf3430384cf36a0019e6433c53610a1a6e16cb8ed5adbe60d26be11e17d9286` / 662,023 / 35 |
| Output closure SHA-256 | `d041d8a8797f0d7d2b57297c563b8b41d12b10d4aae338fc4d98fedc5200b2cd` |

The manifest enumerates 973 input identities and 11,302 runtime files, including pinned Node 22.17, Python/Playwright/Firefox, dependencies, served assets, fixture and independent oracle. The v3 driver differs from the reviewed v2 repair only in the new host owner path. All source-map, manifest, output closure and loaded-asset identities were verified. No Rust/native/WASM build occurred in this diagnostic session.

## Observed lifetime race

Across 61 cycles, 537 process observations were bound to their enumerated identities; the maximum was 12 pidfd attempts per cycle, below the 128-attempt bound. Exactly one first-state read failed:

- Process `1568 (Chroot Helper)`, identity `fc62716b-8572-4ef8-b589-f93d1aa95307:1568:39153`, parent 1567.
- Enumeration at `391545296537 ns`; pidfd opened at `391545302060 ns`; binding stat preserved the same identity and state `S`.
- First-state `/proc/1568/stat` read returned ENOENT at `391557137218 ns`, **11.840681 ms** after enumeration.
- The same-snapshot parent identity was preserved on reread. Two ordered absence checks found both `/proc/1568/stat` and `/proc/1568/task` absent; the bound pidfd reported mask 17 twice.
- Enumeration contained a nonzero RSS field of 2,693 pages. Sampled RSS/PSS for the vanished process remained null. Whole-tree RSS/PSS sampled peak and retained median remained null; neither zero nor the incomplete known-browser subtotal was substituted.

This is process-lifetime evidence. It does not establish the process's memory at the required measurement point or admit a revised rule. `diagnostic-outcome.json` reports `diagnostic-collected; measurement-rejected`, error `diagnostic evidence cannot qualify memory`, and `baseline_accepted: false`.

## Query result and cleanup

The current on-host PyArrow 22.0.0 receipt verifies full relation/schema equality against oracle SHA-256 `60c699174197950d4f3cb673ab234c6caecc7f668ad77e62023b14125d30cc07`. Captured Arrow IPC is 776 bytes, SHA-256 `e2c74ba7ba3be679ca1898d827fadb4054574daa8c9ddd13843b758252a4e2eb`.

Ordered rows are `(1, value_1), (2, value_2), (3, value_3), (5, value_5)`. Schema is `id: int64, nullable=true` and `value: string, nullable=true`. These explicit rows/nullability also match the independently decoded October 8 receipt byte-for-byte via the same IPC hash. No new local PyArrow decode was performed. `ordered-result-identity.json` and `actual-result.arrow` are additive local derivations, outside the 35 host-export files.

Request `c0747465-e8be-4ae6-841d-5e3fe23d6794`, worker 0, had one final success frame, `executed_on=browser_wasm`, no fallback, capture errors `[]`, and no later IPC. Terminal-cleanup and retained-interval markers were acknowledged; 20 retained samples span 5.2496 seconds with the context held until acknowledgement. Child exit was 0, timeout false, sampler errors/survivors/cleanup lists empty, and process checks were empty before and after. Public terminal timings do not establish SDK completion or performance qualification.

## Gates

| Gate | Status | Outcome |
| --- | --- | --- |
| Fresh affected Linux unit suite | Passed | 50/50; no failures/skips; real child/pidfd lifecycle test included |
| One Linux Firefox lifetime diagnostic | Passed | Race reproduced with exact identity/timing; no retry |
| Local served fixture relation/schema; no fallback; terminal/cleanup | Passed | Four ordered rows; nullable schema; one browser-WASM success; no survivors |
| Diagnostic qualification rejection | Passed | Diagnostic tags and explicit terminal rejection retained |
| Independent source/guard/manifest/trace correctness review | Passed | `/root/checkpoint_correctness_review`; no material finding; final document receipt retained separately |
| Private transport and output closure | Passed | Authorized bucket/prefix; 35 payload hashes verified |
| Preservation and host closure | Passed | All 15 retained dirty paths unchanged; host verified stopped |
| Mandatory whole-process memory | Blocked | Vanished process unmeasured; whole-tree estimates null |
| Vendor-kernel semantics and revised measurement-rule admission | Untested | No rule admitted or implemented |
| Overhead/A-A/full-stack baseline/matched performance | Blocked | No campaign; corpus, instrumentation, pilot and memory gates remain open |
| Current canonical native/WASM/browser matrix | Untested in this run | Retained baseline product only; prior checkpoint proofs remain separately labeled |
| Public-provider proof | Untested in this run | Localhost fixture; private S3 was transport |
| Release / publication / deployment | Untested | Local commits only; no push, PR mutation, merge, fixture publication or deployment |

The Linux unit suite's synthetic pair output is mocked test evidence. It is not a live overhead campaign. The earlier Chromium study remains inconclusive. No measurement, qualification, campaign, pair or `BASELINE-ACCEPTANCE.json` artifact was produced by this observation.

## Retained packet and host

Evidence root `R`:

`/Users/ethanurbanski/axon/.worktrees/canonical-native-wasm-stack/target/canonical-native-wasm-phase3/working-20260906T141347Z/full-stack-completion-20260914/baseline-resume-20261010T054128Z/authorized-run-20261010T065005Z/execution-20261010T165743Z/continuation-20261012T234859Z`

Receipts: `host-diagnostic-output/`, `trace-events.json`, `ordered-result-identity.json`, `actual-result.arrow`, `FINAL-GATES.json`, `RETENTION-AFTER.json`, `INDEPENDENT-TRACE-REVIEW.json`, `INDEPENDENT-DELIVERY-REVIEW.json`, `STOPPED.json`, and `DELIVERY-SEAL.json`. Raw trace SHA-256 is `0bfc92090241337f63d438a4a3901dd381bf042021b20e7e9675f34916cb9298`; raw samples SHA-256 is `53497f2965c443764f983ec35a1c9f0244a8c091a2ccd5679bb0927122060987`.

Host `i-0686fd90840b8a75d`, account `452456948477`, region `us-east-2`, `m7i.2xlarge`, kernel `7.0.0-1012-aws`, was verified stopped at `2026-10-13T00:03:48Z`. Encrypted volume `vol-0cf8a51d8842e8fda` remains retained with DeleteOnTermination false. Fresh stop schedule was `axon-firefox-v3-20261012T235118Z-stop`, stop `00:20:18Z`, job cutoff `00:12:18Z`. Host owner `/opt/baseline-firefox-trace-20261010T054128Z-v3` and all earlier owners remain retained. The completed historical preparation and failed trials were not overwritten; the local two-JSON controller parse trial is retained as `CONTROLLER-PARSE-TRIAL.json`.

Private output key is `outputs/baseline-firefox-trace-20261010T054128Z/execution-20261010T165743Z/continuation-20261012T234859Z/diagnostic-output-v3-2cf3430384cf.tar.gz` in bucket `axon-q-452456948477-20260915-021803`. Private input is `inputs/baseline-firefox-trace-20261010T054128Z/baseline-firefox-trace-inputs-v3-b9dd0c01917a.tar.gz`. Neither object is a published fixture or public-provider proof.

Before this documentation commit, preserved HEADs were root `b88fbd44b329584b19682bcac5dc0a1a909a3e1e`, canonical Axon `214df94d4859cfaa0ee2e7731634e1a9610e4b2b`, Kernel `7be1497496c013b95de809d5b39d351bdbcfd27f`, delta-rs `b9c16f1e0aa695fe209cd6feb23e570a27dc64e6`, and diagnostic `030853913c480dd7d2951382981d66eb1cf0e6ab`. The final documentation commit and handoff hash are recorded in `DELIVERY-SEAL.json`. Unrelated source, Finder files, Python caches, fixtures, targets, sealed phases and cloud receipts remain retained.

## Ordered continuation

1. **Baseline acceptance and matched performance:** use the raw trace for independent methodology-owner review of a defensible, complete memory rule; add meaningful regression coverage before admitting that rule. Then establish overhead/A-A, persistent-WebKit instrumentation, the 147-cell corpus (131 success / 16 failure), access/lifecycle dimensions and pilots. Obtain `BASELINE-ACCEPTANCE.json` before engine tuning or matched performance. A new bounded host session requires fresh authority; this diagnostic session is finished.
2. **Upstream pins and PR #135:** refresh exact base/head/pins and conflicts, prepare a concrete review packet; publishing or changing the PR remains separate authority.
3. **Page-index v2 public fixture qualification:** bind immutable public objects and actual artifacts, then run provider/correctness/performance gates under separately authorized provider work.
4. **Daxis/Arco external proof:** prepare exact independent fixture/identity/result packets and obtain the required external authority. No external message, publication or provider change was made here.

Brokered checkpoint discovery remains typed unsupported until its owner supplies bounded paging, execution-bound cursors and strong object-version identity. The unbounded list response remains unsuitable as discovery authority. The broader K2–K5 program remains separate from checkpoint functionality and this diagnostic.
