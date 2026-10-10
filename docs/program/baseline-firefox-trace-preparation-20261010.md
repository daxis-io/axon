# Linux Firefox diagnostic preparation: 2026-10-10

## Delivery scope

Source preparation is local DCO commit `3624f5f9880c51b39d4857b9f59a5dbdce419c71`, based on sampler commit `ad578cf1b1ff86954b69b9a781f9afefc88311f1`. The source change adds opt-in bounded pidfd tracing and rejects diagnostic evidence from qualification. It changes no engine, memory value/ownership rule, aggregate boundary, or performance policy.

The newly authorized Linux session completed preparation. It did not run Firefox: independent manifest review finished with 258.27 seconds remaining to job cutoff, below the required 300-second admission margin. The instance was stopped and verified stopped. This is preparation evidence, not a successful browser observation or baseline acceptance.

## Exact identities

| Item | Identity |
| --- | --- |
| Source commit | `3624f5f9880c51b39d4857b9f59a5dbdce419c71` |
| Sampler SHA-256 | `b6772efbfc47e9e44acf9e052980290f94e286aa6656475a75b70a310f560008` |
| Qualifier SHA-256 | `ee5eaf00e36e28a6219fe2afc76fa1f0ec03e4bb0177bb23defe9983f26700fd` |
| Reviewed repaired driver SHA-256 | `84e1cdeaaf08a32af057996d7cb2ff2a6c14f18426fefc84b806ec1d9fd4c685` |
| Frozen diagnostic manifest SHA-256 | `2b8e9c8207bec144f301e57f5486b7afe8eefe31b7fd4492dcd4b7dfbd5b1cc0` |
| Parent Firefox manifest SHA-256 | `546e0ff5aacd6006c55cc30aa1b1b696d5d460b3a7347cc6ec78e2c6094daa19` |
| Oracle Arrow SHA-256 | `60c699174197950d4f3cb673ab234c6caecc7f668ad77e62023b14125d30cc07` |
| Returned preparation archive SHA-256 | `41f8c192d66f3b8dc6fc2b983d06177bb9dd4fc3f646147a294cba556a5e2f90` |
| Returned archive bytes / verified payload files | 580,658 / 12 |
| Host | `i-0686fd90840b8a75d`, account `452456948477`, `us-east-2`, `m7i.2xlarge` |
| Host kernel | `Linux-7.0.0-1012-aws-x86_64-with-glibc2.39` |
| Retained volume | `vol-0cf8a51d8842e8fda`, encrypted, DeleteOnTermination false |
| Session stop / job cutoff | `2026-10-10T17:27:15Z` / `2026-10-10T17:19:15Z` |

The manifest enumerates 973 input identities and 11,302 runtime files, including the retained Node 22.17, pinned Python/Playwright/Firefox, complete dependency closure, immutable served probe-on dist, checkpoint-tail fixture and independent Arrow oracle. The manifest is a diagnostic parent for a future new attempt; its elapsed deadline must not be reused.

## Checks and retained failures

| Gate | Status | Evidence |
| --- | --- | --- |
| Final affected Linux tests | Passed: 50, no failures or skips | `preobserve-v2/linux-unit.log`, guard exit 0; real pidfd child-lifecycle test included |
| Source, repair and manifest review | Passed for preparation | independent reviewer `/root/checkpoint_correctness_review` |
| Account/host ownership, private bucket and stop guard | Passed | live readbacks and independent review |
| First preparation | Failed, retained | 49 passed / 1 inherited seal-test error: pinned Node missing from SSM PATH |
| Repair transport first submission | Failed, retained | outer Python parse error before directory creation or units; placeholder affected embedded usage text |
| Corrected preparation | Passed | new `-v2` owner, declared pinned Node PATH, exact driver hash, compiled transport wrapper |
| Firefox launch | Blocked | independent review completed below 300-second admission margin; zero Firefox observations |
| Process/host closure | Passed | no owned writers; instance verified stopped |
| Measurement-rule admission | Untested | requires real trace and vendor-kernel/methodology review |
| Overhead/A-A/matched performance/baseline acceptance | Blocked | prior Chromium study remains inconclusive; remaining corpus/instrumentation/pilot gates stay open |
| Release/publication/deployment | Untested | no push, PR mutation, publication or deployment |

The corrected driver reuses the parent manifest's declared Node PATH without dependency changes. Both host owners `/opt/baseline-firefox-trace-20261010T054128Z` and its `-v2` sibling remain retained. No failed receipt was overwritten. Unit output showing synthetic pairs is mocked unit evidence, not a live overhead campaign.

## Retained evidence

Evidence root:

`/Users/ethanurbanski/axon/.worktrees/canonical-native-wasm-stack/target/canonical-native-wasm-phase3/working-20260906T141347Z/full-stack-completion-20260914/baseline-resume-20261010T054128Z/authorized-run-20261010T065005Z/execution-20261010T165743Z`

Important receipts: `independent-stop-review.json`, `PREPARATION-REPAIR.json`, `TRANSPORT-REPAIR.json`, `independent-repair-review.json`, `independent-manifest-review.json`, `OUTPUT-AUTHORITY-BLOCK.json`, `OUTPUT-AUTHORITY-APPROVED.json`, `preobserve-v2/`, `host-preparation-receipts/`, and `STOPPED.json`.

Automatic approval review twice rejected additional output egress. The user then explicitly authorized generated manifests, source hashes, Linux test receipts, Firefox trace, IPC/HTTP captures and guard logs under private bucket `axon-q-452456948477-20260915-021803`, prefix `outputs/baseline-firefox-trace-20261010T054128Z/execution-20261010T165743Z/`. Source copies were omitted from the generated receipt exports. The input/archive and both rejected attempts remain documented.

## Next bounded action

`FRESH-SESSION-PACKET.json` prepares one new session with a fresh independently verified stop schedule and new owner `-v3`. Its only driver delta from reviewed v2 is the fresh owner path (SHA-256 `b2456b1023a92686fd1ce5e1730aaab39d44a5bb9b394d73ca50a71a8487b66e`). New cloud-session authority is required. Retire the completed guard only after stopped proof and retain its receipt. Preserve all old roots/manifests, rerun the affected Linux gate, independently review the new freeze before admission, then run at most one Firefox observation with no retry. The listed private-output authorization persists.

After a real trace, independently select a defensible measurement rule and validate overhead. Keep the remaining 147-cell baseline corpus, access/lifecycle dimensions, persistent WebKit instrumentation, A/A pilots and matched performance gates distinct. Upstream pins/PR #135, page-index-v2 public fixture qualification, and Daxis/Arco external proof remain later separate boundaries.
