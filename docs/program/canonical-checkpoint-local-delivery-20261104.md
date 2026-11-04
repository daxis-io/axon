# Canonical checkpoint local delivery — November 4, 2026 UTC

The canonical checkpoint browser slice is delivered as a local review candidate. The November 4
UTC final run passed its complete functional envelope, including browser-file identity checks.
The earlier H4 run remains failed; its receipt was preserved and was not promoted to a pass.

Kernel owns checkpoint selection/materialization; Axon owns browser access, budgets,
cancellation, registration, and result delivery. Failed or cancelled same-name replacement keeps
the prior table usable until replacement commits. Brokered discovery stays typed unsupported
pending bounded paging, execution-bound cursors, and strong object-version identity from its
owner. No `active_files` shortcut or parallel replay engine was added.

## Source and artifact identities

| Item | Exact identity |
| --- | --- |
| Preserved root | `b88fbd44b329584b19682bcac5dc0a1a909a3e1e`, `harness/codex-team-integration` |
| Axon candidate | `214df94d4859cfaa0ee2e7731634e1a9610e4b2b`; lifecycle source `0d9501b521752dc0fa8a169333c55d9fd359149b` |
| Kernel candidate | `f08a97442b4a67c9d9252d776cacc6bce1e50227` |
| Calibration preparation | `cb7b8da997de1e479d0492134e6a043d20823071`, `1a4807b7d540dbda38f06c36b1be56237b8b0177` |
| Compiled source manifest | `1b3b23afcc81f3236392030d6f96a894e4daf6168db3a5288d3fd2ef6d46434c` |
| Generated/served WASM, 95,561,904 bytes | `67eaa9fe90a6c25e6fc6fcba1744160ae756189e0b4549fc1ea4064e56fc1bd0` |
| Generated JavaScript | `e0ed9081a346ba7169a6a66dd81c7463325f337579552fb8bcfc2cc82d89564f` |
| Retained failed H4 proof archive | `5f8c948013f486058f2638b9cf5d9e181cb946ed6352d156a8e55e19dc481bad` |
| Executed read-only audit N1 archive | `51005c9ce471c7fc17860645ddc82b22c013d79ca520fd1b46541bae80055db6` |
| Audited 706-file post-frame | `59f6dd597d39f151121f4e10be6f49eec54636097cb6637afdef348c6b6dc564` |
| Retained unexecuted F2 source archive | `421cd63361e21467ed4bb7ef2cb19aa549e04ecc0e2da5a28e982b67079bd7d2` |
| Executed final R source archive | `ab9285d3e0094677e90bf4a71f386783d0dfe58be80967ee3acd516e9da004e1` |
| Final R proof archive, 729,128 bytes | `e21a5b1923ee40bfbfbe093f731b77359d523cfcbb380340a9793a24972dcb30` |
| Final R frontend artifact manifest | `f29a7f8f4ab587954a3b366069c0fde509050b9a1bcad3364287f02240a2ff55` |

The tested composition is the exact manifest, including the retained worker overlay and the
existing `vite/client` type configuration from the calibration worktree. It is not qualification
of a bare branch head. The isolated frontend type fix changes only the types list; the retained
R6 TypeScript failure and its local red/green receipt remain intact.

Kernel `f08a9744` returns typed `MissingVersion` for missing version zero and internal gaps in
JSON-only histories. Duplicate, out-of-order, and out-of-range identities remain malformed;
checkpoint-present histories retain the existing Kernel selection path. The seven-case public
snapshot regression passed after four intended failures against the preimage.

The standalone lock repair `c95b1e036f35f7c5c7031f06e31cb012a86b67f4` added unused-patch
metadata only, with zero selected-package changes. Current root/executor lock hashes remain
`5d31d6ea0ea57339e9642be0f3dada6753e75fdfeb361c1bfb310538bc3f0fa2` and
`55809dfc595c9bd1a97be89109e26b0aac0bb520dda46706560f27866beeaccd`.
The original failed `--locked` receipt is retained. No dependency upgrade was made.

## Gates

| Gate | Status | Evidence and limits |
| --- | --- | --- |
| Affected Kernel/executor native checks | Passed, retained exact-source proof | Fourteen receipts: thirteen passed and one expected red; green JSON regression 7/7; checkpoint and executor filters passed |
| Kernel Clippy/docs and changed-file format | Passed, retained exact-source proof | `-D warnings`, docs, and targeted nightly formatting |
| Whole-package formatting | Failed | Retained unrelated import grouping in `kernel/src/engine/arrow_expression/tests.rs`; not included in this change |
| WASM and frontend | Passed | Retained unchanged-source WASM/bindgen artifact verified by hash; R ran fresh locked npm, typecheck and Vite build. No Rust rebuild in this continuation |
| Final R local fixture functionality | Passed | 51/51: 17 Chromium, 17 Firefox, 17 persistent WebKit; zero skips/flakes |
| Final R independent IPC oracle | Passed | PyArrow 22 decoded 93 results: ordered rows, schema, nullability, browser execution and no fallback |
| Final R errors/cancellation/recovery | Passed | Required histories without earlier JSON; V1 multipart/V2 inline/sidecars; exact/Latest; partitions; missing/corrupt/replaced objects; cancellation, late-result rejection and prior-table recovery |
| Final R public S3 functionality | Passed | Chromium and Firefox each 1/1; ordered rows `[7,B,70]`, `[8,B,80]`, `[9,D,90]`, `[10,D,100]`; no runtime errors/fallback |
| H4 enclosing browser envelope | Failed | Browser directory differed after execution; do not relabel this receipt |
| N1 browser identity diagnosis | Passed | Executed November 4 UTC; exact delta recovered and private transport verified |
| Final R enclosing served-browser envelope | Passed | All stages, source/npm/Vite invariance, and complete browser-frame equality passed |
| Final R browser frame and copy provenance | Passed | 690 regular files, 16 symlinks, 47 directories; exact source/destination set/type/mode/size/hash/link comparison; raw and validated post-frames retained and hash-bound |
| Final R host package inventory / compute shutdown | Passed | Package inventories byte-identical; provider verified stopped at 03:52:47 UTC |
| Independent correctness review | Passed | No material source/evidence finding; read-only final review retained in R/INDEPENDENT-FINAL-REVIEW.md |
| Earlier F2 envelope | Untested | Authority-blocked/expired packet remains unexecuted; replaced by fresh explicitly authorized R operation |
| Brokered discovery support | Blocked | Owner contract required |
| Immutable public-provider fixture provenance | Untested | Functional queries do not establish a complete immutable provider object/version inventory |
| Both baseline comparisons / matched calibration | Untested | Preparation exists; no closed four-artifact comparison or matched observations |
| Memory-methodology admission | Blocked | Calibration first; owner decision rule is not frozen |
| Full-stack acceptance / K2–K5 / matched performance | Untested | Separate program |
| Release / publication / deployment / production routing | Untested | No promotion boundary crossed |

## Recovered browser delta and completed rerun

N1 compared the retained H4 browser tree against its 705-file pre-run manifest. The only
addition is `firefox-1497/firefox/.parentlock`: a regular zero-byte 0644 file, SHA-256
`e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855`, without execute bits.
No original file bytes or link targets changed, and no original path disappeared. This identifies the equality failure; it does not
turn H4 into a pass; R established its own outcome independently.

The reviewed F2 harness, executed in R, copies all five audited runtime directories into a new owned root and treats the complete
706-file post-frame, including `.parentlock`, as required input. It verifies the exact normalized
entry set, type, mode, size, hash, and link target before/after copying; confines symlinks before
reading targets; and retains the source tree unchanged. It excludes no marker or runtime file.
The new profiles, Vite cache, frontend output, and proof outputs are isolated.

After execution, R first persists a safe lstat/readlink-only raw census, including missing roots
and unsafe entries, without reading file data or following directory symlinks. It then persists
the validated full frame before enforcing strict equality. The prior driver reproduces red for
lost post-run evidence; 27 optimized packet checks now pass, including ordinary mutations,
escaping/broken/directory symlinks, FIFO, missing root, and exact runtime copying. Six shutdown
checks and eleven controller fault checks pass. R required no browser or OS-package install. The complete 706-file input, including `.parentlock`, stayed unchanged across the new tests.

## Evidence, authority, and preservation

Evidence root in this Axon worktree:

`target/canonical-native-wasm-phase3/working-20260906T141347Z/full-stack-completion-20260914/baseline-matched-calibration-20261024T180331Z/`

Relevant packets are `repair-build-v3d/NATIVE-PROOF-READONLY.json`,
`fresh-browser-r6/TYPECHECK-RED-GREEN.json`, `host-browser-final-v4/returned-proof/`,
`browser-identity-audit-20261104T0223Z/returned-proof/`, and
`checkpoint-browser-final-20261104T0238Z/` (unexecuted) and
`checkpoint-browser-final-20261104T0345Z/` (executed). R includes its source tar/manifest, frozen
operation, SSM request, controller, self-checks, startup review, transported proof, and final
verification receipts. `FINAL-EVIDENCE-VERIFIED.json`, `COPY-AND-PUBLIC-VERIFIED.json`, and
`PUBLIC-NO-FALLBACK-VERIFIED.json` bind the current result.

R ran under a new independently reviewed AWS stop schedule, verified guest timer, transient
systemd services with control-group cleanup, and controller cleanup. Its fixed provider deadline
was 04:15:27 UTC; AWS verified VM `i-0686fd90840b8a75d` stopped earlier at
`2026-11-04T03:52:47.227638+00:00`. The one-time guard can only stop this VM and cannot start
compute. The retained EBS volume and private S3 evidence remain allocated and billable.

Automatic approval review had rejected the earlier F2 Scheduler changes. The user then explicitly
instructed execution immediately after the Scheduler-specific approval request. R used a fresh
30-minute deadline and existing stop-only role; the completed N1 guard was disabled only while
the VM was stopped and the new guard verified. No IAM policy or network changes were made.
Expired and rejected packets remain intact. New host operations require fresh live guard review;
never reuse a prior operation's guard or extend its deadline.

Root Finder changes, the unrelated Axon OPFS test, five calibration pyc files, all failed trials,
fixtures, generated targets, and sealed evidence are preserved. Their inventoried dirty bytes
still match. No cleanup was performed. Unrelated local Cargo writers were observed; this
continuation performed no local Rust build. No push, PR mutation, merge, publication or
deployment occurred.

GitHub main refreshed November 4 remains `a04309bbc447214e618f2344c96c67218c3207a1`.
PR #135 remains open/conflicting, base `f67d6b7c6bbf4799f8df1846ec499b99e1d7e214`,
head `aa9286e70bdb8a7ed9a9a44cc70d4f9babb0e41f`.

## Ordered continuation queue

1. Full-stack baseline acceptance, both selected calibration comparisons, then matched end-to-end performance and K2–K5.
2. Upstream fork acceptance/pins and disposition of stale/conflicting PR #135.
3. Page-index v2 public-fixture qualification with immutable provider identities.
4. Daxis/Arco external-engine proof under its own provider/deployment authority.
