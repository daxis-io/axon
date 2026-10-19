# Linux cgroup proposal: bounded host delivery

## Status

The corrected proposal passed strict GCC compilation, all **79 Linux tests with zero skips**, and two fresh Firefox observations against the retained, hash-bound browser artifact. Independent source, packet, startup and manifest reviews passed. Final evidence review is recorded in the execution packet.

This closes the Linux proposal mechanics run. Both `baseline_accepted` and `methodology_accepted` remain `false`. These are same-artifact A/A observations, not engine control/candidate measurements or overhead qualification. The earlier [local delivery](linux-cgroup-memory-local-delivery-20261014.md) remains historical evidence; its AWS authentication blocker was subsequently resolved.

## Local source commits

Branch: `qualify/baseline-cgroup-memory-20261013T050439Z`.

- `fe9fca344a91ecb9055dbc0fb44026c9b64b5726`: consume the native failure-pipe write result and retry `EINTR`, preserving the original bootstrap error. The regression compiles the actual production helper with strict flags.
- `36f55131731044b80e97e6904acff9a229f29bc9`: check removal topology using `nr_descendants` and `nr_dying_descendants`. Valid nonzero `nr_subsys_*` attachment counts no longer cause rejection. The regression still rejects either nonzero descendant count.

Both commits have Ethan Urbanski's DCO sign-off and remain local. The documentation commit is listed in `DCO-COMMITS.json` in the execution packet. No Rust source, dependency, lockfile or engine artifact was rebuilt for these harness fixes.

## Exact evidence and artifacts

Evidence parent, relative to `/Users/ethanurbanski/axon`:

```
.worktrees/canonical-native-wasm-stack/target/canonical-native-wasm-phase3/working-20260906T141347Z/full-stack-completion-20260914/
```

- Original sealed packet: `baseline-cgroup-memory-20261013T050439Z/`.
- Failed v1 compile and local compiler fix: `baseline-cgroup-memory-run-20261019T010612Z/`.
- Current execution packet: `baseline-cgroup-memory-v2-run-20261019T014443Z/`.
- Failed v2 native preparation: current packet's `prepare-proof/`.
- Successful v3 source and proof: current packet's `candidate-v3/`.

| Artifact | SHA-256 |
| --- | --- |
| v3 input archive, 244,126 bytes, 14 regular members | `9b0c1d7705ce83ec2522417df3018ceceadb4045af58874e6dddb50a2b422b12` |
| v3 source map, 13 entries including all five named unit modules | `bb10dfbcc42b16b5fa9c7dca04596d2b67623721752f847a82b0a75eded10ff5` |
| v3 host driver | `21bf29c84b799b081f9623d1d60838926516f52d8f1e236bf6ca1702af42e168` |
| Frozen host manifest | `f459d7e10a3e7b8e4850165215dde77de0f68ae1dbb69be40b16709e7c72d658` |
| Owned-parent ledger | `5ade53e887873a48fe01aece5b740b6399bd372bbb87cfe0e6cc0c3e1299c83f` |
| Fresh native launcher ELF | `afa44dcc0c6a2d578efc895d6bf806729e432f50e6c2463c2d5a2ccfbd88656a` |
| Preparation proof, 760,779 bytes, 66 regular members | `24de9e827374c380c3c4bb6e825f74e9f4706b1ae8335ce5d36f1bf9d8ad3315` |
| Final proof, 888,695 bytes, 129 regular members | `29dc9cd7f083493775e843780bade3a44273f6e6fcea71b8c97bd3bb8e6aaf02` |
| Browser-requested retained WASM, 77,013,059 bytes | `38212eaa13b1313c546afd2289d3d25aaca99ac3b033245350876645e6bb7c17` |
| Retained oracle IPC | `60c699174197950d4f3cb673ab234c6caecc7f668ad77e62023b14125d30cc07` |
| Both captured result IPC streams, 776 bytes each | `e2c74ba7ba3be679ca1898d827fadb4054574daa8c9ddd13843b758252a4e2eb` |

The manifest binds 995 input identities and 11,355 runtime entries. Both runs loaded the same WASM and coordinator/child-worker assets. This qualifies use of that retained artifact for proposal mechanics; it is not a fresh Rust/WASM build qualification.

The final export's 128-entry manifest was checked against every exported member. Each observation's status seal has 90 references: all 25 exported references match, while its 65 HOME/TMP cache references remain on the retained host volume and were deliberately excluded from transport. Do not describe the export as a copy of the whole host filesystem or every status-sealed byte.

Private transport used account `452456948477`, bucket `axon-q-452456948477-20260915-021803`, input prefix `inputs/baseline-cgroup-memory-20261013T050439Z/` and output prefix `outputs/baseline-cgroup-memory-20261013T050439Z/execution-20261019T014443Z/`. Final proof is under `v3/final-proof-29dc9cd7f083.tar.gz`. Owner, ACL, public-access block and absent bucket policy receipts were refreshed. Nothing was published.

## Results and gate status

| Gate | Status | Evidence / limit |
| --- | --- | --- |
| V1 strict Linux compile | **failed** | Preserved GCC `warn_unused_result` failure; no native or Firefox execution in v1 |
| V2 Linux preparation | **failed** | 67 tests, zero failures, two errors, zero skips: false removal rejection and missing named module; preserved unchanged |
| Corrected portable checks | **passed** | 61 tests, seven Linux/native skips; red/green topology regression retained |
| V3 packet closure and failure simulations | **passed** | All five named test modules packaged; six packet tests passed |
| V3 strict GCC build | **passed** | GCC 13.3.0, `-std=c11 -O2 -Wall -Wextra -Werror`; fresh source-bound ELF |
| V3 affected Linux suite | **passed** | 79/79, zero failures, errors or skips |
| Native containment, accounting and cancellation | **passed** | All six native cases: credentials/mount/FD/signal state, bad exec, exclusive UID, orphan descendant, pre-ACK peak boundary, repeated cancellation |
| Frozen manifest review | **passed** | Exact source/runtime/kernel/parent/binary closure reviewed before observation |
| Firefox local fixture mechanics | **passed** | Two fresh processes/profiles; each full ordered four-row relation and schema including nullability/metadata equals the frozen oracle using PyArrow 22.0.0 |
| Browser-only execution and terminal delivery | **passed** | One successful terminal per request, no late chunks, `executed_on=browser_wasm`, no fallback; HTTP asset hashes checked |
| Offline charge recomputation | **passed** | Both raw sample/marker/ACK receipts reverified locally from checked v3 module bytes; estimates match host receipts |
| Cleanup and host stop | **passed** | Both exact owned parents removed; no workload writers, matching cgroups or UID 65534 processes; host confirmed stopped at 01:57:13 UTC |
| Exact Ubuntu vendor-source semantics | **untested** | Running package and behavioral receipts are recorded; exact vendor source semantic review is outstanding |
| Memory methodology admission | **blocked** | Proposal remains fenced; vendor semantics and prescribed methodology/overhead acceptance are outstanding |
| Engine baseline, instrumentation overhead and matched performance | **untested** | No engine pair, overhead campaign or accepted measurement was produced |
| Fresh Chromium / persistent WebKit matrix | **untested** | This run is Linux Firefox mechanics only; the October 8 canonical matrix remains separate historical proof |
| Fresh public S3 / immutable provider fixture | **untested** | No new public-provider query or fixture qualification in this run |
| Release, publication and deployment | **untested** | No push, PR change, merge, fixture publication, IAM change, deployment or routing promotion |

The proposal metric is kernel cgroup charge, including charged anonymous, file-cache and kernel memory. Pages already charged outside the fresh cgroup remain outside it. RSS/PSS remain diagnostics; their unavailable values are not filled from this metric. The pre-ACK terminal read sets the peak boundary. Each Firefox receipt has 21 retained samples. The raw charged peaks are 2,009,935,872 and 2,133,434,368 bytes; these are proposal observations, not a performance comparison.

## Host bounds and preservation

The failed v1 session stopped through its fixed guard at 01:37:49 UTC. The separate correction session used the existing retained `m7i.2xlarge` host `i-0686fd90840b8a75d`, job cutoff 02:07:26 UTC and fallback stop 02:15:26 UTC: at most 30 minutes with eight minutes reserved for cleanup. The guard was not extended. The host was stopped early after export. Encrypted 160 GiB volume `vol-0cf8a51d8842e8fda` remains attached and retained, with `DeleteOnTermination=false`.

Current boot `81e3b461-2ec5-4f8b-a993-6a9bd887dca8` and kernel `7.0.0-1012-aws`, package `7.0.0-1012.12~24.04.1`, are bound by fresh preflight, kernel, controller and postflight receipts. `environment.json` is inherited control context with an older boot ID; it is not the current capacity or writer census.

All 15 original dirty paths, five retained heads/statuses and all 72 files in the original sealed packet were rechecked unchanged. Failed trials, old sealed packets, roots, fixtures, generated targets and cloud receipts were preserved. The reviewer generated five untracked Python cache files in the owned cgroup worktree; they are inventoried, retained and excluded from commits.

## Ordered continuation queue

1. Review the exact vendor-kernel charge semantics and admit or revise the memory methodology. Then run the prescribed instrumentation/overhead gates, full-stack engine baseline acceptance and matched performance with frozen sources and artifacts.
2. Refresh upstream pins and stale/conflicting PR #135 before preparing an integration or publication proposal.
3. Qualify page-index v2 against a public fixture with immutable provider identities.
4. Obtain Daxis/Arco external proof under its own provider authority.

The broader K2–K5 program remains separate. Brokered checkpoint discovery still requires the grant-service owner's bounded paging, execution-bound cursors and strong object-version identity. An unbounded object-list response is not checkpoint-discovery authority.
