# Hosted private Delta scale trial

On 2026-12-15 the opt-in editor passed Connect → Run against a protected preview and a private synthetic S3 table in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0. Each browser made 38 broker calls for selective reads and 68 for the full scan, including a separate cold Connect for each query. The broker measured S3 response bodies totaling 1,095,812 and 15,551,150 bytes.

This trial used Axon's first-party staging test broker (`mock_broker`). The default reader is unchanged. There was no production deployment, real-user rollout, Unity Catalog service or Databricks access.

## Identity and isolation

- The trial ran from Axon `ffbb18ae131206cbe1ba8378bd5594693e8de198` (#208), including #209 at `c98eca3fc1382395d7cf3cdc521a4b38b09e0f80` and #213 at `7e5e3776b09fe825f759e065a41599d9ef26b774`. The editor, crates, Cargo configuration, browser proof package and Vercel config matched clean build `93e6740f629ffc741b51283db1b25cdc9b019d79` with the private-Delta test directory excluded.
- [Opt-in CI run 48851089074, attempt 1, job 150216408290](https://github.com/daxis-io/axon/actions/runs/48851089074/job/150216408290) produced [artifact 16557508256](https://github.com/daxis-io/axon/actions/runs/48851089074/artifacts/16557508256). The downloaded ZIP matched SHA-256 `86df9069e255bf0826944dc99a39189653d934b789873491612d85e014da8256` and all 56 files matched the [#209 manifest](../checksum-package-93e6740/bundle-manifest.json).
- [Checksum artifact 16556843376](https://github.com/daxis-io/axon/actions/runs/48846212903/artifacts/16556843376) matched ZIP digest `8340924ebaab13e7e5570cf0439f0305f5a8398728f92e73ff6e069e17d2c347`. The [qualified package](../checksum-package-93e6740/provenance.json) retains Kernel `830cf001f807d5a9fc6a687061efc0319e7ab899` and Core `fb524abf2c71227186560ea022fff78cc297c618`. Kernel #13 merged into the #7 branch at `29692a032da393ff5befefaa9a84e71e93a08abc`. No repin or Rust rebuild occurred.
- [Provider readback](provider.json) showed six existing READY previews before the trial, all six plus `dpl_EXstv2H8kx56p2nGVTxLJGfgzPHb` afterwards, and zero aliases. The existing protected project and team issuer were reused. A separate us-east-2 stack `axon-private-editor-stg-20261215t1409z` owns the scale bucket, state table and preview role. Neither the earlier bucket nor its serving target was reseeded. The operator retained the stack and preview after the trial.
- Trial-only copies of the staging tools bound the previous preview and the new stack ID independently, substituted #213's pinned inventory and expected the two actual commits in the listing. The deployed broker tree matched `48e09d9bd5f820b47ffe900643503d5dfa83239c`. The [fixture](fixture.json) comes from the #148 scaffold at `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` and [#213 generator](../../../../apps/axon-web/tests/private-delta/scale_fixture.py). Uploads required an empty new bucket and conditional creation. The [verifier](verification.json) recorded 13 objects and equal inventory digests for the fixture, live bucket and broker config. The committed data lacks the individual ETags needed to recompute that digest. [One anonymous-access receipt](privacy.json) records 403 for both scoped listings and all 13 objects. It has no timestamp or second observation.
- Before broker login, the operator checked provider identity, preview protection, the origin and 58 routes with deployment protection access. The [HTTP verifier](verification.json) matched the served 5,199,934-byte Brotli body (`0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e`) and decoded 38,772,447-byte WASM (`3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019`). The runner repeated the route check before reading each project session. The same-origin plan returned 401 without a session.

## Results

The [editor flow](../../../../apps/axon-web/tests/private-delta/editor-flow.mjs) exercised Test connection, Discover tables, Connect catalog, workspace activation and the ordinary Run button. Both v6 and v7 listed commits 6 and 7 and read the v5 checkpoint and sidecar. V6 read the removal and skipped v7 and its new file. The selective query returned ID 57,343 at v6 and IDs 57,343 and 65,536 at v7. Reconnecting cleared the old grid. The v7 full scan returned `(65536, 2214559744, 14614528)` for row count, ID sum and total payload characters.

PyArrow 22.0.0 compared each successful normal Run's field names, order, nullability, physical types and values against the arithmetic and SHAKE-256 oracle, independent of Delta and Parquet reads. All 15 successful normal captures also matched the retained #213 streams byte for byte. Selective fields were nullable int64 and string_view. The aggregate had a required int64 count and two nullable int64 sums.

| Phase | Broker requests | Request B | Response B | S3 requests | S3 response B | Pre-footer B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Connect v7 | 6 | 88 | 53,203 | 6 | 54,547 | 0 |
| Selective Run | 32 | 344 | 1,040,705 | 32 | 1,041,265 | 963,642 |
| Scan Run | 62 | 344 | 15,496,043 | 62 | 15,496,603 | 15,418,980 |
| Connect + selective | 38 | 432 | 1,093,908 | 38 | 1,095,812 | 963,642 |
| Connect + scan | 68 | 432 | 15,549,246 | 68 | 15,551,150 | 15,418,980 |

The S3 columns come from the broker’s request traces, including paginated discovery. There is no independent S3 access log in the archive. S3 request bodies were empty. The same bytes pass through multiple layers. Both queries read eight footers. The selective query read pre-footer data in two files. The full scan covered every interval from offset 4 through the byte before each footer in all eight active files (32 row groups). The replay checks each interval for gaps and overlaps.

| Browser | Selective Connect / Run to Arrow, ms | Scan Connect / Run to Arrow, ms | Browser requests including static, selective / scan | Static reported B, selective / scan |
| --- | ---: | ---: | ---: | ---: |
| Chromium | 3,845 / 5,447 | 3,074 / 8,961 | 59 / 89 | 5,491,668 / 5,491,647 (partial) |
| Firefox | 4,195 / 4,921 | 4,666 / 9,636 | 57 / 87 | 10,689,990 / 10,689,990 |
| WebKit | 3,435 / 5,100 | 3,295 / 9,582 | 57 / 87 | 10,697,882 / 10,697,882 |

Each pair used a fresh browser and context. Browser counts include same-origin static requests and the broker. Each pair included one unclassified static 404. Playwright lacked three Chromium static body sizes per pair. Browser-reported sizes can reflect cache and protocol accounting. The measured broker and S3 bodies exclude headers, TLS, static assets, preflights, evidence collection and fixture setup. CDN and complete wire bytes are unavailable.

Connect elapsed time runs from navigation through the observed pin. Run elapsed time starts at the trusted click and ends when the page receives the single buffered Arrow result. There is no earlier streaming batch measurement. The driver collected evidence between phases. CPU trials in a separate session overlapped part of the Firefox and WebKit matrix. These are single observations. At a nominal 50 ms cadence Chromium's root and descendants peaked at 584,352 KiB during selective Run and 629,296 KiB during scan Run. The highest sampled phase was reconnect at 661,664 KiB. Shared pages can count twice and peaks can fall between samples. Firefox and WebKit RSS, JS heap and live WASM memory were unmeasured.

## Renewal and cancellation

In each browser, after a successful data read, generation one expired on `scale%part-08.parquet` at `[1927328, 1930156)`. Approval returned 206 on the identical range under generation two. Denial returned 403 for the replacement plan and published zero rows and zero Arrow messages. A subsequent Run in that flow returned the v7-only value for ID 65,536. Its receipt includes one matched grid row and the 648-byte Arrow result.

### What Cancel established

The UI accepted Cancel during a CPU-bound DataFusion invocation. All three editors entered the cancelled state, isolated the cancelled result and completed a fresh query. **The trial did not measure when CPU execution stopped or establish immediate preemption.**

The normal queries used the unmodified bundle. The separate CPU trial routed the worker entry point through a Playwright wrapper importing the shipped worker. Its [probe](../../../../apps/axon-web/tests/private-delta/cpu-cancellation.mjs) SHA-256 was `f2a8004c98398254212d0ba0fc5a1f117c171019cd2cfcb9c73ff5ffc53f32f6`. The completed control and cancelled Run used identical SQL, filtering to the v7-only ID and crossing it with 1,200,000 numbers using volatile UUID generation. The completed control delivered one 712-byte result, `(1200000, 3551154600000)`.

The active-compute evidence comes from the ordered worker events. In each browser the page received probe events for 17 completed Parquet range bodies, then repeated RNG probes. The WASM call stack at RNG count 24 matched the completed control. More probes arrived before the trusted click, without a return or result marker. The delay from witness delivery to click was shorter than the control’s interval from witness to return. These are asynchronous observations. The driver correlated broker operations after recovery.

| Browser | Last RNG count received by click | Click to cancelled terminal, ms | Driver click command to worker close notice, ms |
| --- | ---: | ---: | ---: |
| Chromium | 80 | 1.4 | 186.8 |
| Firefox | 40 | 2 | 62.4 |
| WebKit | 120 | 1 | 18.4 |

- On Chromium’s page clock, Cancel was clicked at 14,038.4 ms. The wrapper recorded the `terminate()` call at 14,038.6 ms just before forwarding it. The editor published its cancelled terminal at 14,039.8 ms. The page then received RNG probes through count 288. At 14,209.1 ms (+170.7 ms from the click), the probe channel delivered a return marker at count 293 and an internal 712-byte `worker-result` marker. The return marker runs in a microtask after synchronous WASM unwinds. The internal result marker precedes forwarding to native `postMessage`.
- On the separate driver clock, Chromium’s `clickCommandAt` was 21,642.7 ms and Playwright observed `workerClosed` at 21,829.5 ms. The close notification and the page’s termination call are distinct events. Firefox and WebKit recorded no return or internal result marker for the cancelled query.
- The page’s Worker listener delivered zero cancelled IPC messages through recovery. The grid observer recorded zero rows during the cancellation phase. Each recovery used a fresh worker and request in the same editor flow and delivered one v7 row matching the independently checked recovery IPC. This covers a subsequent authorized query, with no claim about reuse of the cancelled worker. The CPU receipts contain no independent recovery grid capture. The lifecycle frame arrays were empty even on successful runs, so replay uses delivered IPC and terminal events.
- The Chromium negative control logged the wrapper call but skipped native termination. There was no close notice during observation. The listener received the same 712-byte IPC as the completed control 166.4 ms after the cancelled terminal. This triggered the expected late-IPC failure and demonstrates the listener can detect a late delivery.

## Replay and custody

Run from the Axon root. The trial used Node 25.4.0. Offline replay and the CPU tests also passed with Node 22.17.0 and 20.19.4. Use the locked web dependencies, uv and Python 3.11 with PyArrow 22.0.0. A first install may need network access. The replay requires no staging access or WASM rebuild.

```sh
(cd apps/axon-web && npm ci)
d=docs/program/editor-private-delta/hosted-scale
(cd "$d" && shasum -a 256 -c SHA256SUMS)
node --test "$d/cpu-evidence.test.mjs"
node "$d/replay.mjs" | diff -u "$d/summary.json" -
```

The three gzip JSON files contain per-phase operations, request and memory observations, CPU events and base64 synthetic IPC. The replay recomputes [the summary](summary.json), validates ranges and renewals, reruns the independent scale oracle on the normal streams and checks the CPU witness, control digest, publication and recovery. The [CPU checks](cpu-evidence.mjs) verify the observed sequences in these captures. The browser-specific final probe counts describe this trial and can vary in a new run.

The sanitized files retain Vercel owner/team, project and deployment IDs, preview origin, OIDC subject, AWS stack and table names, synthetic paths and execution request IDs. They omit AWS account numbers, resource ARNs, bucket and table-root URLs, configuration hash, cookies, tokens and grant IDs. Receipt transport digests refer to original operator files.

For a new opt-in build, use [CI’s candidate workflow](../../../../.github/workflows/ci.yml) with `private_reader_candidate=true` on a ref at the intended source commit. CI uses Node 24 and builds the default distribution before the separate candidate. Verify the new artifact and manifest independently. Reproducing this trial’s exact bytes requires the pinned digests above. The standard small-fixture verifier expects a different inventory. The trial-only deployment and browser drivers remain with the operator.

### Operator attestations

AWS SSO required a fresh login. An initial seed precheck stopped while the stack was still creating, before any upload. The complete stack passed on retry. Local MinIO trials ran in both query orders plus separate small and scale CPU controls. Hosted normal and CPU matrices each passed on the first attempt. The expected negative control used its own session. [Browser session receipts](sessions.json) report three successful revocations and the HTTP verifier reports two more. The [operator’s export summary](export-summary.json) attests to five revoked sessions and 1,056 operations including setup and verification. Replay counts 1,011 operations across 39 retained executions. The operator matched those records against the private export. The full export stays outside Git, so replay cannot independently repeat that comparison.
