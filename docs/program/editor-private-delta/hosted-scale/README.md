# Hosted private Delta scale trial

On 2026-12-15 the opt-in editor passed Connect → Run against a protected preview and a private synthetic S3 table in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0. Each browser made 38 broker calls for selective reads and 68 for the full scan, including a separate cold Connect for each query. The corresponding S3 response bodies totaled 1,095,812 and 15,551,150 bytes.

This trial used Axon's first-party staging test broker (`mock_broker`). The default reader is unchanged. There was no production deployment, real-user rollout, Unity Catalog service or Databricks access.

## Identity and isolation

- The trial ran from Axon `ffbb18ae131206cbe1ba8378bd5594693e8de198` (#208), including #209 at `c98eca3fc1382395d7cf3cdc521a4b38b09e0f80` and #213 at `7e5e3776b09fe825f759e065a41599d9ef26b774`. The editor, crates, Cargo configuration, browser proof package and Vercel config matched clean build `93e6740f629ffc741b51283db1b25cdc9b019d79` with the private-Delta test directory excluded.
- [Opt-in CI run 48851089074, attempt 1, job 150216408290](https://github.com/daxis-io/axon/actions/runs/48851089074/job/150216408290) produced [artifact 16557508256](https://github.com/daxis-io/axon/actions/runs/48851089074/artifacts/16557508256). The downloaded ZIP matched SHA-256 `86df9069e255bf0826944dc99a39189653d934b789873491612d85e014da8256` and all 56 files matched the [#209 manifest](../checksum-package-93e6740/bundle-manifest.json).
- [Checksum artifact 16556843376](https://github.com/daxis-io/axon/actions/runs/48846212903/artifacts/16556843376) matched ZIP digest `8340924ebaab13e7e5570cf0439f0305f5a8398728f92e73ff6e069e17d2c347`. The [qualified package](../checksum-package-93e6740/provenance.json) retains Kernel `830cf001f807d5a9fc6a687061efc0319e7ab899` and Core `fb524abf2c71227186560ea022fff78cc297c618`. Kernel #13 merged into the #7 branch at `29692a032da393ff5befefaa9a84e71e93a08abc`. No repin or Rust rebuild occurred.
- [Provider readback](provider.json) showed six existing READY previews before the trial, all six plus `dpl_EXstv2H8kx56p2nGVTxLJGfgzPHb` afterwards, and zero aliases. The existing protected project and team issuer were reused. A separate us-east-2 stack `axon-private-editor-stg-20261215t1409z` owns the scale bucket, state table and preview role. Neither the earlier bucket nor its serving target was reseeded. The stack and preview remain available.
- Trial-only copies of the staging tools bound the previous preview and the new stack ID independently, substituted #213's pinned inventory and expected the two actual commits in the listing. The deployed broker tree matched `48e09d9bd5f820b47ffe900643503d5dfa83239c`. The [fixture](fixture.json) comes from the #148 scaffold at `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` and [#213 generator](../../../../apps/axon-web/tests/private-delta/scale_fixture.py). Uploads required an empty new bucket and conditional creation. All 13 key, size and ETag tuples matched the broker and generated inventory. [Anonymous requests](privacy.json) for both scoped listings and every object returned 403 before and after the trial.
- Before broker login, the operator checked provider identity, preview protection, the origin and 58 routes with deployment protection access. The [HTTP verifier](verification.json) matched the served 5,199,934-byte Brotli body (`0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e`) and decoded 38,772,447-byte WASM (`3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019`). The runner repeated the route check before reading each project session. The same-origin plan returned 401 without a session.

## Results

The [editor flow](../../../../apps/axon-web/tests/private-delta/editor-flow.mjs) exercised Test connection, Discover tables, Connect catalog, workspace activation and the ordinary Run button. Both v6 and v7 listed commits 6 and 7 and read the v5 checkpoint and sidecar. V6 read the removal and skipped v7 and its new file. The selective query returned ID 57,343 at v6 and IDs 57,343 and 65,536 at v7. Reconnecting cleared the old grid. The v7 full scan returned `(65536, 2214559744, 14614528)` for row count, ID sum and total payload characters.

PyArrow 22.0.0 compared every normal Run's field names, order, nullability, physical types and values against the arithmetic and SHAKE-256 oracle, independent of Delta and Parquet reads. All 15 successful normal captures also matched the retained #213 streams byte for byte. Selective fields were nullable int64 and string_view. The aggregate had a required int64 count and two nullable int64 sums.

| Phase | Broker requests | Request B | Response B | S3 requests | S3 response B | Pre-footer B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Connect v7 | 6 | 88 | 53,203 | 6 | 54,547 | 0 |
| Selective Run | 32 | 344 | 1,040,705 | 32 | 1,041,265 | 963,642 |
| Scan Run | 62 | 344 | 15,496,043 | 62 | 15,496,603 | 15,418,980 |
| Connect + selective | 38 | 432 | 1,093,908 | 38 | 1,095,812 | 963,642 |
| Connect + scan | 68 | 432 | 15,549,246 | 68 | 15,551,150 | 15,418,980 |

The broker captured S3 requests and response bodies, including paginated discovery. S3 request bodies were empty. The same bytes pass through multiple layers. Both queries read eight footers. The selective query read pre-footer data in two files. The full scan covered every interval from offset 4 through the byte before each footer in all eight active files (32 row groups). The replay checks each interval for gaps and overlaps.

| Browser | Selective Connect / Run to Arrow, ms | Scan Connect / Run to Arrow, ms | Browser requests including static, selective / scan | Static reported B, selective / scan |
| --- | ---: | ---: | ---: | ---: |
| Chromium | 3,845 / 5,447 | 3,074 / 8,961 | 59 / 89 | 5,491,668 / 5,491,647 (partial) |
| Firefox | 4,195 / 4,921 | 4,666 / 9,636 | 57 / 87 | 10,689,990 / 10,689,990 |
| WebKit | 3,435 / 5,100 | 3,295 / 9,582 | 57 / 87 | 10,697,882 / 10,697,882 |

Each pair used a fresh browser and context. Browser counts include same-origin static requests and the broker. Each pair included one unclassified static 404. Playwright lacked three Chromium static body sizes per pair. Browser-reported sizes can reflect cache and protocol accounting. The measured broker and S3 bodies exclude headers, TLS, static assets, preflights, evidence collection and fixture setup. CDN and complete wire bytes are unavailable.

Connect elapsed time runs from navigation through the observed pin. Run elapsed time starts at the trusted click and ends when the page receives the single buffered Arrow result. There is no earlier streaming batch measurement. The driver collected evidence between phases. CPU trials in a separate session overlapped part of the Firefox and WebKit matrix. These are single observations. At a nominal 50 ms cadence Chromium's root and descendants peaked at 584,352 KiB during selective Run and 629,296 KiB during scan Run. The highest sampled phase was reconnect at 661,664 KiB. Shared pages can count twice and peaks can fall between samples. Firefox and WebKit RSS, JS heap and live WASM memory were unmeasured.

## Renewal and cancellation

In each browser, after a successful data read, generation one expired on `scale%part-08.parquet` at `[1927328, 1930156)`. Approval returned 206 on the identical range under generation two. Denial returned 403 for the replacement plan and published zero rows and zero Arrow messages. A subsequent Run recovered the v7-only value in the same editor.

The separate CPU variant served a Playwright-routed worker wrapper importing the shipped worker. Its [probe](../../../../apps/axon-web/tests/private-delta/cpu-cancellation.mjs) SHA-256 was `f2a8004c98398254212d0ba0fc5a1f117c171019cd2cfcb9c73ff5ffc53f32f6`. The probe changed the worker entry point. The normal queries used the unmodified bundle. Each control and cancelled query filtered to the v7-only ID and crossed it with 1,200,000 numbers using volatile UUID generation. The control returned `(1200000, 3551154600000)`. The witness matched 17 completed Parquet bodies to the broker traces and the 24th RNG call's WASM frames to the completed control before Cancel. The staging driver correlated the records after recovery and checked pre-click worker body events. It could not synchronously sample remote operation counts at the click.

All three had one cancelled terminal, no late page IPC, frames or grid rows and a successful fresh query. Click to terminal took 1.4 / 2 / 1 ms in Chromium / Firefox / WebKit. Chromium's internal 712-byte result marker arrived about 171 ms after Cancel. This qualifies editor isolation only. It leaves engine stop time unknown. The intentional Chromium run without termination failed the late-IPC assertion with one 712-byte delivery 166.4 ms after the cancelled terminal.

## Replay and custody

Run from the Axon root with Node 25.4.0, the locked web dependencies, uv and Python 3.11. No staging access is needed.

```sh
(cd apps/axon-web && npm ci)
d=docs/program/editor-private-delta/hosted-scale
(cd "$d" && shasum -a 256 -c SHA256SUMS)
node "$d/replay.mjs" | diff -u "$d/summary.json" -
```

The three gzip JSON files contain per-phase operations, request and memory observations, CPU events and base64 synthetic IPC. The replay recomputes [the summary](summary.json), validates ranges and renewals, reruns the independent scale oracle on the normal streams and checks the CPU witness, control digest, publication and recovery. The verifier copy omits account-specific resource identifiers and the configuration hash. Receipt transport digests refer to the original operator files.

AWS SSO required a fresh login. An initial seed precheck stopped while the stack was still creating, before any upload. The complete stack passed on retry. Local MinIO trials ran in both query orders plus separate small and scale CPU controls. Hosted normal and CPU matrices each passed on the first attempt. The expected negative control used its own session. The [operator export](export-summary.json) recorded all five sessions revoked, including the two verifier sessions. Its 1,056 operations include setup and verification. All 1,011 operations across the 39 retained executions matched the exported records exactly. Operator files and raw service records remain outside Git.
