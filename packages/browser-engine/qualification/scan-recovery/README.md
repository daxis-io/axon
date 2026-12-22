# Installed SDK scan and cancellation qualification

The installed preview returned the exact #165 candidate Arrow streams for both #173 scans in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0. It used 14.66× the candidate's data bytes for the selective scan. Cancellation during a payload read preserved the open table in all three browsers. In the seven-second footer hold, all three browsers reported a child drain timeout and lost the open table.

## Matched scan

The consumer installed the supplied tarball with npm in an empty directory, verified the installed files against the archive, and served its ESM entry and workers directly. The run used a new browser process, context, client, worker and loopback HTTPS origin for **each** of the 18 cases. Responses disabled HTTP caching. The installed child includes glue. The server recorded the SDK entry, manifest, coordinator, child and WASM loads and their body hashes for every case. The standalone glue file was verified on disk and had zero requests.

| Identity                           | SHA-256 or Git commit                                              |
| ---------------------------------- | ------------------------------------------------------------------ |
| Installed preview tarball          | `e9e853847891f69d50ffbc128eb449a7920af29adc956406b01692f6261bbe37` |
| Package source                     | `1a48a19fe25a09236d1c79864ad0b7370b837e61`                         |
| Loaded SDK entry                   | `5cfa8013d170a8e9be112ca2f3d475a9cf2963b9f303ba1f514ae0b848bd64e6` |
| Loaded coordinator                 | `bb265837cede4d35905225de8b93bf662a676e1946230630a9ce12d9eb489416` |
| Loaded child                       | `4bfd5ff14b1d5304ee32793067a34d1410018ac22884c26366aa23982a247283` |
| Loaded WASM                        | `ad2ed6d0da386307b2ff290716cb56fc43243721ae5d14add70d69d728de86a6` |
| #173 corpus and candidate receipts | `9169a48e73da664399395e80203146db5543fba2`                         |
| Regenerated scan-l manifest        | `eab6f112daa654a05ac1e9a345b9779cc2c261fb07a92c43fee731ab5f81d1f4` |
| #165 candidate WASM                | `a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf` |
| #171 recovery control              | `f3c45829c5226b747fdc35c9144d3eb69a40a275`                         |

The generator, fixture lock, replay and PyArrow 22 oracle come directly from the #173 commit. All 12 object identities and the original manifest matched. The host replayed checkpoint 1 (13,132 bytes) and commit 2 (178 bytes) on disk. Those are encoded input sizes, excluding fixture generation and oracle verification. The host passed the seven resulting adds with their actual stats and HTTPS URLs to `client.openDeltaTable('fixture', descriptor)`. The SDK registered version 2 under `s3://scale/scan-l`. File 0 was removed at v2 and file 8 was added at v3. Neither received a GET in any trial. The full oracle distinguishes the versions.

Both unparameterized requests used the original SQL, omitted the parameters field, and selected `browser_wasm`. Both produced one complete 1,416-byte Arrow stream with five Int64 columns. Only `n` is non-nullable. The SDK applied its default 501-row output page with offset zero and marked the one-row result complete.

```sql
SELECT count(*) AS n, sum(id) AS sid, sum(bucket) AS sb, sum(value) AS sv, sum(length(payload)) AS sp FROM fixture
```

The selective query appends ` WHERE id >= 2179072 AND id < 2180072`.

| Query     | PyArrow expected and observed row (n, sid, sb, sv, sp)     | IPC SHA-256 on both engines                                        |
| --------- | ---------------------------------------------------------- | ------------------------------------------------------------------ |
| Selective | 1000, 2179571500, 48915, 489723493, 16000                  | `5cae4b8033a072b76e3f875e369a8e22d3424f0fb6ffb05fa1d093f3c66c0d81` |
| Full      | 3670016, 8658652233728, 176160033, 1835742245110, 58720256 | `5f2b79c5557299008832887564b83f24b280c5b7d1371b403e968f6390dc0666` |

| Cold data reads | Installed GETs | Installed bytes | Candidate GETs | Candidate bytes |
| --------------- | -------------: | --------------: | -------------: | --------------: |
| Selective       |             43 |      10,093,371 |              5 |         688,555 |
| Full            |            245 |      80,564,550 |             77 |      80,633,416 |

For each of the six independent cold scans, setup served the SDK entry and asset manifest (two loads, 144,902 bytes). Open served the coordinator (29,298 bytes), child (52,323 bytes) and WASM (29,945,214 bytes), totaling 30,026,835 runtime asset bytes. Open issued zero table-data or Delta-log GETs. Every cold-scan data GET arrived during query and returned 206. On the selective scan, the SDK fetched two footer ranges from each of seven files. File 4 accounted for 31 GETs and 10,070,709 bytes, including its footer. Each other file cost two GETs and 3,777 bytes. SDK metrics reported seven row groups touched and one skipped in file 4. The candidate touched one group in one file. On the full scan the installed SDK issued 35 GETs per file and read all 56 row groups. It transferred 68,866 fewer bytes on the full scan.

The candidate counts come from #173's retained `r165|scan-l|{sel,full}|full|open` groups. They include the data cost of the full operation. Separately, the candidate issued four log requests totaling 13,786 bytes, including a missing hint. The installed descriptor path issued zero browser log GETs. The host owned version selection. These independent runs match objects, version, SQL, bindings and results. The installed cases record their browser versions individually. The pinned #173 campaign reports the same three versions under Playwright 1.57.0. Runtime, snapshot API, transport and cache setup differ. Elapsed time across engines was outside this comparison. [Candidate browser versions](https://github.com/daxis-io/axon/blob/9169a48e73da664399395e80203146db5543fba2/poc/roeap-browser/scale/README.md#L17) · [Pinned candidate evidence](https://github.com/daxis-io/axon/blob/9169a48e73da664399395e80203146db5543fba2/poc/roeap-browser/scale/evidence/deterministic.json)

## Recovery

Every recovery case opened the same v2 table once and started the known full scan. The server parked an exact query-phase GET on file 1. Only after the server observed the barrier did the consumer call `client.cancelQuery('scan')`. The correlated query promise rejected with `AxonWorkerError`, `execution_failed`, target `browser_wasm` and a cancellation event in every case. No cancelled request returned IPC or emitted an IPC chunk. Every cancellation settled within the five-second bound. Successful results reported `browser_wasm` and null fallback. Cancellation events reported a browser target and null fallback, and the SDK emitted zero fallback events. The Playwright context listener recorded zero external requests among requests it could see. Its coverage of nested-worker network traffic is incomplete.

The #171 facade worker closed its parked footer connection within four seconds of settlement and could reopen on the same worker. Its worker protocol and fixture differ from the installed SDK. This run uses its real footer barrier and closure deadline, then tests reuse of the already open SDK table. Here the server also records request arrival, bytes written before the barrier, peer closure, release, and the same client's selective follow-up. The follow-up uses the original registration without reopening. The host timed the interval from immediately before the Playwright call to `proof.cancel()` until it received the rejected query outcome. These times include browser scheduling and Playwright round trips. The table gives milliseconds in Chromium / Firefox / WebKit order.

| Held GET and release condition                                              | Host-observed settlement (ms) | Transport and same-table follow-up                                                                                                                                                                                                                                                   |
| --------------------------------------------------------------------------- | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Payload bytes 328120–1438057, before headers                                | 2.1 / 8.5 / 3.0               | All three peers closed before release. Zero body bytes written. All three follow-ups matched the selective oracle.                                                                                                                                                                   |
| Same payload range, after HTTP 206 and one body byte                        | 2.1 / 5.3 / 3.5               | All three peers closed before release. Exactly one body byte written. All three follow-ups matched.                                                                                                                                                                                  |
| Footer bytes 11518980–11518987, release after the four-second closure check | 40.3 / 3.2 / 6.7              | All three connections were still open. The server wrote eight bytes after release. Chromium and WebKit returned the correct follow-up. Firefox hit the five-second watchdog during the follow-up and lost the table.                                                                 |
| Same footer, retain barrier until seven seconds from cancel                 | 6.0 / 6.3 / 4.0               | All three connections survived the four-second check and closed around the watchdog (5.01 / 5.31 / 5.01 s), before release. Zero body bytes written. All three follow-ups reported session invalidation. A second request on each original client confirmed that `fixture` was gone. |

Each case created one public coordinator. Chromium and Firefox exposed child worker objects in Playwright, including the replacement generation. WebKit exposed only the coordinator object. Its watchdog case recorded the second child script load, a second WASM load, session invalidation and the missing open table. The nested worker's object identity is unavailable there. Each replacement fetched another child and WASM (29,997,537 runtime asset bytes). The receipts establish the four-second outcomes above. They do not establish the reason for the browser difference.

After the four-second release, the server completed the held eight-byte response. In the subsequent `followup` phase, Chromium and WebKit each served 50 data GETs / 10,108,471 bytes. Subtracting their independent cold selective traces leaves **seven GETs / 15,100 bytes**. Firefox served just those same seven GETs / 15,100 bytes in that phase. They comprise four 3,769-byte footer reads (files 1, 5, 6, 7) and three eight-byte trailer reads (files 5, 6, 7). The server tagged arrivals by phase and recorded body bytes written. The GETs carry no SDK query ID, so assignment to the cancelled scan versus its follow-up is unknown. The held connection's peer closure has a separate observation.

**Next engine change.** Make the query cancellation handle own the in-flight footer/bootstrap reads before `start_sql_stream` resolves. The proposed cause comes from the pinned source. The child assigns `active.stream` after awaiting that call, and its cancellation handler signals the optional stream. The coordinator returns the cancellation error and arms a watchdog. The receipts show the request, connection, worker loads and typed errors. They have no observation of the internal cancellation handle. Preserve the column-read behavior and use the seven-second footer control as the acceptance test. Require peer closure before release, original child retained, and the original table returns the selective hash. For scan efficiency the largest measured opportunity is the selective read of seven row groups for a predicate matching one. [Child stream creation](https://github.com/daxis-io/axon/blob/1a48a19fe25a09236d1c79864ad0b7370b837e61/apps/axon-web/src/sandbox-query-child-worker.ts#L267-L281) · [Child cancellation](https://github.com/daxis-io/axon/blob/1a48a19fe25a09236d1c79864ad0b7370b837e61/apps/axon-web/src/sandbox-query-child-worker.ts#L524-L528) · [Coordinator drain](https://github.com/daxis-io/axon/blob/1a48a19fe25a09236d1c79864ad0b7370b837e61/apps/axon-web/src/sandbox-query-worker.ts#L786-L803)

## Reproduce

Run the browser harness from a current checkout. If you already have the retained tarball, set `TGZ` to its absolute path and skip packaging. The tarball must come from the packer at the recorded package source `1a48a19fe25a09236d1c79864ad0b7370b837e61`, not from the current `pack.mjs`. Later packers rewrite the staged `package.json` and copy a newer README into the tarball, so they produce different bytes, and `run.py` rejects any tarball other than `e9e85384...`. Package from a detached worktree of that commit instead. Its `packages/browser-engine/pack.mjs`, `package.json` and `README.md` are the ones that produced the tarball. To reproduce it from CI, use an authenticated GitHub CLI with Actions read access, unzip, fnm and npm registry access for TypeScript 5.9.3. Both ZIPs come from Axon run 47704807133, attempt 1. Retained copies with these same digests also work if the Actions artifacts have expired. The packer verifies the ZIPs and uses the prebuilt WASM. The following packaging procedure reproduced the exact compressed tarball with the official Node 22.17.0 distribution and npm 11.4.2.

```sh
PKG=$(mktemp -d)
git fetch origin 1a48a19fe25a09236d1c79864ad0b7370b837e61
git worktree add --detach "$PKG/src" 1a48a19fe25a09236d1c79864ad0b7370b837e61
gh api repos/daxis-io/axon/actions/artifacts/16015152705/zip > "$PKG/prebuilt.zip"
gh api repos/daxis-io/axon/actions/artifacts/16016175197/zip > "$PKG/evidence.zip"
fnm install 22.17.0
(cd "$PKG/src" && fnm exec --using 22.17.0 npm exec --yes --package=npm@11.4.2 -- \
  node packages/browser-engine/pack.mjs \
  "$PKG/prebuilt.zip" 871bc1b7210b371fb177496d40d18df644d99c0d276181e2c54aca0d64182a87 \
  "$PKG/evidence.zip" 05cd5c8f421415b599ba920aa3c175cc37014b09c1e0d206a7305233d5af7aa9 \
  "$PKG/qualified")
git worktree remove "$PKG/src"
TGZ="$PKG/qualified/axon-browser-engine-0.1.0-preview.1.tgz"
```

Verify the compressed tarball before the browser run. The runner also checks this hash before installing the package offline. Use Python 3.11, uv, OpenSSL and the Playwright 1.57.0 browsers. The fixture server uses a disposable local HTTPS certificate. This runner is a historical exception because its source is sealed to evidence produced with Playwright 1.57.0. A rerun on a newer version requires new evidence.

```sh
printf '%s  %s\n' e9e853847891f69d50ffbc128eb449a7920af29adc956406b01692f6261bbe37 "$TGZ" | shasum -a 256 -c -
git fetch origin 9169a48e73da664399395e80203146db5543fba2
uvx --from playwright==1.57.0 playwright install chromium firefox webkit
Q=packages/browser-engine/qualification/scan-recovery
OUT=$(mktemp -d)/run
uv run --python 3.11 "$Q/run.py" "$TGZ" "$OUT"
```

The strict browser command exited **1** with 12 passing cases and six footer failures. It attempts all 18 cases and retains errors. Independently verify the committed evidence or reduce the fresh run after that exit.

```sh
python3 -B -m unittest discover -s "$Q" -p test_receipts.py -v
python3 "$Q/receipts.py" "$OUT" "$OUT/portable"
SCAN_EVIDENCE="$OUT/portable" python3 -B -m unittest discover -s "$Q" -p test_receipts.py -v
gzip -dc "$Q/evidence/requests.jsonl.gz" | jq -c 'select(.trial == "firefox-cancel-footer" and .held)'
```

The evidence audit requires exactly the failure messages supported by each hold and follow-up outcome. It checks the structured cancellations, events and asset generations and rejects independently mutated copies of all six footer receipts. Its green result describes the recorded evidence. The strict product trial retains its six failures. Inputs include all object hashes, descriptor stats, expected rows, candidate groups and executable harness hashes. Each case retains its own result, worker events, loaded asset hashes, barrier timeline and GET/byte totals. The compressed request stream retains method, phase, path, status, requested and returned ranges and body bytes per request. Full SDK events, separate HTTP traces, generated objects, install and original Arrow streams stay under the output directory.

| Portable receipt                                | SHA-256                                                            |
| ----------------------------------------------- | ------------------------------------------------------------------ |
| [inputs.json](evidence/inputs.json)             | `5e087397014e286fe63ea66d63510f9d7335d648ff91b6988135d3b4d4635e6f` |
| [cases.jsonl](evidence/cases.jsonl)             | `8dc1c817bcc256a324e28c0992bdc0156b1f8e77174a6298bd669dc9e75a1c2f` |
| [requests.jsonl.gz](evidence/requests.jsonl.gz) | `d5fadb9a8c1f4dcab43d00d8991d52cd32bb58cfda6354f1f6af8d0b882ca057` |
