# Worker recovery and shipping qualification

The registered #165 facade recovered from all six controlled I/O faults in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 on macOS. Each recovery ran another table's oracle on the **same worker and WASM instance**. Two additional synthetic fatal signals per browser required replacement. All six new workers returned the distinct table’s four oracle rows. The retained semantic module’s reference Brotli size exceeds the requested 6,291,456-byte Brotli budget by **4,053,565 bytes**. The production editor serves a different module.

## Recovery

The controlled HTTP server served the pinned #148 V2 multi-sidecar fixture at version 7. The recovery target was the partitioned fixture at version 3. It returned `(7,B,70), (8,B,80), (9,D,90), (10,D,100)` after all 18 recoverable faults and all six fatal-worker replacements, with IPC SHA-256 `57fdea43b90e457aa9daabef5c05aa9858287bfa2ca71dca0d397f5ef22bb3af`. PyArrow decoded the rows independently. Each query opens the requested table and registers its provider anew.

| Controlled read | Evidence in each candidate browser |
| --- | --- |
| Cancel during sidecar priming | The server parked two outstanding sidecar GETs. Both connections closed after the matching cancel message. The worker returned a cancelled terminal with zero IPC. |
| Cancel during a Parquet footer read | The server parked the final eight-byte footer GET. The connection closed and the worker returned a cancelled terminal with zero IPC. |
| Changed ETag | The server switched from `"v1"` to `"v2"` on a second range of the same URL, keeping the fixture bytes fixed. The parent returned rows. The candidate rejected the change. |
| Short 206 | The footer response advertised bytes 753–760 of 761 and sent seven bytes with Content-Length 7. The original qualification recorded a WASM trap on the parent. The lifecycle rerun injected the short response only into the guarded candidate. The candidate rejected the header mismatch before handing it to Parquet. |
| Ignored range | The server sent the entire object with status 200. The parent accepted the response. The candidate’s bandwidth policy requires a 206 for a range request and rejected the full-object 200. |
| Expired simulated grant | A synthetic query parameter allowed log reads. The server returned 403 for the first data range and the worker returned the storage error with zero IPC. |

A request with a nonempty, unique string `id` opts into serial execution, per-query response checks and a terminal `chunks: Uint8Array[]` transfer. Send `{mode: "cancel", id}` while I/O is outstanding. Only one request can register a table at a time. The worker remembers admitted IDs for its lifetime. It answers a concurrent or reused command with `rejected` and `requestedId`. Only the admitted command receives a terminal carrying `id`. Cancellation for a different ID leaves the current query running. Id-less callers retain their original `ipc` array.

A worker `error` or `unhandledrejection` retires the instance immediately, even when the binding promise stays pending. The active request owns one terminal carrying its ID and `unusable: true`. The worker restores fetch and aborts outstanding reads before posting that terminal. Further commands receive an unusable-instance rejection. The driver terminates it and creates a fresh worker before the next query.

Each browser received both synthetic signals during a parked footer read. The receipt records the aborted fetch signal, restored fetch function, closed connection, empty output and the replacement worker generation. Five isolated JS tests cover a binding that stays pending after emitting a partial chunk, repeated fatal signals, late settlement, a synthetic RuntimeError, command rejection and cancellation, and transfer of subarray and shared buffers. [Worker lifecycle tests](lifecycle.test.mjs)

Cancellation here covers pending browser fetches. Synchronous CPU-bound WASM has no cancellation point in this experiment. ETag consistency applies to repeated reads of the **same request URL within one query**. A listing ETag, a new signed URL or an origin without exposed validators provides no cross-read object-version assurance in this implementation. Ranged reads require readable Content-Range and Content-Length. The reads neither acquire nor refresh credentials.

### Id-less legacy corpus

| Entry | Passed | Coverage in Chromium, Firefox and WebKit |
| --- | ---: | --- |
| Registered | 162/162 | All 54 cases per browser |
| Stock | 150/162 | The malformed inline checkpoint and three missing-sidecar cases per browser rejected after open. Their oracles require rejection at open. |
| Bare | 3/3 | The runner defines one exact-version control per browser for this entry. |

The full stock sweep against the preceding PR head `e27767f` used the same stock WASM, SHA-256 `b8c30aaf7f3c03fe1176e8e019c91f27e34976bdbc698703669d29cd917fb196`. Across all 162 cases, verdicts, failure reasons, rows, IPC hashes, versions and reported Rust call sites matched the lifecycle revision.

## IPC and memory

Each browser ran a small count, three identical wide queries, then the same count. The wide query projected a sequence and eight padded string columns over 20,000 rows. PyArrow verified every column, row and sequence position. Both revisions returned three record batches, 5,627,208 IPC bytes and SHA-256 `74af7a53be25aaf01b7e3366f13439216811877fe94e76d681cf706f048a9d17` on every repetition. The scalar returned 5 in one batch, 456 bytes, SHA-256 `0ea31c10e670edea7372707a1368a50a00cb17f45b313e3bd045acf561e421e9`.

| Observation | Parent worker | Candidate worker with request ID |
| --- | ---: | ---: |
| Numeric array elements posted for a wide result | 5,627,208 | 0 |
| IPC ArrayBuffers transferred | 0 | 4 |
| Sender buffer lengths immediately after transfer | No transfer | 0, 0, 0, 0 |
| Median synchronous wide `postMessage` time, Chromium | 24.2 ms | 0.1 ms |
| Firefox | 128 ms | 0 ms at timer resolution |
| WebKit | 56 ms | 0 ms at timer resolution |

The callback already receives a JS-owned copy of the WASM bytes. The worker copies partial, shared, WASM-backed or repeated buffer views to preserve their exact visible bytes. On the measured path it keeps the original, independently owned buffers through query completion and transfers their ownership in one terminal message. The wide buffers held 2,304,704, 2,304,192, 1,018,304 and 8 bytes. It avoids the parent worker's per-chunk copy, contiguous join, numeric array and structured clone of that array. The receiver still owns the complete result. The harness encodes the received bytes for PyArrow after recording delivery time. The three timing samples per browser describe this run only.

In both revisions and all three browsers, exported `memory.buffer.byteLength` started at 6,684,672, reached 20,905,984 after the first count and then reached 23,265,280 in Chromium and WebKit and 27,131,904 in Firefox after the first wide query. It stayed there through the two repeats and final count. These measurements describe WASM linear-memory capacity. Neither these samples nor the transfer lengths measure live allocations, peak JS heap, browser/network buffers, browser-process RSS or garbage collection.

## Hosted reads and product entry

The proof page ran on loopback. Its browser issued an anonymous S3 ListObjectsV2 request to the repository's public `s3-browser-perf-v1` fixture and checked the 13 discovered names and sizes against the pinned manifest. The registered facade opened version 10 over HTTPS. All fetched log/checkpoint bodies matched the committed SHA-256 inventory. Each browser returned event ID `20000000001` from the same query. The worker observed four CORS-readable 206 responses totaling 56,238 bytes from one 10,242,424-byte Parquet file. The receipt includes each Range, Content-Range and exposed ETag. Only the requested subranges were read from that data file. The loopback fault cases used same-origin HTTP. [Pinned fixture](../../../apps/axon-web/public/fixtures/s3-perf/S3_ACCESS.md)

The deployed-editor qualification at PR head `e27767f` ran the bundled sample through the Run button, then the Connect → Object storage → AWS S3 flow discovered the public table. The sample returned category totals B/2/150 and D/2/190. The S3 lookup returned event ID `20000000001`. The three passing profiles each observed 11 HTTP 200 and six HTTP 206 responses from S3, including the public listing. [Production entry](https://axon.daxistech.io)

| Deployed browser profile | Bundled sample | S3 lookup | WASM identity evidence |
| --- | --- | --- | --- |
| Chromium, fresh ephemeral | Passed | Passed | Refetched the observed asset URL with matching ETag |
| Firefox, fresh ephemeral | Passed | Passed | Hashed the actual response body |
| WebKit, fresh persistent | Passed | Passed | Refetched the observed asset URL with matching ETag |
| WebKit, fresh ephemeral | Failed with `resource_exhausted` and `browser spill storage setup failed` | Not reached | Same observed asset URL and digest on refetch |

The deployed child imports `SandboxQuerySession` from `axon_web_wasm`. Its observed asset was `axon_web_wasm_bg-DS1nG66F.wasm`. The public build manifest identified the external-memory tier and omitted a source commit. The PoC's `facade_query` accepts a caller-supplied manifest and registers the ordinary Delta provider. The qualification harness supplies that manifest from the public listing. The editor has no entry for this PoC worker or its registered facade. Its browser resolver handles the sample fixture, local Delta and public object storage. The simulated 403 exercises failure and recovery only. Issuance, refresh and consumption of a brokered/private grant by this facade remain unqualified. [Deployed worker's source entry on this branch](../../../apps/axon-web/src/sandbox-query-child-worker.ts) · [Resolver](../../../apps/axon-web/src/services/browser-read-resolution.ts) · [Facade](../src/browser.rs)

## Identity and size

Brotli CLI 1.2.0, quality 11, was applied locally to the exact web-facing modules. These are reproducible WASM-only reference sizes. The measurements exclude JavaScript and do not establish a content encoding or wire byte count for the deployment. The proof used the retained semantic build with its stock bindings linked. This run performed no relinking or wasm-opt size experiment.

| Web-facing artifact | Raw bytes | Brotli bytes | Budget comparison | SHA-256 of raw bytes |
| --- | ---: | ---: | --- | --- |
| #165 semantic proof | 123,235,921 | 10,345,021 | 4,053,565 over | `a945559c7176b4e6d97c54bad7e3eee442d699c9e7844229a2f5a843727013bf` |
| Deployed external-memory build | 76,972,497 | 5,164,314 | 1,127,142 under | `b27cc7e96e95b6c33a1258dd83b2cf4ce1f886bc9bc9ce79ee7beb190566d73d` |

The respective Brotli SHA-256 values are `45db572b5ed696c6058a4193314252f6f62ff9225079084aaf0b257f4cba4cdc` and `8eb5ed404be1f253d6ab6abb6680fed67745eef79786103d85cc2b802a01ca79`. The proof page hashed its downloaded WASM before compiling the same bytes. The deployed receipt identifies the response or refetch used for each asset digest.

| Source or input | Identity |
| --- | --- |
| Axon parent / fixture commit | `77dedbd3dc46262b7b842535c1c6735cc9542e1d` / `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |
| Daxis delta-rs / Kernel | `fb524abf2c71227186560ea022fff78cc297c618` / `ce6b798ab6de5e508a219f44e4a9a26b59a61f94` |
| Semantic consumer lock SHA-256 | `66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3` |
| Semantic wasm-bindgen glue SHA-256 | `84a86d07f5f749153a19cddf5311508c6128b89267891c99611e2177afd783c0` |
| Parent / candidate worker SHA-256 | `33f9fc33b2741f5442e1fcf453eeef754accfc8696a74b6b784dd69cbbd04d84` / `5431fb6343c623921aa06d503d5ff5c81705f43d269cb13e82eb293b505322bd` |
| S3 manifest SHA-256 | `18d1c4c3b5e1ce78ce156ce51247a94a46e44401cad9688ec0d14ceaa01b6ab3` |

## Reproduction

From the reviewed checkout, use an isolated source and fixture directory. The commands below use the retained packages from the #165 worktree. The standalone scripts declare their Python dependencies. Node 25.4.0 ran the isolated JS tests. `--hosted` adds anonymous S3 discovery and a read to the deterministic browser checks. [Parent build](../README.md)

```sh
PKG=../roeap-core-browser-proof/.proof/pkg-semantic
STOCK=../roeap-core-browser-proof/.proof/pkg-stock-semantic
mkdir -p .proof
OUT=$(mktemp -d .proof/lifecycle-review-XXXXXX)
mkdir -p "$OUT/src/.proof" "$OUT/prior"
P="$OUT/src/poc/roeap-browser"
git archive HEAD poc/roeap-browser apps/axon-web/public/fixtures/s3-perf | tar -x -C "$OUT/src"
git archive 8d52f15dfd303e1dec500afc5fd4d3cc29d414e2 apps/axon-web/tests/fixtures | tar -x -C "$OUT/src/.proof"
git archive e27767fafe4aeae92750d3351ab277a0aff54c5a poc/roeap-browser/qualify.py poc/roeap-browser/worker.js | tar -x -C "$OUT/prior"
ln -s "$PWD/$OUT/src/.proof" "$OUT/prior/.proof"
shasum -a 256 "$P/worker.js" "$PKG/proof_bg.wasm" "$STOCK/proof_bg.wasm"

node --experimental-vm-modules --test "$P/qualification/lifecycle.test.mjs"
uv run --python 3.11 "$P/qualification/runtime.py" --pkg "$PKG" --baseline --out "$OUT/baseline.jsonl"
uv run --python 3.11 "$P/qualification/runtime.py" --pkg "$PKG" --hosted --out "$OUT/candidate.jsonl"
uv run --python 3.11 "$P/qualify.py" --mode registered --pkg "$PKG" --out "$OUT/legacy-registered"
uv run --python 3.11 "$P/qualify.py" --mode bare --pkg "$PKG" --out "$OUT/legacy-bare"
uv run --python 3.11 "$P/qualify.py" --mode stock --pkg "$STOCK" --out "$OUT/legacy-stock"
uv run --python 3.11 "$OUT/prior/poc/roeap-browser/qualify.py" --mode stock --pkg "$STOCK" --out "$OUT/prior-stock"
```

Both stock commands return 1 for the 12 cases above. Compare their case verdicts and IPC identities with:

```sh
for run in prior-stock legacy-stock; do
  jq -cs 'map([.browser,.case,.status,.reason,.wasm_sha256,.result.ipc_sha256,.result.rows,.result.version,.result.error,.result.rust_call]) | sort' \
    "$OUT/$run/cases.jsonl" > "$OUT/$run-comparison.json"
done
diff -u "$OUT/prior-stock-comparison.json" "$OUT/legacy-stock-comparison.json"
```

The [lifecycle receipts](lifecycle-receipts.tar.gz) contain the 21 safe parent and 69 candidate browser observations, five JS cases and all four legacy sweeps. The archive manifest binds each file to its SHA-256 and tested worker. The [original receipts](receipts.tar.gz) and [shipping commands at e27767f](https://github.com/daxis-io/axon/blob/e27767fafe4aeae92750d3351ab277a0aff54c5a/poc/roeap-browser/qualification/README.md#reproduction) retain the earlier deployment and size measurements. Inspect the terminal and replacement query with the command below.

```sh
tar -xOzf poc/roeap-browser/qualification/lifecycle-receipts.tar.gz candidate.jsonl |
  jq 'select(.case == "unhandledrejection" or .case == "replace-after-unhandledrejection")'
```
