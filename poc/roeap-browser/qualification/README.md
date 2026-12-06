# Worker recovery and shipping qualification

The registered #165 facade recovered from all six I/O faults in Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0 on macOS. Each recovery ran another table's oracle on the **same worker and WASM instance**. The semantic module exceeds the requested 6,291,456-byte Brotli budget by **4,053,565 bytes**. The production editor serves a different module.

## Recovery

The controlled HTTP server served the pinned #148 V2 multi-sidecar fixture at version 7. The recovery target was the partitioned fixture at version 3. It returned `(7,B,70), (8,B,80), (9,D,90), (10,D,100)` after every fault, with IPC SHA-256 `57fdea43b90e457aa9daabef5c05aa9858287bfa2ca71dca0d397f5ef22bb3af`. PyArrow decoded the rows independently. Each query opens the requested table and registers its provider anew.

| Controlled read | Evidence in each candidate browser |
| --- | --- |
| Cancel during sidecar priming | The server parked two outstanding sidecar GETs. Both connections closed after the matching cancel message. The worker returned a cancelled terminal with zero IPC. |
| Cancel during data scan | The server parked a Parquet range GET. The connection closed and the worker returned a cancelled terminal with zero IPC. |
| Changed ETag | The server switched from `"v1"` to `"v2"` on a second range of the same URL, keeping the fixture bytes fixed. The parent returned rows. The candidate rejected the change. |
| Short 206 | The footer response advertised bytes 753–760 of 761 and sent seven bytes with Content-Length 7. The parent trapped in WASM in all three browsers. The candidate rejected the header mismatch before handing it to Parquet. |
| Ignored range | The server sent the entire object with status 200. The parent accepted the response. The candidate rejected it before reading the body into WASM. |
| Expired simulated grant | A synthetic query parameter allowed log reads. The server returned 403 for the first data range and the worker returned the storage error with zero IPC. |

A request with a unique string `id` opts into serial execution, per-query response checks and a terminal `chunks: Uint8Array[]` transfer. Send `{mode: "cancel", id}` while I/O is outstanding. The worker waits for the Rust call to settle before it accepts a replacement. Requests from the existing #165 runner omit `id` and receive their original `ipc` array. The registered, stock and bare controls for `checkpoint-tail-version-6` all passed in the three browsers.

Cancellation here covers pending browser fetches. Synchronous CPU-bound WASM has no cancellation point in this experiment. The header checks compare observed ETags within one query and require readable Content-Range and Content-Length for ranged reads. An origin that omits validators provides no object-version assurance. The reads neither acquire nor refresh credentials.

## IPC and memory

Each browser ran a small count, three identical wide queries, then the same count. The wide query projected a sequence and eight padded string columns over 20,000 rows. PyArrow verified every column, row and sequence position. Both revisions returned three record batches, 5,627,208 IPC bytes and SHA-256 `74af7a53be25aaf01b7e3366f13439216811877fe94e76d681cf706f048a9d17` on every repetition. The scalar returned 5 in one batch, 456 bytes, SHA-256 `0ea31c10e670edea7372707a1368a50a00cb17f45b313e3bd045acf561e421e9`.

| Observation | Parent worker | Candidate worker with request ID |
| --- | ---: | ---: |
| Numeric array elements posted for a wide result | 5,627,208 | 0 |
| IPC ArrayBuffers transferred | 0 | 4 |
| Sender buffer lengths immediately after transfer | No transfer | 0, 0, 0, 0 |
| Median synchronous wide `postMessage` time, Chromium | 25.3 ms | 0.1 ms |
| Firefox | 116 ms | 0 ms at timer resolution |
| WebKit | 48 ms | 0 ms at timer resolution |

The callback already receives a JS-owned copy of the WASM bytes. The new path keeps those buffers through query completion and transfers their ownership in one terminal message. The wide buffers held 2,304,704, 2,304,192, 1,018,304 and 8 bytes. It avoids the parent worker's per-chunk copy, contiguous join, numeric array and structured clone of that array. The receiver still owns the complete result. The harness encodes the received bytes for PyArrow after recording delivery time. The three timing samples per browser describe this run only.

In both revisions and all three browsers, exported `memory.buffer.byteLength` started at 6,684,672, reached 20,905,984 after the first count and 23,265,280 after the first wide query. It stayed there through the two repeats and final count. These measurements describe WASM linear-memory capacity. Neither these samples nor the transfer lengths measure live allocations, peak JS heap, browser/network buffers, browser-process RSS or garbage collection.

## Hosted reads and product entry

The proof page ran on loopback. Its browser issued an anonymous S3 ListObjectsV2 request to the repository's public `s3-browser-perf-v1` fixture and checked the 13 discovered names and sizes against the pinned manifest. The registered facade opened version 10 over HTTPS. All fetched log/checkpoint bodies matched the committed SHA-256 inventory. Each browser returned event ID `20000000001` from the same query. The worker observed four CORS-readable 206 responses totaling 56,238 bytes from one 10,242,424-byte Parquet file. The receipt includes each Range, Content-Range and exposed ETag. Only the requested subranges were read from that data file. The loopback fault cases used same-origin HTTP. [Pinned fixture](../../../apps/axon-web/public/fixtures/s3-perf/S3_ACCESS.md)

The deployed Axon editor ran its bundled sample through the Run button, then the Connect → Object storage → AWS S3 flow discovered the public table. The sample returned category totals B/2/150 and D/2/190. The S3 lookup returned event ID `20000000001`. The three passing profiles each observed 11 HTTP 200 and six HTTP 206 responses from S3, including the public listing. [Production entry](https://axon.daxistech.io)

| Deployed browser profile | Bundled sample | S3 lookup | WASM identity evidence |
| --- | --- | --- | --- |
| Chromium, fresh ephemeral | Passed | Passed | Refetched the observed asset URL with matching ETag |
| Firefox, fresh ephemeral | Passed | Passed | Hashed the actual response body |
| WebKit, fresh persistent | Passed | Passed | Refetched the observed asset URL with matching ETag |
| WebKit, fresh ephemeral | Failed with `resource_exhausted` and `browser spill storage setup failed` | Not reached | Same observed asset URL and digest on refetch |

The deployed child imports `SandboxQuerySession` from `axon_web_wasm`. Its observed asset was `axon_web_wasm_bg-DS1nG66F.wasm`. The public build manifest identified the external-memory tier and omitted a source commit. The PoC's `facade_query` accepts a caller-supplied manifest and registers the ordinary Delta provider. The qualification harness supplies that manifest from the public listing. The editor has no entry for this PoC worker or its registered facade. Its browser resolver handles the sample fixture, local Delta and public object storage. The simulated 403 exercises failure and recovery only. Issuance, refresh and consumption of a brokered/private grant by this facade remain unqualified. [Deployed worker's source entry on this branch](../../../apps/axon-web/src/sandbox-query-child-worker.ts) · [Resolver](../../../apps/axon-web/src/services/browser-read-resolution.ts) · [Facade](../src/browser.rs)

## Identity and size

Brotli CLI 1.2.0, quality 11, applied directly to the exact web-facing modules. The compressed byte counts exclude JavaScript. The proof used the retained semantic build with its stock bindings linked. This run performed no relinking or wasm-opt size experiment.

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
| Parent / candidate worker SHA-256 | `33f9fc33b2741f5442e1fcf453eeef754accfc8696a74b6b784dd69cbbd04d84` / `8a402f0edb38c30435b27b63eaa5040b0b76641592e9db48988189b9eb82551d` |
| S3 manifest SHA-256 | `18d1c4c3b5e1ce78ce156ce51247a94a46e44401cad9688ec0d14ceaa01b6ab3` |

## Reproduction

Run from the worktree root using a fresh output location. The following paths select the retained packages used in this run. The parent proof describes how to build equivalent packages separately. Each runtime JSONL entry contains the network trace, terminal, timing, memory capacity and IPC digest when available. The deployed runs require public network access. The deterministic worker run can omit `--hosted`. [Parent build](../README.md)

```sh
PKG=../roeap-core-browser-proof/.proof/pkg-semantic
STOCK=../roeap-core-browser-proof/.proof/pkg-stock-semantic
OUT=.proof/worker-qualification
Q=poc/roeap-browser/qualification
mkdir -p "$OUT"
git archive 8d52f15dfd303e1dec500afc5fd4d3cc29d414e2 apps/axon-web/tests/fixtures | tar -x -C .proof

uv run --python 3.11 "$Q/runtime.py" --pkg "$PKG" --baseline --out "$OUT/baseline-final.jsonl"
uv run --python 3.11 "$Q/runtime.py" --pkg "$PKG" --hosted --out "$OUT/candidate-final.jsonl"
uv run --python 3.11 "$Q/shipping.py" --out "$OUT/deployed-final.jsonl"
uv run --python 3.11 "$Q/shipping.py" --browser webkit-ephemeral --out "$OUT/deployed-ephemeral.jsonl"

for mode in registered stock bare; do
  package="$PKG"
  if [ "$mode" = stock ]; then package="$STOCK"; fi
  uv run --python 3.11 poc/roeap-browser/qualify.py --mode "$mode" \
    --case checkpoint-tail-version-6 --pkg "$package" --out "$OUT/legacy-$mode"
done

brotli -q 11 -o "$OUT/proof_bg.wasm.br" "$PKG/proof_bg.wasm"
curl -fsSL --max-time 120 -o "$OUT/axon_web_wasm_bg-DS1nG66F.wasm" \
  https://axon.daxistech.io/assets/axon_web_wasm_bg-DS1nG66F.wasm
brotli -q 11 -o "$OUT/axon_web_wasm_bg-DS1nG66F.wasm.br" "$OUT/axon_web_wasm_bg-DS1nG66F.wasm"
wc -c "$OUT"/*.br
shasum -a 256 "$OUT"/*.br
test "$(wc -c < "$OUT/proof_bg.wasm.br")" -le 6291456
```

The compressed [receipts](receipts.tar.gz) contain the 24 baseline observations, 57 candidate observations (including three S3 listings), three successful deployed profiles, one failed ephemeral WebKit profile and the nine legacy case receipts. To inspect a failed response or a full transfer trace, use `tar -xOzf poc/roeap-browser/qualification/receipts.tar.gz candidate-final.jsonl | jq 'select(.case == "short-range" or .case == "wide-1")'`.

The last command exits 1 for the retained semantic artifact. The ephemeral WebKit deployment command records the failure in that profile and also exits 1.
