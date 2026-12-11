# Kernel #13 qualification record

[Run 48846212903, attempt 1, job 150199192807](https://github.com/daxis-io/axon/actions/runs/48846212903/job/150199192807) passed on Axon `dcd43600a1b6320860b3ab5a3866daee14077711` (tree `8e9578397098c9339e0f919aa9c7900688c06693`). The [artifact ZIP](https://github.com/daxis-io/axon/actions/runs/48846212903/artifacts/16556843376) is 14,063,441 bytes with independently verified SHA-256 `8340924ebaab13e7e5570cf0439f0305f5a8398728f92e73ff6e069e17d2c347`. This is the pre-snapshot run. The ZIP is subject to 30-day Actions retention. Recovery of the exact package after expiration requires an independently retained copy. [Runbook](README.md)

| Input | Commit or SHA-256 |
| --- | --- |
| Axon facade source and reference archive | `80e37070d5ddecd011a083714bfcadd90b9dbc46` |
| Reference Kernel | `19267ad648d8b58f3afed256120d8c058a3ec8b3` |
| Candidate Kernel | `830cf001f807d5a9fc6a687061efc0319e7ab899` |
| Core | `fb524abf2c71227186560ea022fff78cc297c618` |
| Axon worker / landed wire harness / fixtures | `f3c45829c5226b747fdc35c9144d3eb69a40a275` / `2090d9980a70e237eb7ba2280d50dc891e2fa42d` / `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` |
| Consumer Cargo.lock | `66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3` |
| Native Kernel Cargo.lock | `303fe6e13203f0ec2b4cd4ac76951d73366241a992b6fecb771b357c6452bdd5` |
| DAT 0.0.8-preview, GitHub release asset 626420878 | `f063b2c9e30209d60cd406ae720017c62046f87b1edee34cf31b27278391b418` |

The DAT pin matches two retained archives from the original DAT campaign and the Kernel candidate replay. The new run checked the downloaded archive before extraction and matched the archived per-fixture inventory. Cargo's link receipt identifies Kernel 0.25.0 and Core 0.32.4 from the pinned source trees, including both derive crates. The compiled graph also contains DataFusion 54.0.0, Roeap delta-rs `a686c3be5720c036efb80dded5fdaa995ebaab0c` and Roeap Parquet 58.3.0 at `e76f4cfda8efc00f17d810d854cf6cb72412f1ab`. The linked consumer and target dependencies used `opt-level=z`.

The GitHub-hosted Ubuntu 24.04 x86_64 runner (image `20261129.29.1`) had 85 GiB free at preflight. Rust and Cargo 1.91.1 built the frozen consumer in 8m50s. Packaging used wasm-bindgen 0.2.126 and Brotli 1.2.0 quality 11. The browser suite used headless Playwright 1.57.0 Chromium 143.0.7499.4, Firefox 144.0.2 and WebKit 26.0, with Python 3.12.3 and Node 22.23.5 for the worker tests.

| Output | Bytes | SHA-256 |
| --- | ---: | --- |
| Pre-bindgen link output | | `c7fe5928ebf672b3fd29afc08bb72ff951a8111e78778e6d68698d0c8dfc3725` |
| `pkg/proof.js` | 33,335 | `7e31a4608d7b8f934e39937a16c167c711986ea6c2eb099f1a09f20d2a74540f` |
| `pkg/proof_bg.wasm`, decoded and loaded by all three engines | 38,772,447 | `3f2b59c1959ec53c6e4cf83fd6c76f95e61fbf86e6125696f14c4c691f261019` |
| `pkg/proof_bg.wasm.br` | 5,199,934 | `0b9fb0c127bb0e7cfa935c931d0e9de99c0c7e7993660112639ea78042ad997e` |

The Brotli body is 1,091,522 bytes below budget. The decoded WASM differs from the earlier candidate [run 48817145148](https://github.com/daxis-io/axon/actions/runs/48817145148) in 384 bytes in the WASM data section. Both artifacts passed their browser comparisons. Use the ZIP above to recover this run's exact bytes.

- Native `cargo +1.91.1 test --locked -p delta_kernel --features arrow-58 --lib log_segment::crc_tests -j 2` passed 98 cases with zero failures or ignores. The filter excluded 3,139 cases.
- All three engines recorded 24/25 Spark parity on the exact decoded WASM, up from 22/25 in the [reference replay](https://github.com/daxis-io/axon/actions/runs/48816144622). Both listed-CRC failures refused at open with zero data requests and Arrow callbacks. The classic checkpoint-only selection returned three rows and remains the expected Spark discrepancy. The CRC-omitted, repaired-genesis and Trino multipart V2 controls passed.
- The registered corpus passed 162 cases and matched 93 IPC streams and 1,596 data GETs. Lifecycle/storage passed 69 observations, including three anonymous S3 discoveries and three lookups. `node --experimental-vm-modules --test "$work/worker/poc/roeap-browser/qualification/lifecycle.test.mjs"` passed five cases. Gate exits were DAT `1`, corpus `0`, lifecycle/storage `0`, Node `0`, comparison `0`, and native `0`.
- HTTP log GET counts and bytes matched the archived reference. DAT recorded 974 GETs and 4,287,446 bytes, corpus 627 and 4,240,791, and anonymous S3 39 and 116,340. The per-case GET multisets had zero differences across 282 comparisons.

## Verify the bulk receipts

Download the ZIP linked above and verify its SHA-256. These are the key member hashes from the downloaded ZIP. The verification code from the recorded Axon tree recomputes module hashes, compares fixture inventories and case receipts, and reconstructs the per-case log deltas.

```text
7480e141dce38bf657e5c6b2314e981c1fb9cd7ec848cc85308e856fa97b5a3d  artifacts.jsonl
ed950cdd9a98b07b7d2f1fddceb8013928fe029c86135dc380c52f439a09f9de  features.txt
8479578a22c5cd6761da79ea4d5c555155af9d45a49163fb87a4c3d02deda031  commands.log
99d67a061ec70a1be0ec5dce7cadc712f7e7c71508401b91d0e0b689ab2cb795  native.log
efdafd12533aca54f85d6ca979220404d6857649ed8a50a4fa0caddee1af2bfd  qualification.json
b98efc127222d0c056735d92c2ba66e50747eac813c894c3d5793dee578e09a7  dat/inputs.json
8ac96b33751e93dfc278c09cd0d2ddcc30ff7c291e2aec648983c860e46165ae  dat/cases.jsonl
d34e0ff882c29051d4ec37a64628b54576903c52de5e644c69ddad1bd5072535  corpus/cases.jsonl
cb9d643160677975e33782a4bc0e5c97b078829e16fe2020769d0f3f8a93cb4e  recovery.jsonl
9e2c77e2764a972ff60f025d0101311b46ddfb3c96be820d7f062adced74e16e  log-read-delta.json
```

To recompute the comparison, use the offline runbook to stage the reference under `$work`. Unpack the verified ZIP into a scratch directory `$evidence` and run `python3 -B .github/qualification/kernel-checksum/verify.py "$work" "$evidence"`. The comparison rewrites `qualification.json` and `log-read-delta.json` in that scratch directory.
