# Qualification using the retained Axon fixtures

[Run 48851135257, attempt 1, job 150216561267](https://github.com/daxis-io/axon/actions/runs/48851135257/job/150216561267) passed at Axon `32a2094ae39e125f6e6e55d3732fb73c84f7a3e0` (tree `ba5df5e36036f5e2f10475daca81d7d92dcc5176`). It used Kernel `830cf001f807d5a9fc6a687061efc0319e7ab899` and Core `fb524abf2c71227186560ea022fff78cc297c618`. The full [Actions ZIP](https://github.com/daxis-io/axon/actions/runs/48851135257/artifacts/16560271414) is 14,063,241 bytes, SHA-256 `359f801a38e5547e8c8ee274d51cdff2a5894979ec54dcb6870bba3ef73bdd90`. GitHub lists expiry on 2027-01-10 at 19:07:38 UTC. Exact binary recovery after expiry requires an independently retained copy of that ZIP or its verified package members.

## Fixture proof

The [81,675-byte snapshot](fixtures.tar.gz), SHA-256 `ecf04e157a73c33359cfeceaf2fc2b3ec5f735c12d5cceda6f8f349497b12d71`, includes the PAX comment for original commit `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2`. I recreated the archive byte for byte and compared each of the 115 members independently to the original Git blob. Tracing the staged `load_inputs()` functions confirmed those 115 paths are exactly the files read and that both loaders produced 54 selections and 248 loopback routes.

The clean test repository fetched only the tested revision and the exact landed Axon inputs `80e37070d5ddecd011a083714bfcadd90b9dbc46`, `f3c45829c5226b747fdc35c9144d3eb69a40a275`, and `2090d9980a70e237eb7ba2280d50dc891e2fa42d` with `--depth 1 --no-tags`. It had no remotes or object alternates. The original fixture object was absent after staging and archive replay. Both loader functions verified their manifests and files in that checkout. The offline runbook and 11 verifier test cases passed. The native result predicate also rejected synthetic ignored, empty, and failed result lines.

All five external build pins accepted independent exact-SHA HTTPS fetches on 2026-12-11. This verified current access to the Daxis Kernel and Core pins above and to Roeap delta-rs `a686c3be5720c036efb80dded5fdaa995ebaab0c`, Roeap Kernel `2cf015496d437859e836aaffa39cc128507b5f52`, and Roeap Arrow `e76f4cfda8efc00f17d810d854cf6cb72412f1ab`. The [runbook](README.md) identifies the retained refs required for future source replay.

## Hosted results

Ubuntu 24.04 x86_64 image `20261129.29.1` had 85 GiB free before compilation. Rust and Cargo 1.91.1 built the locked, `opt-level=z` WASM in 7m03s. Packaging used wasm-bindgen 0.2.126 and Brotli 1.2.0 quality 11.

| Output | Bytes | SHA-256 |
| --- | ---: | --- |
| Consumer Cargo.lock | | `66cbc63e0aa77cced2aa4b64c0b369ed402ec6c31bc632d48d648086669973f3` |
| Native Kernel Cargo.lock | | `303fe6e13203f0ec2b4cd4ac76951d73366241a992b6fecb771b357c6452bdd5` |
| Pre-bindgen linked WASM, from build receipt | | `191be1ed188bc468984c76d634460d1754475ef8a24e4c1e90195657fcaacdf6` |
| JS glue | 33,335 | `7e31a4608d7b8f934e39937a16c167c711986ea6c2eb099f1a09f20d2a74540f` |
| Decoded WASM, loaded in each browser | 38,772,447 | `86ea3217f0480eaca002f31ee26a90eb811346316790e6143699ec1538ba34de` |
| Brotli WASM | 5,199,776 | `a157fa8035e111f52258f053480682f4314b498126dc2d2fb9a693c88b680c43` |

- Headless Playwright 1.57.0 on Ubuntu passed in Chromium 143.0.7499.4, Firefox 144.0.2, and WebKit 26.0. Each achieved 24/25 Spark parity, with only the two approved refusal changes and the classic checkpoint-only discrepancy. Both refusals made zero data requests and zero Arrow callbacks. Trino and the paired CRC and repair controls passed.
- The 162 corpus cases preserved 93 byte-identical IPC streams and 1,596 data GETs. The 69 lifecycle/storage observations included the existing public anonymous S3 fixture. HTTP log GET counts, bytes, and request multisets matched the reference across DAT (974 GETs), corpus (627), and S3 (39).
- `cargo +1.91.1 test --locked -p delta_kernel --features arrow-58 --lib log_segment::crc_tests -j 2` passed 98 cases, with zero failures and zero ignores. The native gate requires all three conditions. The DAT command exited 1 for the known checkpoint discrepancy. Corpus, lifecycle, worker Node tests, comparison, and native gates exited 0.

## Durable receipt replay

The [304,480-byte compact archive](candidate-receipts.tar.gz) is a subset of the verified hosted ZIP. It retains the source and link records, package and loaded hashes, fixture inventory, results, Arrow files, log deltas, and native output. SHA-256 is `49b46bc50382704f9b23e96cbb515ccca1250f2327fc8a14f7d39c76348cfd7b`. Receipt replay reproduced the full verifier's DAT, corpus and lifecycle verdicts and byte-identical log deltas. It takes the hosted package identity from the saved report. Rehashing WASM and glue requires the full ZIP. Source reruns can produce different binary bytes.

After staging the reference as `$work` per the [runbook](README.md):

```sh
proof=.github/qualification/kernel-checksum
(cd "$proof" && shasum -a 256 -c candidate-receipts.sha256)
evidence=$(mktemp -d "$work/candidate-replay.XXXXXX")
tar -xzf "$proof/candidate-receipts.tar.gz" -C "$evidence"
python3 -B "$proof/verify.py" "$work" "$evidence" --receipts-only
cmp "$evidence/log-read-delta.json" "$evidence/replay-log-read-delta.json"
```
