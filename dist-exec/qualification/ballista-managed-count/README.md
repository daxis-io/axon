# Offline Ballista-managed Axon COUNT qualification

A stock Ballista scheduler assigns a single static push-staged partition to a native executor. The custom logical and physical codecs from the pattern at `77c18ec` serialize a fixed marker. The native executor loads its loopback address, grant and immutable request from a private local file. It attempts that request once, with redirects, proxies and HTTP retries disabled. A repeated task in the same executor fails locally. The receiver owns authorization, durable admission, replay rejection and COUNT signing.

The receiver exercises the joined #236/#237 path through the native loopback companion, named CountEgress and CountDispatch, the real CountLeaf WASM and the native reducer. The receiver's production `read_reduce_bounded` verifies the published seal and result before it returns private Arrow IPC. The executor requires the expected execution, snapshot, scan allowance and invocation headers and decodes a single non-null Int64 `row_count` from at most 512 bytes within a 12-second HTTP deadline. Ballista returns that row. The independent verifier follows the published seal and both stages through their checksummed receipts, pages and parts, compares final Parquet with the exact Arrow bytes accepted by the executor, and counts the active fixture files from the Delta logs and Parquet metadata.

The scheduler assignment and the executor's task context are checked against the completed job and linked to the Axon execution ID, the COUNT dispatch hash and the accepted Arrow digest. The success must read the v0 manifest and one data file through TABLES and return 10. The independent v1 fixture count must be 20. The ordinary direct Axon controls replay the same completed request (409 `execution_used`) and send a separate fresh grant with STOP configured (503 `stopped`). Each control requires zero additional TABLES reads and dispatches. The STOP control also checks for an absent admission record.

## Inputs

| Input | Identity |
| --- | --- |
| Axon source for Worker modules and fixture | `ec5f8b6128e7eb561ed1edb392a2dd2e03ae22e3`, merged #236 and #237 |
| Stock Ballista source | `40a6197aa10cc899f540b6160a6a8b46aff745a7` |
| Retained COUNT-capable WASM and JS glue | Source `bacb1f85807d6d8c7cbbed214042d03ec53cf92d`; wasm SHA-256 `e78b183237521bb77d52a9264bfa7e42137518ec16a8dd49b77b0601919b50f8`; glue SHA-256 `ac7c415425f48af8b721febb6efb56670621f8cf089a63501168cc4284963890` |
| Retained native receiver and reducer | Review build from `aa7b34f5bc2f0dddf67eca6d13273fcd597906a0`. The receiver, reducer and leaf-client source directories match the Axon base. |
| Native companion | `axon-count-loopback` test binary with the existing `tests::serve_with_local_intercept` entrypoint |
| Local runtime | Node 22.17.0, Miniflare 5.20261127.1-beta, Workerd 1.20261127.1, PyArrow 21 |

## Run

From the Axon root on ARM64 macOS, set the variables below to the retained inputs. `BALLISTA_DEPS` is the stock Ballista `target/debug/deps` used by the earlier spike. The linker checks its direct dependency hashes and runs Clippy with warnings denied. `LEAF_BUILD` contains the pinned `index.js` and `index_bg.wasm`. `COUNT_TOOLS_PACKAGE` is the path to the pinned Miniflare installation's `package.json`. Set `AXON_RECEIPT_ROOT` to an existing absolute directory outside the checkout and `NODE22` to the absolute Node 22 executable.

```sh
fixture=dist-exec/qualification/ballista-managed-count

df -h "$AXON_RECEIPT_ROOT"
scratch=$(mktemp -d "$AXON_RECEIPT_ROOT/ballista-managed-count.XXXXXXXX")
python3 "$fixture/link-retained.py" "$BALLISTA_DEPS" "$scratch/ballista-managed-count"
"$scratch/ballista-managed-count" self-check

cat >"$scratch/localhost.sb" <<'PROFILE'
(version 1)
(allow default)
(deny network*)
(allow network* (local ip "localhost:*"))
(allow network-outbound (remote ip "localhost:*"))
PROFILE
env -i PATH=/usr/bin:/bin /usr/bin/sandbox-exec -f "$scratch/localhost.sb" \
  "$NODE22" "$fixture/qualify.mjs" "$scratch/run" "$scratch/ballista-managed-count" \
  "$AXON_RECEIVER" "$AXON_REDUCER" "$AXON_COUNT_LOOPBACK_TEST_BIN" "$LEAF_BUILD" "$COUNT_TOOLS_PACKAGE"
/usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network*)' \
  "$PYARROW_PYTHON" -B "$fixture/verify.py" "$scratch/run"
```

The verifier writes `receipt.json` inside the run directory. The driver retains process logs, synthetic profiles and the executor grant there under a private directory. Publish only the sanitized receipt. The native companion uses its loopback DNS override for the fixed intercept origin. Workerd runs the named bindings and the COUNT leaf through local services and R2 emulation. This qualifies the ordinary successful assignment on pinned local inputs. The retained WASM predates the merged source and provider Container interception is outside this run.
