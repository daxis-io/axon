# Offline Ballista-managed Axon COUNT qualification

A stock Ballista scheduler assigns a single static push-staged partition to the native executor. The codecs from the pattern at `77c18ec` serialize a fixed marker. The executor binds the loopback address, grant and immutable request locally, with proxies, redirects and HTTP retries disabled. Ballista repeat-task behavior is unexercised. The receiver owns authorization, admission, replay rejection and COUNT signing.

The joined #236/#237 route uses the native loopback companion, named CountEgress and CountDispatch, the real CountLeaf WASM and a native reducer. Axon's production `read_reduce_bounded` verifies the seal before replying. The Ballista executor verifies private success metadata and decodes at most 512 bytes within a 12-second HTTP deadline. The independent verifier links the executor assignment to the accepted Arrow stream, checks the two sealed stages and compares the final Parquet part with that single non-null Int64 `row_count`.

The verifier independently derives v0 and v1 counts of 10 and 20 from the Delta log and Parquet metadata. It checks the v0 scan path, size and row count against the independent file, ties the SHA-256 to the receiver's bound manifest and compares it with bytes observed at the leaf's TABLES binding. The test wrapper logs every allowed range GET, rejects other binding operations and verifies the returned byte count and digest. The direct Axon controls separately require 409 `execution_used` on replay and 503 `stopped` on a new grant, with no further TABLES binding operations or dispatches. The STOP control also checks that admission was never recorded.

## Retained ARM64 macOS inputs

[inputs-macos-arm64.json](inputs-macos-arm64.json) is the enforced digest list. The preflight requires a clean Axon checkout descended from `ec5f8b6128e7eb561ed1edb392a2dd2e03ae22e3`. It verifies the exact Worker modules, pricing config and fixture against that base and records the actual qualification checkout and harness source hash. Worker bindings and the spend guard come from the checked-in driver, which records the generated source and config digests. The native companion uses the existing test-only DNS override for the fixed intercept. The checked-in macOS sandbox allows loopback only, and the Workerd fixtures use a deny-outbound stub and explicit local service bindings.

- **Receiver and reducer.** The retained build command below comes from the `509c0ce155c4a28868c9f40e90989c17fa1d02f4` build receipt and its binary checksum list. The `aa7b34f5bc2f0dddf67eca6d13273fcd597906a0` review reused those binaries. The dist-exec Rust sources, package manifests and lockfile match between these two revisions. The merged base shares the receiver, reducer and leaf-client source directories with the review revision. The merged Cargo lockfile differs, so this binary provenance is scoped to the retained build.
- **Companion.** The ARM64 macOS test executable in the completed Ballista receipt was built with the focused test command below from this worktree at the merged base. Its `tests::serve_with_local_intercept` entrypoint runs the native router and HTTP client using a test-only DNS override. The pin is for that exact test executable.
- **Leaf.** The [bacb1f8 retention run](https://github.com/daxis-io/axon/actions/runs/50390581595), attempt 1, recorded source `bacb1f85807d6d8c7cbbed214042d03ec53cf92d` in `build.txt` and published [artifact 17267393435](https://github.com/daxis-io/axon/actions/runs/50390581595/artifacts/17267393435). The workflow ran from `d658ebae92121ab2ea5550b8cd4bbbcd4bab2d30`. This gate consumes its pinned `index.js` and `index_bg.wasm`, with `private-count.js` from the merged Axon checkout. It does not certify a fresh merged-source Leaf artifact.
- **Ballista adapter.** The exact retained binary is tied to the SHA-256 of `adapter.rs`, the checked-in linker recipe and all direct linked libraries in [retained-macos.sha256](retained-macos.sha256). The prior run built it with Rust 1.95.0 at the pinned Axon base with the adapter source later published in `4b825d3`. The retained target belongs to the clean Ballista checkout at `40a6197aa10cc899f540b6160a6a8b46aff745a7`. Preflight verifies the pinned adapter binary and direct link inputs. Matching binary bytes anchor this gate even if local linker paths differ across machines.

### Native and adapter build recipes

Use the retained artifacts for the trial. The commands below record how to build on a machine with adequate space. Run the first command in the clean checkout of the receiver/reducer build source above and the second in the clean merged Axon base. Cargo's JSON `compiler-artifact` records supply executable paths for checking against the expected hashes in the digest list. The platform, toolchain, local profile and paths can affect byte-for-byte reproduction.

```sh
cargo shared build --manifest-path dist-exec/Cargo.toml --locked --offline \
  -p axon-orders-revenue -p axon-native-executor --bin axon-orders-revenue --bin axon-native-executor \
  --message-format=json-render-diagnostics
cargo shared test --manifest-path dist-exec/Cargo.toml --locked \
  -p axon-count-loopback --bin axon-count-loopback --no-run --message-format=json-render-diagnostics
```

The adapter linker takes the stock Ballista checkout's retained `target/debug/deps` and a new output file. It checks the pinned libraries and runs Clippy and rustc. The command uses Python 3.11+ and rustup's 1.95.0 Clippy and rustc. A rebuild that produces a different digest is outside this retained-binary gate.

### Run

From the qualification checkout root, set the two paths below for the retained input directory and clean Ballista checkout. The retained directory may use symlinks. Put the native and adapter files at the named paths, the two retained Leaf files under `leaf/build/`, and the pinned installed Wrangler 4.169.1 tool package and lockfile under `tools/` with its `node_modules/`. Preflight validates Node v22.17.0, Miniflare 5.20261127.1-beta, Workerd 1.20261127.1 and the Workerd executable digest. Use a Python 3.11+ interpreter with PyArrow 22.0.0. The verifier checks both requirements.

```sh
retained=/absolute/path/to/retained-input-directory
ballista=/absolute/path/to/clean-pinned-ballista-checkout
node22=$(command -v node)
python=$(command -v python3)
fixture=dist-exec/qualification/ballista-managed-count
scratch_root=${TMPDIR:-/private/tmp}
df -h "$scratch_root"
scratch=$(mktemp -d "$scratch_root/ballista-managed-count.XXXXXXXX")

# Optional adapter link recipe, only with adequate disk
# "$python" "$fixture/link-retained.py" "$ballista/target/debug/deps" "$scratch/relinked-adapter"
"$retained/ballista-managed-count" self-check
"$node22" "$fixture/qualify.mjs" --self-check
"$python" -B "$fixture/verify.py" --self-check
env -i PATH=/usr/bin:/bin /usr/bin/sandbox-exec -f "$fixture/localhost.sb" \
  "$node22" "$fixture/qualify.mjs" "$scratch/run" "$retained/ballista-managed-count" \
  "$retained/axon-orders-revenue" "$retained/axon-native-executor" "$retained/axon-count-loopback" \
  "$retained/leaf/build" "$retained/tools/package.json" "$ballista"
/usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network*)' \
  "$python" -B "$fixture/verify.py" "$scratch/run"
```

The trial writes a sanitized `receipt.json` in the new run directory. The directory also contains private logs and synthetic grants, so publish only the sanitized receipt. The prior receipt stays intact. Provider Container interception remains outside this loopback run.
