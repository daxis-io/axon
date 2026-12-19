# Offline Ballista-managed Axon COUNT qualification

A stock Ballista scheduler assigns a single static push-staged partition to the native executor. The codecs from the pattern at `77c18ec` serialize a fixed marker. The executor binds the loopback address, grant and immutable request locally, with proxies, redirects and HTTP retries disabled. Ballista repeat-task behavior is unexercised. The receiver owns authorization, admission, replay rejection and COUNT signing.

The joined #236/#237 route uses the native loopback companion, named CountEgress and CountDispatch, the real CountLeaf WASM and a native reducer. Axon's production `read_reduce_bounded` verifies the seal before replying. The Ballista executor verifies private success metadata and decodes at most 512 bytes within a 12-second HTTP deadline. The independent verifier links the executor assignment to the accepted Arrow stream, checks the two sealed stages and compares the final Parquet part with that single non-null Int64 `row_count`.

The verifier independently derives v0 and v1 counts of 10 and 20 from the Delta logs and Parquet metadata. The harness synthesizes v1 by adding a second copy of the pinned v0 Parquet file under a new name. The verifier independently checks the v0 log and Parquet digests against the merged fixture pins. It checks the v0 scan path, size and row count against the independent file, ties the SHA-256 to the receiver's bound manifest and compares it with bytes observed at the leaf's TABLES binding. The test wrapper logs every allowed range GET, rejects other binding operations and verifies the returned byte count and digest. The direct Axon controls separately require 409 `execution_used` on replay and 503 `stopped` on a new grant, with no further TABLES binding operations or dispatches. The STOP control also checks that admission was never recorded.

## Retained ARM64 macOS inputs

The `checks` section of [inputs-macos-arm64.json](inputs-macos-arm64.json) defines the enforced input pins. Preflight records the clean qualification checkout and requires a separate clean runtime checkout at `ec5f8b6128e7eb561ed1edb392a2dd2e03ae22e3`. The harness loads the checked Workers, pricing config and v0 fixture from that runtime checkout. It also checks the receiver, reducer, companion and adapter executable digests, the exact Ballista checkout and retained direct-library digests, the adapter source and linker recipe, the retained Leaf WASM and glue, and the runtime tool versions and pinned files. The adapter self-check runs inside the sandbox after the binary checks.

The following are **declared, unverified build provenance** in this run. Comparing the retained binary digests and the current source or library digests does not attest which inputs built the binaries.

- **Native receiver, reducer and companion.** The localhost build records refer to the runtime checkout at `ec5f8b6128e7eb561ed1edb392a2dd2e03ae22e3` and Rust 1.95.0 on Darwin arm64. The companion is the retained `axon-count-loopback-smoke` test executable. The guarded Linux/amd64 retention archive contains a separate build.
- **Ballista adapter.** Prior records describe compiling with Rust 1.95.0, the adapter source later published in `4b825d3`, and link inputs from Ballista `40a6197aa10cc899f540b6160a6a8b46aff745a7`. This run checks exact adapter, source and direct-library digests separately. It does not rebuild the adapter or verify the toolchain that produced the retained binary.
- **Leaf.** The [retention run](https://github.com/daxis-io/axon/actions/runs/50401859927), attempt 1, built source `ec5f8b6128e7eb561ed1edb392a2dd2e03ae22e3` and published [artifact 17273737128](https://github.com/daxis-io/axon/actions/runs/50401859927/artifacts/17273737128). Check the retained ZIP and its `build.txt` against the pinned archive metadata when assembling inputs. The harness checks the extracted WASM and glue digests and loads `private-count.js` from the pinned runtime checkout.

Use the [reviewed #244 harness and pins at b62b6cb](https://github.com/daxis-io/axon/tree/b62b6cb83c3c22e002a42d7eb10f7be86694f7dd/dist-exec/qualification/ballista-managed-count) to verify the earlier joined receipts. That baseline used artifact 17267393435 and its own pinned native binaries.

### Local isolation

The official entrypoint, `qualify.mjs`, hashes the checked-in [macOS sandbox profile](localhost.sb) and passes the verified contents to `/usr/bin/sandbox-exec`. The launcher records the profile hash and the digest of the completed joined run. Before starting any service, the sandboxed child queries its inherited macOS policy for a default outbound denial (without an address filter) and requires `EPERM` from an explicit non-loopback bind to a documentation address. Both probes are offline and send no packets. The receipt distinguishes the configured profile from the observed kernel results. After shutdown the harness probes the loopback listeners and records the checked ports in `closed-loopback-listeners.json`.

The companion's test-only DNS override, Workerd deny-outbound stub and explicit local service bindings are configured fixture settings. The outbound policy query does not probe any real destination or certify a hosted Container.

### Native and adapter build recipes

Use the retained artifacts for the trial. If rebuilding on a machine with adequate space, run these commands from the clean Axon runtime checkout. Set `retained` to a new output directory and `pins` to the absolute path to `inputs-macos-arm64.json` in the qualification checkout. The platform, toolchain, local profile and paths can affect byte-for-byte reproduction.

```sh
cargo shared build --manifest-path dist-exec/Cargo.toml --locked --offline \
  -p axon-orders-revenue -p axon-native-executor --bin axon-orders-revenue --bin axon-native-executor \
  --message-format=json-render-diagnostics
mkdir -p "$retained"
cargo shared test --manifest-path dist-exec/Cargo.toml --locked --offline \
  -p axon-count-loopback --bin axon-count-loopback --no-run --jobs 2 \
  --message-format=json-render-diagnostics > "$retained/companion-cargo.jsonl" 2> "$retained/companion-cargo.log"
```

The companion uses the test-profile executable for the `axon-count-loopback` bin. The retained build's JSON gives `target/debug/deps/axon_count_loopback-9ffaa864964d2088` under the shared target. Use the executable path from Cargo's record. With the existing retained build log, set `cargo_log` to that log and `retained` to a new output directory for the copy.

```sh
(
  set -eu
  cargo_log=${cargo_log:-"$retained/companion-cargo.jsonl"}
  companion_exe=$(jq -ers '
    [.[] | select(.reason == "compiler-artifact" and .target.name == "axon-count-loopback"
      and .target.kind == ["bin"] and .profile.test and .executable != null) | .executable]
    | if length == 1 then .[0] else error("expected one companion test executable") end
  ' "$cargo_log")
  mkdir -p "$retained/bin"
  companion="$retained/bin/axon-count-loopback-smoke"
  install -m 0755 "$companion_exe" "$companion"
  expected=$(jq -er '.checks.binary_sha256.companion' "$pins")
  printf '%s  %s\n' "$expected" "$companion" | shasum -a 256 -c -
)
```

The adapter linker takes the stock Ballista checkout's retained `target/debug/deps` and a new output file. It checks the pinned libraries and runs Clippy and rustc. The command uses Python 3.11+ and rustup's 1.95.0 Clippy and rustc. A rebuild that produces a different digest is outside this retained-binary gate.

### Run

From the qualification checkout root, set the paths below for the retained inputs and clean Axon and Ballista checkouts. The retained directory may use symlinks. It holds the adapter, the three native executables under `bin/`, the two retained Leaf files under `leaf/build/`, and the Wrangler 4.169.1 tools package under `tools/` with its lockfile and installed `node_modules/`. Preflight hashes the tools `package.json` and `package-lock.json`, checks the running Node version (v22.17.0), checks the installed Miniflare package version (5.20261127.1-beta) and Workerd module version (1.20261127.1), and hashes the installed Workerd executable. The JavaScript dependency tree is used as installed. Use a Python 3.11+ interpreter with PyArrow 22.0.0. The verifier checks both requirements.

```sh
retained=/absolute/path/to/retained-input-directory
runtime=/absolute/path/to/clean-ec5f8b6-axon-checkout
ballista=/absolute/path/to/clean-pinned-ballista-checkout
node22=$(command -v node)
python=$(command -v python3)
fixture=dist-exec/qualification/ballista-managed-count
scratch_root=${TMPDIR:-/private/tmp}
df -h "$scratch_root"
scratch=$(mktemp -d "$scratch_root/ballista-managed-count.XXXXXXXX")

# Optional adapter link recipe, only with adequate disk
# "$python" "$fixture/link-retained.py" "$ballista/target/debug/deps" "$scratch/relinked-adapter"
"$node22" "$fixture/qualify.mjs" --self-check
"$python" -B "$fixture/verify.py" --self-check
"$node22" "$fixture/qualify.mjs" "$scratch/run" "$retained/ballista-managed-count" \
  "$retained/bin/axon-orders-revenue" "$retained/bin/axon-native-executor" "$retained/bin/axon-count-loopback-smoke" \
  "$retained/leaf/build" "$retained/tools/package.json" "$ballista" "$runtime"
/usr/bin/sandbox-exec -p '(version 1) (allow default) (deny network*)' \
  "$python" -B "$fixture/verify.py" "$scratch/run"
```

The trial writes a sanitized `receipt.json` in the new run directory. The directory also contains private logs and synthetic grants, so publish only the sanitized receipt. Each run needs a new directory. The verifier refuses to overwrite an existing receipt. Provider Container interception remains outside this loopback run.
