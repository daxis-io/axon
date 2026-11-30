# Vendored Delta Kernel

`delta_kernel` 0.30.1 is the crates.io release with the patch in `patches/delta_kernel-0.30.1-wasm32.patch`. It rejects local-file URL conversions on wasm32-unknown-unknown, where the `url` methods are unavailable. The check crate enables UUID/getrandom JS support and the workspace wasm target config selects the getrandom JS backend; these shims are outside the source patch. Native behavior remains unchanged. Build script and proto definitions are retained for upstream feature compatibility; tests and benchmarks are omitted. The patch is an upstream-ready candidate; it has not been submitted upstream.

To regenerate the vendor directory from the unpacked crates.io 0.30.1 source, from `dist-exec/` (set `KERNEL_SOURCE` to that directory and `OUTPUT` to a new empty directory):

```sh
mkdir -p "$OUTPUT"
cp -R "$KERNEL_SOURCE/src" "$KERNEL_SOURCE/proto" "$OUTPUT/"
cp "$KERNEL_SOURCE/Cargo.toml" "$KERNEL_SOURCE/build.rs" "$KERNEL_SOURCE/LICENSE" "$KERNEL_SOURCE/NOTICE" "$KERNEL_SOURCE/README.md" "$OUTPUT/"
patch -d "$OUTPUT" -p1 < vendor/patches/delta_kernel-0.30.1-wasm32.patch
rm -r "$OUTPUT/src/scan/tests" "$OUTPUT/src/transaction/tests" "$OUTPUT/src/unit_test_utils.rs"
python3 - "$OUTPUT/proto/schema.proto" <<'PY'
import pathlib, sys
path = pathlib.Path(sys.argv[1])
path.write_text(path.read_text().replace('kernel/src/schema/mod.rs` \n', 'kernel/src/schema/mod.rs`\n'))
PY
```

The final command removes an upstream trailing space on the first proto comment, the sole change outside the patch. The normalized upstream Cargo manifest still lists example, integration-test and benchmark paths that were omitted above. These targets are harmless when Kernel is built as a dependency; running those vendored targets directly is unsupported. To regenerate the patch itself after changing the source, concatenate `diff -U0 --label a/src/utils.rs --label b/src/utils.rs "$KERNEL_SOURCE/src/utils.rs" vendor/delta_kernel/src/utils.rs` and the corresponding command for `src/lib.rs` into `vendor/patches/delta_kernel-0.30.1-wasm32.patch`. Check both native and wasm builds before changing the pinned version.
