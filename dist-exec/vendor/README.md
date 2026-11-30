# Vendored Delta Kernel

`delta_kernel` 0.30.1 is the crates.io release with the patch in `patches/delta_kernel-0.30.1-wasm32.patch`. It rejects local-file URL conversions on wasm32-unknown-unknown, where the `url` methods are unavailable. The check crate enables UUID/getrandom JS support and the workspace wasm target config selects the getrandom JS backend; these shims are outside the source patch. Native behavior remains unchanged. Build script and proto definitions are retained for upstream feature compatibility; tests and benchmarks are omitted.

To regenerate, unpack the same crates.io release, apply the three guards shown in the patch to `src/utils.rs` and `src/lib.rs`, then run `diff -u` on each original and modified file, concatenate the output, and update this patch. Check the kernel on wasm and native before changing the pinned version. The patch is an upstream-ready candidate; it has not been submitted upstream.
