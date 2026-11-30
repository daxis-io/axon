# Distributed Delta execution

This workspace lays the foundation for local Delta scan fan-out. A native coordinator pins one Delta snapshot and emits tasks; native and wasm leaves read Parquet, apply deletion vectors before filtering and partial aggregation, and return bounded partial results. A reducer merges those results. Laplace (alex-holovach/laplace) is an ideas-only reference; no code is copied from it.

`axon-scan-task` defines version 1: query/task/attempt identity, pinned table URI and version, column mapping and reader features, physical and logical Delta schema JSON, kernel predicate JSON, file metadata and partition values, Delta deletion-vector descriptors, kernel expression JSON transforms, row groups, projection, residual predicate, aggregate specifications and resource limits. Each row group's `first_row_index` is its position in the **original file**; deletion-vector positions remain file-relative when tasks split a file. Results carry either Arrow IPC or partial aggregate states, typed errors and scan metrics. Merge states associatively and commutatively; integer sum overflow is an error. Floating-point sums can vary with merge order due to rounding.

Version 1 readers reject other versions and unknown fields, including nested contract fields. Opaque kernel JSON is interpreted by its consumer. Use `ScanTaskV1::from_json` / `LeafResultV1::from_json` for typed decode errors and validate tasks before execution. A new incompatible contract requires a new version and explicit reader support.

From this directory, run:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo check -p axon-scan-task --target wasm32-unknown-unknown --locked
cargo check -p axon-kernel-wasm-check --target wasm32-unknown-unknown --locked
```

For routine local builds use `cargo shared` in place of `cargo`; CI uses ordinary Cargo. The check crate activates the wasm randomness shims when compiling the vendored kernel. Later Parquet wasm builds with zstd require clang with the wasm target (on macOS use Homebrew LLVM and `CC_wasm32_unknown_unknown`; Apple clang may lack that target).

Milestone 1 roadmap: (1) contract and patched kernel; (2) native coordinator; (3) native/wasm leaf core; (4) reducer, local fan-out and oracle tests; (5) workers-rs leaf shim. This foundation does not yet execute a distributed query.
