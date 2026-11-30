# Distributed Delta execution

This workspace lays the foundation for local Delta scan fan-out. A native coordinator pins one Delta snapshot and emits tasks; native and wasm leaves read Parquet, apply deletion vectors before filtering and partial aggregation, and return bounded partial results. A reducer merges those results. Laplace (alex-holovach/laplace) is an ideas-only reference; no code is copied from it.

`axon-scan-task` defines version 1: query/task/attempt identity, pinned table URI and version, column mapping and reader features, physical and logical Delta schema JSON, kernel predicate JSON, file metadata and partition values, Delta deletion-vector descriptors, kernel expression JSON transforms, row groups, projection, residual predicate, aggregate specifications and resource limits. Each row group's `first_row_index` is its position in the **original file**; deletion-vector positions remain file-relative when tasks split a file. Results carry either Arrow IPC or partial aggregate states, typed errors and scan metrics. Empty Sum/Min/Max/Avg states are `None` only; Min/Max ignore nulls. Float Min/Max use `f64::total_cmp` after canonicalizing NaN to positive NaN (greatest). Count and Int64 Sum use checked arithmetic and report `ArithmeticOverflow` on overflow. Float sums depend on merge order due to rounding. Average sum is `None` exactly when its count is zero. Decimal128 values are canonical unscaled base-10 i128 values, with precision 1–38, scale 0–precision, and digits within precision. Binary scalars and Arrow IPC use standard padded base64.

`axon_scan_task::location` is the contract for all file and deletion-vector locations. Validate the original root spelling before normalization: `scheme://authority/path` or `file:/path`, at most one trailing slash, no empty or dot segments. Decode each path segment strictly once; reject decoded separators, backslash, C0 controls, DEL, `?`, and `#`. File URLs must be strictly below the root with the same scheme (case-insensitive) and exact authority; `file://localhost` and an empty file authority are equivalent. Resolution returns a canonical percent-encoded URL and the once-decoded full object key without a leading slash. Inline (`i`) deletion vectors have no location; absolute (`p`) vectors must supply a contained absolute URL; UUID (`u`) vectors use Delta's Z85 UUID and safe relative prefix. `ScanTaskV1::validate` applies these rules to every file and deletion vector. Coordinators and leaves must use this contract rather than independently normalizing locations. Absolute files and `p` DVs outside the root (such as in shallow clones) are valid Delta but unsupported in M1. Table-root folder names containing encoded `?` or `#` are also unsupported in M1.

Version 1 readers reject other versions and unknown fields, including nested contract fields, and duplicate partition keys. Nullable fields must be present except that a missing deletion-vector offset decodes as null. Opaque kernel JSON is interpreted by its consumer. Use `ScanTaskV1::from_json` / `LeafResultV1::from_json` for typed decode errors and call `validate()` on tasks and results before use. JSON integer values beyond 2^53 cannot be represented exactly by JavaScript Number consumers; preserve them with a lossless JSON parser. A new incompatible contract requires a new version and explicit reader support.

From this directory, run:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo check -p axon-scan-task --target wasm32-unknown-unknown --locked
cargo check -p axon-kernel-wasm-check --target wasm32-unknown-unknown --locked
```

The check crate activates the wasm randomness shims when compiling the vendored kernel. Later Parquet wasm builds with zstd require clang with the wasm target (on macOS use Homebrew LLVM and `CC_wasm32_unknown_unknown`; Apple clang may lack that target).

Milestone 1 roadmap: (1) contract and patched kernel; (2) native coordinator; (3) native/wasm leaf core; (4) reducer, local fan-out and oracle tests; (5) workers-rs leaf shim. This foundation does not yet execute a distributed query.
