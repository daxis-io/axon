# Security Tests

Report security issues through [`SECURITY.md`](../../SECURITY.md). Do not use public issues for vulnerability reports, browser secret leakage, or access-control bypasses.

Current in-repo security coverage:

- Per-table allow/deny enforcement is covered in `crates/delta-control-plane/tests`.
- Canonical table policy-key coverage lives in `crates/delta-runtime-support` unit tests.
- Browser-facing object URL and fallback policy coverage lives in the browser/runtime tests and query-contract tests.
- Delta snapshot reconstruction is already repo-owned in `crates/wasm-delta-snapshot`.
- `crates/wasm-http-object-store/tests` verifies that cached extent reuse requires browser-visible object identity, fails closed when validation headers are unavailable, and keeps browser-local object access separate from signed-URL or proxy flows.
- `crates/wasm-query-session/tests` verifies that the worker-owned session shell stays in-memory only and releases cached runtime state on eviction or dispose.
- The Daxis-facing app worker is browser DataFusion-backed. The legacy narrow runtime plus streaming scan plus in-memory session shell remains compatibility-only, and OPFS / IndexedDB browser-cache backends are still deferred.
- `tests/security/verify_browser_dependency_guardrails.sh` denies signing, cloud-credential, and service-account crates, AWS/GCP/Azure SDKs in the browser package manifests, and secret-like markers in built WASM. CI runs it on two engines:
  - **The shipped engine, `axon-web-wasm`** (`--shipped`). It resolves the `wasm32-unknown-unknown` dependency graph with the default features that `npm run build:wasm` uses, then scans the final packaged WASM for denied crate names and secret-like markers. The browser artifact job scans the web app `dist` and the packed `packages/browser-engine` tarball right after packing, before the package is installed. The check compares both copies byte for byte and scans them once. The opt-in staging candidate and the qualified production build are scanned in the steps that build them.
    The graph scan also denies packages that need a native C compiler or library: a few known names, and every `*-sys` package not listed as pure Rust in the script. It includes build dependencies, but it judges by name, so it misses a crate that compiles C through `cc` under another name.
  - **The legacy `browser-engine-worker`** (no arguments). It scans that crate's graph and its release WASM until the engine is retired.
- The script needs Node.js; the logic is in `browser-dependency-guardrails.mjs`. It fails on a missing or invalid WASM module, on copies that differ, on a malformed graph or one not rooted at the expected package, and when `cargo tree` fails. `--shipped` also requires exactly one engine WASM file at the expected path in each target, and refuses the `AXON_BROWSER_*` overrides. It logs the path, size, and SHA-256 of each artifact.
- Limits: the artifact scan looks for known names, not for secret values. A denied crate is visible in the bytes only if it left a panic location or module path there, so the graph scan is the primary dependency check. JavaScript in the bundle and the private Delta facade (`.wasm.br`) in the staging candidate are not scanned. A failed scan fails the job and blocks the preview tarball upload, but the job still uploads the same engine WASM for the macOS tests and, when configured, encrypted failure diagnostics that include the tarball.
- Set `AXON_BROWSER_DEPENDENCY_PACKAGE` to scan one WASM file for another package; the Daxis release evidence runner uses `axon-web-wasm` with the built `axon_web_wasm.wasm` artifact.
- `tests/security/verify_browser_dependency_guardrails_test.sh` plants denied crates, secret-like markers, bad graphs, and missing, ambiguous, misplaced, or invalid artifacts, and checks that each fails and that a clean artifact passes.

Useful local commands:

- `bash tests/security/verify_browser_dependency_guardrails.sh`
- `bash tests/security/verify_browser_dependency_guardrails.sh --shipped apps/axon-web/dist` (after `npm run build` in `apps/axon-web`)
- `env AXON_BROWSER_DEPENDENCY_PACKAGE=axon-web-wasm bash tests/security/verify_browser_dependency_guardrails.sh target/wasm32-unknown-unknown/release/axon_web_wasm.wasm`
- `bash tests/security/verify_browser_dependency_guardrails_test.sh`
- `cargo test -p wasm-http-object-store --locked`
- `cargo test -p delta-control-plane --locked`
- `cargo test -p wasm-query-runtime --locked`

Supporting docs:

- `docs/program/browser-release-integration-runbook.md` covers repo-owned troubleshooting for guardrail failures and fallback behavior.

This directory still does not contain service-level EPIC-03 security checks because `services/query-api` is not in this repository. Signed URL issuance, proxy-mode request issuance, audit logging, and production-shape CORS/origin validation remain external blockers outside repo-owned browser-engine success claims.
Proxy-mode reads and persistent browser-cache backends are also not implemented in repo and must not be implied by the worker/session shell coverage above.
