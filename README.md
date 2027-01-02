# Axon

Axon is an embeddable query engine and SQL workbench for open lakehouse data. It reads Delta tables and Parquet files directly from the browser. DataFusion, compiled to WebAssembly, uses byte-range reads and runs SQL in the tab. Supported browser queries need no warehouse or query service.

> Axon is early. It supports a bounded set of tables and SQL, and interfaces will change. When it cannot answer a query correctly, it returns a typed error instead of a guess.

## Quick start

You need [rustup](https://rustup.rs) and Node.js 24. `rust-toolchain.toml` pins the Rust release and the `wasm32-unknown-unknown` target.

```bash
git clone https://github.com/daxis-io/axon.git
cd axon
cargo install wasm-bindgen-cli --version 0.2.118 --locked

cd apps/axon-web
npm ci
npm run dev
```

Open <https://127.0.0.1:5173>. The dev server uses a local certificate, so your browser may warn about it. `npm run dev` builds the release WASM module before it starts the server.

To embed Axon in your own page, start with the [embedding sketch](examples/embed/README.md), which shows the SDK, worker and WASM files your host must supply. You can also build `@axon/browser-engine`, a [preview npm package](packages/browser-engine/README.md), from this repository and install the tarball locally.

## What works today

### Data sources

| Source | Workbench app | TypeScript SDK |
|---|---|---|
| Local Delta table folder | Yes | Yes |
| Public Delta tables on GCS, S3 or Cloudflare R2 | Yes | Yes |
| Parquet files without a Delta log | No | Yes, through file descriptors |
| In-memory Arrow IPC streams | No | Yes, through `registerArrowIpcTable()` |
| Signed or proxied URLs | No general-purpose source | Yes, supplied by the host |
| Unity Catalog | Opt-in, through a broker and a separate private reader | Yes, with a host-supplied resolver |
| Delta Sharing | Not yet; the form is a placeholder | Yes |

Public R2 tables also need a public HTTPS origin and a published Delta log index, because public R2 endpoints do not list buckets. See the [web app guide](apps/axon-web/README.md).

### Queries

- Single-table SQL, including filters, projections, grouping, aggregates, ordering and limits.
- Partition and file-statistics pruning, and pinned Delta snapshot versions.
- Arrow IPC results, with query metrics and runtime budgets.
- Spill to the browser's private file system (OPFS) for grouped aggregates and sorts, where the browser supports it.

### Limits

The standard browser engine does not support:

- Top-level joins, CTEs, set operations, or reads from a second table.
- Delta tables that require column mapping, timestamp NTZ, change data feed or deletion vectors. The private reader has different limits.
- Partition columns other than string, boolean and integer types.

Common browser query errors:

| Code | Meaning |
|---|---|
| `invalid_request` | The SQL or request parameters are outside the supported scope. |
| `unsupported_feature` | The engine cannot support the requested schema, feature or operation. |
| `fallback_required` | The browser cannot run the request within its supported capabilities or budgets. |
| `resource_exhausted` | A required resource, such as operator memory or spill storage, is exhausted or unavailable. |

A browser refusal is final: Axon does not automatically rerun the query elsewhere. Separately, a host can return `remote_required` while it resolves a read, before browser execution starts. The [compatibility matrix](docs/program/browser-delta-compatibility-matrix.md) has the details.

## How it fits together

```text
        Workbench app  /  TypeScript SDK
                     │
                     ▼
              Lakehouse source
     local, object storage, catalog, share
                     │
                     ▼
        Snapshot and file descriptors
                     │
                     ▼
              Browser worker
      DataFusion WASM, byte-range reads
                     │
          ┌──────────┴──────────┐
          ▼                     ▼
  Arrow IPC + metrics     Typed refusal
```

- **Sources are separate from execution.** A provider describes how to open data. It does not decide where a query runs. See the [provider model](docs/program/provider-model.md).
- **The host owns product concerns.** Axon is the engine. The product embedding it supplies identity, tenancy, policy, governance and billing. Hosts also supply signed URL issuance, proxy-mode request issuance, audit logging, and CORS/origin validation.
- **The query engine receives browser-safe descriptors and approved read plans.** Hosts own credential issuance. The SDK's Delta Sharing client can also use an uploaded bearer profile to resolve a snapshot. See [integrations](docs/integrations/).

### Distributed execution

[`dist-exec/`](dist-exec/README.md) is a separate Cargo workspace for distributed Delta execution, with native and WASM executors. It is not a generally available hosted service.

An embedding host can route one authorized, snapshot-pinned Delta count to a [private dist-exec receiver](dist-exec/crates/orders-revenue/README.md#authorized-count-handoff) before browser execution starts. The host supplies the policy and endpoint. The path is qualified locally, and the workbench editor does not use it.

## Repository tour

| Path | Contents |
|---|---|
| [`apps/axon-web/`](apps/axon-web/) | Workbench app, TypeScript SDK and browser workers |
| [`crates/`](crates/) | Rust engine and contracts (root Cargo workspace) |
| [`packages/browser-engine/`](packages/browser-engine/) | Preview npm packaging |
| [`examples/`](examples/) | Embedding sketch |
| [`dist-exec/`](dist-exec/) | Distributed execution (separate workspace) |
| [`tests/`](tests/) | Conformance corpora, performance budgets and security guardrails |
| [`docs/`](docs/) | Architecture, decisions, integrations and release gates |
| [`poc/`](poc/), [`qualification/`](qualification/) | Experiments and qualification harnesses. The private reader is built from `poc/roeap-browser`. |

<details>
<summary>Main crates</summary>

**Shipped browser path**

The Daxis-facing `axon-web-wasm` browser DataFusion app is the default worker.

| Crate | Purpose |
|---|---|
| `axon-web-wasm` | WASM entry point, in `apps/axon-web` |
| `wasm-datafusion-session` | SQL scope checks, table registration and query sessions |
| `wasm-datafusion-poc` | Engine core, despite the name: DataFusion execution, Delta Kernel snapshots, Arrow IPC and spill |
| `wasm-query-runtime` | Descriptor validation, bootstrap and pruning; also contains a legacy SQL executor |
| `wasm-parquet-engine` | Parquet planning, footers and scans |
| `wasm-http-object-store` | HTTP and local byte-range reads; includes an OPFS extent cache the app does not use yet |
| `query-contract` | Shared request, response and refusal types |

**Reference and control plane**

| Crate | Purpose |
|---|---|
| `native-query-runtime` | Native reference for tests and fixture tooling; not deployed |
| `delta-runtime-support` | Delta feature detection and error mapping |
| `delta-control-plane` | Library for snapshot resolution and table policy |
| `contract-proto` | Generated protobuf contracts |

**Legacy, experimental or not wired up**

| Crate | Purpose |
|---|---|
| `wasm-delta-snapshot` | Delta snapshot reconstruction is already repo-owned here, but the app now resolves snapshots with Delta Kernel |
| `browser-engine-worker`, `browser-sdk` | The legacy `browser-engine-worker` artifact is kept as compatibility evidence; `browser-sdk` is its Rust envelope crate, not the TypeScript SDK |
| `wasm-query-session` | Legacy session, in-memory only; OPFS / IndexedDB session persistence is deferred |
| `query-router` | Browser-or-native decision model; nothing links it |
| `wasm-datafusion-planner-poc` | Planner-only experiment |
| `udf-abi`, `udf-host-wasi` | Placeholders for hosted UDFs |

</details>

## Development

### Rust

Run from the repository root. These commands do not cover `dist-exec/`, a separate workspace with its own lockfile and [CI workflow](.github/workflows/dist-exec.yml).

```bash
cargo check --workspace --locked

cargo test -p query-contract --locked
cargo test -p native-query-runtime --locked
cargo test -p wasm-query-runtime --locked

# Confirm the browser crates build for WASM
cargo check --locked --target wasm32-unknown-unknown \
  -p axon-web-wasm -p wasm-datafusion-session \
  -p wasm-query-runtime -p wasm-http-object-store \
  -p wasm-parquet-engine -p wasm-delta-snapshot \
  -p browser-sdk -p browser-engine-worker

# Run one crate's WASM smoke tests
cargo test -p wasm-parquet-engine --target wasm32-unknown-unknown --locked --test wasm_smoke
```

### Web app

Run from `apps/axon-web/`. Browser tests use `https://127.0.0.1:5173` by default. Locally, Playwright reuses a server already running there or starts one.

```bash
npm test                                          # unit tests
npm run test:sdk                                  # SDK tests
npx playwright install chromium firefox webkit    # once
npm run test:browser                              # browser tests; rebuilds WASM
npm run build                                     # production build
```

### Further checks

- [Performance budgets and WASM size gates](tests/perf/README.md)
- [Security guidance and dependency guardrails](tests/security/README.md)
- [Optional GCS smoke tests](crates/native-query-runtime/tests/native_runtime.rs), which need Application Default Credentials and `AXON_GCS_TEST_*` variables
- [Root workspace and browser CI checks](.github/workflows/ci.yml)

## Documentation

- **Architecture:** [workbench architecture](docs/program/axon-workbench-architecture.md), [engine strategy](docs/program/browser-lakehouse-engine-strategy.md), [decision records](docs/adr/README.md)
- **Embedding:** [embedding and deployment](docs/program/browser-embedding-deployment.md), [descriptor materialization](docs/program/browser-owned-descriptor-materialization.md), [observability contract](docs/program/browser-observability-contract.md)
- **Releases:** [release handoff](docs/program/browser-lakehouse-release-handoff.md), [integration runbook](docs/program/browser-release-integration-runbook.md), [launch checklist](docs/release-gates/browser-wasm-delta-gcs-launch-checklist.md), [external blockers](docs/release-gates/browser-wasm-delta-gcs-external-blockers.md)

## Security

To report a vulnerability, see the [security policy](SECURITY.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
