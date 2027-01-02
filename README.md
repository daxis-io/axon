# Axon

Axon is an embeddable query engine and SQL workbench for open lakehouse data. It reads Delta tables and Parquet files directly from the browser. DataFusion, compiled to WebAssembly, uses byte-range reads and runs SQL in the tab. Supported browser queries need no warehouse or query service.

> Axon is early. It supports a bounded set of tables and SQL, and interfaces will change.

## Quick start

You need [rustup](https://rustup.rs) and Node.js 24.

```bash
git clone https://github.com/daxis-io/axon.git
cd axon
cargo install wasm-bindgen-cli --version 0.2.118 --locked

cd apps/axon-web
npm ci
npm run dev
```

Open <https://127.0.0.1:5173>. The dev server uses a local certificate, so your browser may warn about it.

To use Axon in your own app, see the [browser package](packages/browser-engine/README.md).

## What it supports

- **Data:** local Delta tables, and public Delta tables on GCS, S3 or Cloudflare R2. The SDK also reads Parquet files and data your host provides.
- **SQL:** single-table queries with filters, grouping, aggregates, ordering and limits.
- **Not supported:** top-level joins, CTEs and set operations, or Delta tables that require column mapping, timestamp NTZ, change data feed or deletion vectors.

When the browser cannot run a query, Axon returns a typed error and does not automatically rerun it elsewhere. The [compatibility matrix](docs/program/browser-delta-compatibility-matrix.md) has the details.

## Repository

| Path | Contents |
|---|---|
| [`apps/axon-web/`](apps/axon-web/README.md) | Workbench app and TypeScript SDK |
| [`crates/`](crates/) | Rust engine |
| [`packages/browser-engine/`](packages/browser-engine/README.md) | Preview npm package |
| [`dist-exec/`](dist-exec/README.md) | Distributed execution, a separate workspace |
| [`docs/`](docs/) | Architecture, decisions and release gates |

Start with the [architecture overview](docs/program/axon-workbench-architecture.md).

## Development

```bash
# From the repository root
cargo check --workspace --locked

# From apps/axon-web
npm test
npx playwright install chromium firefox webkit    # once
npm run test:browser
```

[CI](.github/workflows/ci.yml) has the full set of root workspace and browser checks.

## Status

- The Daxis-facing `axon-web-wasm` browser DataFusion app is the default worker. The legacy `browser-engine-worker` is kept for compatibility evidence.
- Delta snapshot reconstruction is already repo-owned in `wasm-delta-snapshot`, but the app now uses Delta Kernel.
- The legacy query session is in-memory only; OPFS / IndexedDB persistence is deferred.
- Host applications handle signed URL issuance, proxy-mode request issuance, audit logging, and CORS/origin validation.

## License

Apache License 2.0. See [LICENSE](LICENSE). Report vulnerabilities through the [security policy](SECURITY.md).
