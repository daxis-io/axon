# Retain dist-exec artifacts from main

Use **Retain dist-exec artifacts** to archive the Linux/amd64 benchmark and both
hosted Worker build outputs at one source commit. When the selected commit
contains the guarded revenue entry, the workflow also archives that front-door
bundle and the Linux/amd64 coordinator, native executor and revenue adapter.
When the selected commit contains the full strict-private M3 graph, the same
Worker archive also retains the private front door, scan config and loopback
bridge. The source gate rejects a partial private graph. Earlier commits
without the graph keep their original payload layout.
The workflow uses a pinned Bookworm builder for native executables. Cargo, npm,
APT and GitHub Actions fetch build inputs. The archives contain Worker modules,
configuration templates and standalone executables. Published images, live
container bindings, deployment credentials and provider qualification are
separate from this workflow.

## Run

Once the workflow is on `main`, dispatch it on `main` in `daxis-io/axon`.
Set `SHA` to the complete 40-digit lowercase source SHA. Give the SHA that you
intend to qualify, not a branch, tag, or abbreviated SHA. The workflow accepts
only commits on the first-parent history of the dispatch's `main` commit.
Choose a commit with the hosted scan and front-door build inputs. Main
membership alone does not guarantee that the commit has them.

The source gate uses checkout's read-only token to fetch full history at
the dispatched commit. Checkout removes its auth before the first-parent
check, which rejects shallow history and makes no network requests.

```bash
repo=daxis-io/axon
workflow=dist-exec-retain.yml
SHA='REPLACE_WITH_FULL_SOURCE_SHA'
gh workflow run "$workflow" --repo "$repo" --ref main -f "source_sha=$SHA"
gh run list --repo "$repo" --workflow "$workflow" --event workflow_dispatch \
  --branch main --limit 10 --json databaseId,displayTitle,headSha,attempt,status,url
```

Select the new run whose title contains your exact source SHA. The run's
`headSha` is the workflow revision, which can differ from the built source.
Use a fresh dispatch if a job fails, so all archives come from the same run
and attempt. Artifact names include the attempt to avoid overwriting output.

## Download and verify

Run this from the root of a clean checkout of the selected source with Bash,
GNU tar and coreutils. Set `SHA` to the source you requested, and set `RUN`
and `ATTEMPT` from the run listing. The script checks the selected Git tree to
determine which archives and payload files to expect.

```bash
set -euo pipefail
repo=daxis-io/axon
SHA='REPLACE_WITH_FULL_SOURCE_SHA'
RUN='REPLACE_WITH_RUN_ID'
ATTEMPT=1
if [[ ! "$SHA" =~ ^[0-9a-f]{40}$ || ! "$RUN" =~ ^[1-9][0-9]*$ || ! "$ATTEMPT" =~ ^[1-9][0-9]*$ ]]; then
  printf 'Set SHA, RUN, and ATTEMPT before downloading.\n' >&2
  exit 1
fi
test "$(git rev-parse HEAD)" = "$SHA"
test -z "$(git status --porcelain --untracked-files=no)"
guarded_entry=dist-exec/crates/front-door/worker/src/synthetic-hosted.js
prefixes=(axon-dist-bench-linux-amd64 axon-dist-exec-hosted-workers)
if git cat-file -e "$SHA:$guarded_entry" 2>/dev/null; then
  prefixes+=(axon-dist-exec-guarded-native-linux-amd64)
fi
gh run watch "$RUN" --repo "$repo" --exit-status
receipt=$(mktemp -d)
gh api --paginate "repos/$repo/actions/runs/$RUN/artifacts" \
  --jq '.artifacts[] | {id, name, digest, expired, expires_at}' \
  | tee "$receipt/github-artifacts.jsonl"

for prefix in "${prefixes[@]}"; do
  name="$prefix-$SHA-attempt-$ATTEMPT"
  dir="$receipt/$name"
  gh run download "$RUN" --repo "$repo" --name "$name" --dir "$dir"
  mkdir "$dir/payload"
  tar -xzf "$dir/retained.tar.gz" -C "$dir/payload"
  sha256sum -c "$dir/payload/INPUTS.sha256"
  (
    cd "$dir/payload"
    sha256sum -c SHA256SUMS
    grep -Fx "source_sha=$SHA" build.txt
    grep -Fx 'tracked_tree=clean' build.txt
    grep -Fx "run_id=$RUN" build.txt
    grep -Fx "run_attempt=$ATTEMPT" build.txt
  )
done

native="$receipt/axon-dist-bench-linux-amd64-$SHA-attempt-$ATTEMPT/payload"
workers="$receipt/axon-dist-exec-hosted-workers-$SHA-attempt-$ATTEMPT/payload"
guarded="$receipt/axon-dist-exec-guarded-native-linux-amd64-$SHA-attempt-$ATTEMPT/payload"
test -x "$native/axon-dist-bench"
grep -Fx "cargo:rustc-env=AXON_BENCH_REVISION=$SHA" "$native/build-identity.txt"
grep -Fx 'cargo:rustc-env=AXON_BENCH_TRACKED_TREE=clean' "$native/build-identity.txt"
test -s "$workers/scan-leaf/build/index.js"
test -s "$workers/scan-leaf/build/index_bg.wasm"
test -s "$workers/front-door/src/index.js"
if git cat-file -e "$SHA:$guarded_entry" 2>/dev/null; then
  test -s "$workers/front-door/src/synthetic-hosted.js"
  for bin in axon-front-door axon-native-executor axon-orders-revenue; do
    test -x "$guarded/$bin"
  done
fi
if git cat-file -e "$SHA:dist-exec/crates/front-door/worker/src/index.private.js" 2>/dev/null; then
  test -s "$workers/front-door/src/index.private.js"
  cmp dist-exec/crates/front-door/worker/wrangler.private.toml "$workers/front-door/wrangler.private.toml"
  cmp dist-exec/crates/scan-leaf-worker/wrangler.private.toml "$workers/scan-leaf/wrangler.private.toml"
  for file in bridge.js wrangler.toml; do
    path="tools/private-bridge/$file"
    cmp "dist-exec/crates/front-door/worker/$path" "$workers/front-door/$path"
  done
  test -s "$workers/scan-leaf/wrangler.private.retained.json"
  test -s "$workers/private-bootstrap/stub.mjs"
  test -s "$workers/private-bootstrap/wrangler.json"
  test -z "$(find "$workers" -name .wrangler -print)"
  cmp dist-exec/crates/scan-leaf-worker/package-lock.json "$workers/scan-leaf/package-lock.json"
  grep -Fx 'retained_scan_js_and_wasm=byte_identical' "$workers/private-scan-validation.txt"
  grep -Fx "source_tree=$(git rev-parse 'HEAD^{tree}')" "$workers/build.txt"
  grep -Fx "dist_exec_tree=$(git rev-parse HEAD:dist-exec)" "$workers/build.txt"
fi
printf 'Verified archives under %s\n' "$receipt"
```

The download checks each archive's `INPUTS.sha256` against that checkout.
The receipts identify the workflow and source commits, Git trees, runner,
Rust version and tool hashes. Both native jobs record the selected workspace
manifest, lockfile, and Rustup override, plus the hashes of the Cargo
configuration files discovered from `dist-exec` through its parents and
`CARGO_HOME`. The configuration receipt records the directories where
neither Cargo configuration filename exists. Find GitHub-hosted image revisions in
the runner report or job log. The receipts hash the build environment's
OS-release file, Bash, Git, tar and sha256sum. These hashes are not a digest
of the whole runner VM. Only the native build container has a pinned image
digest. The Worker receipt includes the original npm lock and the
versions and hashes of the actual build tools. `SHA256SUMS` covers every
payload file except itself. GitHub's artifact digest refers to the outer
download ZIP, not the tarball or the payload files.

The native archive preserves executable mode and carries the benchmark
build-script identity, ELF and dynamic-library evidence, and output from
`--help` on Bookworm (glibc 2.36). This is not an execution check on the
eventual benchmark VM.

The guarded native archive keeps the coordinator and executor binaries built
with the same individual Cargo package selections as their Dockerfiles, the
revenue adapter, and the coordinator's pricing and spend-guard configuration.
It records ELF and dynamic-library checks, coordinator CLI help, and startup
refusals for a missing executor secret and an adapter profile hash mismatch.
It contains standalone executables. The hosted topology still requires
published container images and a separately configured deployment.

The scan archive keeps the entire hosted `worker-build` output, including its
JS entry, WASM, and generated sidecars. Its WASM must carry the hosted STOP
service route, exclude the local `CONTROL` binding, and pass the CI time
and size guards. The Worker archive keeps the generic hosted front-door bundle at
`src/index.js` and the guarded revenue bundle at `src/synthetic-hosted.js`
when present. Both export the named `StopStatus` service. Use the guarded
entry and the dedicated topology described in the
[orders revenue adapter README](../../dist-exec/crates/orders-revenue/README.md)
for revenue. The archived Wrangler templates contain placeholders and require
configuration before deployment.

### Strict-private M3 Worker payload

The archive keeps the compiled `front-door/src/index.private.js` with
`LeafOutbound`, `NativeOutbound`, `StopStatus`, and the Durable Object
exports. The original `wrangler.private.toml` for each Worker and both files
under `front-door/tools/private-bridge/` come from the pinned source. The
private config checks enforce disabled `workers.dev` and previews, no routes,
the door's fixed `LEAF` binding, the scan's named `STOP_STATUS` binding and
the bridge's remote `DOOR` binding on loopback. The archive uses the same
`scan-leaf/build/` bytes for hosted and private deployments.

The source scan TOML includes a custom build. Use the derived
`scan-leaf/wrangler.private.retained.json` for the retained scan Worker. It
preserves the private bindings, removes the custom build and opts out of
Wrangler bundling. The retention run stages a scratch copy for the locked
Wrangler dry-run, compares its output to the original scan JS and WASM byte
for byte, and checks the payload for `.wrangler` before sealing. The front-door
bundle can also be staged directly with `--no-bundle`. See
[Wrangler bundling](https://developers.cloudflare.com/workers/wrangler/bundling/).

The Worker job selects Node 22 and uses Ubuntu 24.04's `python3` for TOML
validation and config generation. The private Worker receipt records the
actual Node, npm, Python and Wrangler versions in `worker-tools.txt`.
Use Node 22 for the local dry-runs and the same `npm ci` flags as CI against
the archived manifest and lockfile. The local dry-runs use the already
generated config and require no Python.

In a fresh Bash shell, set `workers` to the absolute path of the verified
Worker payload from the download procedure. Run Wrangler from scratch copies
so its project metadata and output stay separate from the verified files.

```bash
set -euo pipefail
workers='/absolute/path/to/axon-dist-exec-hosted-workers-SHA-attempt-N/payload'
test "$(node -p 'process.versions.node.split(".")[0]')" = 22
scratch=$(mktemp -d)
cp "$workers/scan-leaf/"{package.json,package-lock.json} "$scratch/"
cp -R "$workers/"{front-door,scan-leaf,private-bootstrap} "$scratch/"
(
  cd "$scratch"
  npm ci --ignore-scripts --no-audit --no-fund
)
wrangler="$scratch/node_modules/.bin/wrangler"
export WRANGLER_SEND_METRICS=false
(
  cd "$scratch/front-door"
  "$wrangler" deploy --config wrangler.private.toml --no-bundle --dry-run --outdir "$scratch/door"
  cmp "$workers/front-door/src/index.private.js" "$scratch/door/index.private.js"
  "$wrangler" deploy --config tools/private-bridge/wrangler.toml --dry-run --outdir "$scratch/bridge"
)
(
  cd "$scratch/scan-leaf"
  "$wrangler" deploy --config wrangler.private.retained.json --dry-run --outdir "$scratch/scan"
  cmp "$workers/scan-leaf/build/index.js" "$scratch/scan/index.js"
  cmp "$workers/scan-leaf/build/index_bg.wasm" "$scratch/scan/index_bg.wasm"
)
(
  cd "$scratch/private-bootstrap"
  "$wrangler" deploy --config wrangler.json --dry-run --outdir "$scratch/bootstrap"
)
test -z "$(find "$workers" -name .wrangler -print)"
```

The separate `private-bootstrap/` stub is for Plan A in the
[private deployment runbook](../../dist-exec/crates/front-door/worker/PRIVATE.md).
It has the scan Worker's name, disabled public ingress and previews, zero
bindings, and always returns 503. Use the real retained scan after the
runbook's closed-door step. Provider acceptance of the circular binding
sequence, container interception and the remote bridge still require the
runbook's live qualification.

GitHub retention is requested for 30 days, subject to repository settings.
Keep the original archives and their run and artifact IDs together if
the evidence needs to outlive GitHub retention.

## Pinned qualification evidence

Source `1f49645f0b7f7d6f264b44a698271128a05b5ac1` passed the dist-exec
build and smoke checks in [run 48896916035](https://github.com/daxis-io/axon/actions/runs/48896916035).
That run had zero downloads. The artifact-only [run 48901317469](https://github.com/daxis-io/axon/actions/runs/48901317469)
produced and passed download verification for all three archives.

| Payload | Verified artifact from 48901317469 |
| --- | --- |
| Hosted Worker JS/WASM and front-door bundles | [16584823968](https://github.com/daxis-io/axon/actions/runs/48901317469/artifacts/16584823968) |
| Guarded Linux/amd64 executables | [16587087315](https://github.com/daxis-io/axon/actions/runs/48901317469/artifacts/16587087315) |
| Linux/amd64 benchmark | [16584149528](https://github.com/daxis-io/axon/actions/runs/48901317469/artifacts/16584149528) |

Download verification for run 48901317469 checked each GitHub ZIP digest and
the files extracted from each retained tarball against its `SHA256SUMS`.
The archived receipts recorded the source commit and input hashes. Their Git
tree fields were blank. The independent verifier resolved the root and
`dist-exec` tree IDs from the exact source commit and recorded them separately
from the archived build metadata.

[Run 48903878629](https://github.com/daxis-io/axon/actions/runs/48903878629)
has verified tree-bearing [Worker](https://github.com/daxis-io/axon/actions/runs/48903878629/artifacts/16586322676),
[benchmark](https://github.com/daxis-io/axon/actions/runs/48903878629/artifacts/16586874624)
and [guarded Linux](https://github.com/daxis-io/axon/actions/runs/48903878629/artifacts/16587608899)
receipts.

All three archives in [run 48908601891](https://github.com/daxis-io/axon/actions/runs/48908601891)
were built from source `1f49645f0b7f7d6f264b44a698271128a05b5ac1` using
workflow commit `bbaf4d7866ed3f6653c702f87a5dabfd76aa4b50`. The temporary
`polly/retain-guarded-revenue-runtime-ci` dispatch gate checked the source
against the first-parent history of main. The main-only dispatch path still
requires a post-merge run.

Download verification passed for the
[Worker archive](https://github.com/daxis-io/axon/actions/runs/48908601891/artifacts/16588885001)
with parser controls, the
[Linux benchmark archive](https://github.com/daxis-io/axon/actions/runs/48908601891/artifacts/16587538146),
and the
[guarded Linux archive](https://github.com/daxis-io/axon/actions/runs/48908601891/artifacts/16590151342).
The guarded job uses the shared `seal` step. Its `build.txt` records the
workflow and source commits, both Git tree IDs, and the rustc and Cargo
identities. The same archive includes `rust-tools.sha256` and the expanded
native Cargo input receipt.

The retained scan WASM and guarded front door were observed running in local
workerd with emulated bindings, including the named STOP service. That check
has no archived receipt. Image publication, live deployment and the full
Turntable loopback remain separate gates.

- **Worker layout and locks.** The published `worker-build` 0.9.0 crate records
  workers-rs revision `fcc2fae203cf6d3f9f1e074713772cfafc9793e5`.
  Its [build options and path resolution](https://github.com/cloudflare/workers-rs/blob/fcc2fae203cf6d3f9f1e074713772cfafc9793e5/worker-build/src/build/mod.rs#L151-L244)
  accept an absolute `--out-dir`; the custom profile and trailing Cargo
  arguments go to Cargo, and `--no-opt` skips wasm-opt. The
  [bundler](https://github.com/cloudflare/workers-rs/blob/fcc2fae203cf6d3f9f1e074713772cfafc9793e5/worker-build/src/main.rs#L470-L487)
  emits ESM `index.js` with sibling `index_bg.wasm`, and the
  [output finalizer](https://github.com/cloudflare/workers-rs/blob/fcc2fae203cf6d3f9f1e074713772cfafc9793e5/worker-build/src/main.rs#L118-L135)
  commits the generated files from staging. At the Axon source pin,
  `dist-exec/Cargo.toml:43–48` defines the size-optimized profile and
  `dist-exec/Cargo.lock:4575–4577` pins wasm-bindgen 0.2.130. CI downloaded
  that CLI and esbuild 0.28.2 during smoke. Retention supplies the locked Cargo
  CLI and npm esbuild binaries of those versions explicitly. In
  [retention run 48852710913](https://github.com/daxis-io/axon/actions/runs/48852710913/job/150230100667),
  Node 22 rejected the generated `import source Y from "./index_bg.wasm"`
  syntax. The scan check feeds esbuild 0.28.2 the original staged JS in ESM
  transform mode and discards the output. The same invocation must accept a
  source-phase Worker import and reject malformed ESM after that import.
  `scan-js-validation.txt` records both controls and the staged file result.
  esbuild checks the syntax it supports without resolving the WASM module or
  evaluating the Worker. The front-door ESM has no source-phase import and
  uses `node --input-type=module --check`.
- **Source paths and hosted bindings.** Shared source hashes cover the
  selected Cargo manifest and lockfile, the root and dist-exec Cargo config
  files when present, `rust-toolchain.toml` and the shipping fork pins.
  Worker inputs also cover the scan npm manifest and lockfile and both hosted
  Wrangler templates. Guarded native inputs also cover the three package
  manifests, both Dockerfiles, and the coordinator's pricing and spend-guard
  configuration. The whole dist-exec Git tree identifies the remaining build
  inputs, including the vendored Delta Kernel source. The scan
  template (lines 11–37) points to `build/index.js` with `TABLES`, `OUTPUT`,
  and `STOP_STATUS → axon-front-door/StopStatus`. The front-door template
  (lines 28–31, 59–62) points to `src/index.js` and owns `CONTROL`.
  The entry exports `StopStatus` (lines 13–22), and the scan's local
  `CONTROL` code is gated by `local-stop` (`scan-leaf-worker/src/lib.rs:309–345`).
- **Reachable benchmark identity.** Under `dist-exec/crates/dist-bench/`,
  `build.rs:42–70` emits the revision and tree status, and
  `src/fixtures.rs:333–355` embeds them with `env!`. CLI dispatch
  (`src/main.rs:938–939`) reaches the native baseline, which serializes the
  identity into its receipt and summary (`src/native.rs:230–240,263–265`).
  That is a live use of the revision, not just a build log field. The retention
  job still verifies the SHA in the actual executable before upload.
- **Action and container pins.** Release tags resolve to checkout v4.4.0
  (`11d5960a326750d5838078e36cf38b85af677262`), setup-node v4.4.0
  (`49933ea5288caeca8642d1e84afbd3f7d6820020`), and upload-artifact v4.6.2
  (`ea165f8d65b6e75b540449e92b4886f43607fa02`). The CI job's **Set up job**
  log shows the same checkout and setup-node commits. The
  `rust:1.95-bookworm` index digest
  `sha256:6258907abe69656e41cd992e0b705cdcfabcbbe3db374f92ed2d47121282d4a1`
  matches `dist-exec/crates/front-door/Dockerfile:7` and
  `dist-exec/crates/native-executor/Dockerfile:5`. A registry manifest read
  (no image layers pulled) verified the index digest and its linux/amd64
  manifest `sha256:4c2fd73ef19c5ef9d54bee03b06b2839a392604fbfcd578ed948b71b37c1d7fb`.
