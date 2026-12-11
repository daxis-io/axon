# Retain dist-exec artifacts from main

Use **Retain dist-exec artifacts** to archive the Linux/amd64 benchmark and both
hosted Worker build outputs at one source commit. This only prepares artifacts.
It does not deploy, run a benchmark, contact Cloudflare or AWS, or build,
push, or tag any image. It needs no provider credentials. The native job
pulls the pinned Bookworm builder used by the image workflow, but does not
run that workflow. Cargo, npm, APT, and GitHub Actions still fetch build inputs.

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
Use a fresh dispatch if a job fails, so both archives come from the same run
and attempt. Artifact names include the attempt to avoid overwriting output.

## Download and verify

Run this in a fresh Bash shell with GNU tar and coreutils. Set `SHA` to the
source you requested, and `RUN` and `ATTEMPT` to the ID and attempt shown in
the run listing. This creates a new output directory.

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
gh run watch "$RUN" --repo "$repo" --exit-status
receipt=$(mktemp -d)
gh api --paginate "repos/$repo/actions/runs/$RUN/artifacts" \
  --jq '.artifacts[] | {id, name, digest, expired, expires_at}' \
  | tee "$receipt/github-artifacts.jsonl"

for prefix in axon-dist-bench-linux-amd64 axon-dist-exec-hosted-workers; do
  name="$prefix-$SHA-attempt-$ATTEMPT"
  dir="$receipt/$name"
  gh run download "$RUN" --repo "$repo" --name "$name" --dir "$dir"
  mkdir "$dir/payload"
  tar -xzf "$dir/retained.tar.gz" -C "$dir/payload"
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
test -x "$native/axon-dist-bench"
grep -Fx "cargo:rustc-env=AXON_BENCH_REVISION=$SHA" "$native/build-identity.txt"
grep -Fx 'cargo:rustc-env=AXON_BENCH_TRACKED_TREE=clean' "$native/build-identity.txt"
test -s "$workers/scan-leaf/build/index.js"
test -s "$workers/scan-leaf/build/index_bg.wasm"
test -s "$workers/front-door/src/index.js"
printf 'Verified archives under %s\n' "$receipt"
```

To check the source input hashes independently, use the same shell and run
`sha256sum -c "$native/INPUTS.sha256"` and
`sha256sum -c "$workers/INPUTS.sha256"` from the root of a clean checkout of
`SHA`. Both receipts identify the workflow and source commits, runner,
Rust version and tool hashes. GitHub-hosted image revisions are reported by
the runner or in the job log. The receipts hash the build environment's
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

The scan archive keeps the entire hosted `worker-build` output, including its
JS entry, WASM, and generated sidecars. Its WASM must carry the hosted STOP
service route, exclude the local `CONTROL` binding, and pass the CI time
and size guards. The front-door archive keeps the ESM bundle of
`src/index.js` with the named `StopStatus` export,
not the local entry or its stand-ins. Both hosted Wrangler templates are
retained unchanged with placeholders and are not deployment receipts.

GitHub retention is requested for 30 days, subject to repository settings.
Keep the two original archives and their run and artifact IDs together if
the evidence needs to outlive GitHub retention.

## Pinned qualification evidence

Reference source `a3f07b7acf5d1f563961e61b738b63f7a000c62b`. The
[successful dist-exec Worker job](https://github.com/daxis-io/axon/actions/runs/48805077739/job/150053114679)
used Rust 1.95.0 and Node 22.23.5 on Ubuntu 26.04. Its **Build hosted Worker
WASM** and **Check hosted Worker WASM time guard and size** steps built with
`--profile release-worker --no-opt -- --locked` and passed the start, metrics,
and time guards at 7,586,384 raw bytes (67,108,864 limit) and 1,747,706 gzip
bytes (reported, not capped). Retention uses Ubuntu 24.04 and does not
claim the same bytes.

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
  CLI and npm esbuild binaries of those versions explicitly. At source
  `df29a8d30f915193003c59aa3689b94c39a32260`, retention built and bundled the
  scan Worker before Node 22.23.5 rejected the generated
  `import source Y from "./index_bg.wasm"` syntax.
  [Retention run 48852710913, Worker job 150230100667](https://github.com/daxis-io/axon/actions/runs/48852710913/job/150230100667).
  Node added WASM source-phase imports in v24.0.0.
  [Node ESM documentation](https://github.com/nodejs/node/blob/v24.0.0/doc/api/esm.md#wasm-source-phase-imports).
  The scan check uses the same locked esbuild 0.28.2 binary as the bundler
  to parse the staged JS on stdin and discards the transform output. The
  front door still uses `node --input-type=module --check`. Both checks
  parse without evaluating the Worker.
- **Source paths and hosted bindings.** The pinned Git tree contains every
  `INPUTS.sha256` path: `rust-toolchain.toml`, `.github/shipping-fork-pins.toml`,
  `dist-exec/{Cargo.lock,Cargo.toml,.cargo/config.toml}`, and under
  `dist-exec/crates/`, `scan-leaf-worker/{package.json,package-lock.json,wrangler.hosted.toml}`
  and `front-door/worker/wrangler.hosted.toml`. It also contains the benchmark
  and scan manifests, `dist-exec/vendor/delta_kernel/Cargo.toml`, and the
  front door's `worker/src/index.js`. The scan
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

Still pending a post-merge dispatch are the retention job's checkout on GitHub,
the actual Bookworm link/load and embedded-SHA check, the staged hosted WASM
and its STOP/size guards, and upload plus download verification of both
archives from one successful run. Existing CI is evidence for the pinned
source build, not for the retention workflow or the downloaded artifacts.
