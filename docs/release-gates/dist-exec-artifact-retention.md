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

Run this in Bash with GNU tar and coreutils. Set `RUN` and `ATTEMPT` from the
listing above, and start with a new output directory.

```bash
set -euo pipefail
RUN='REPLACE_WITH_RUN_ID'
ATTEMPT=1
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

To check the source input hashes independently, run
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
and size guards. The front-door archive
keeps the ESM bundle of `src/index.js` with the named `StopStatus` export,
not the local entry or its stand-ins. Both hosted Wrangler templates are
retained unchanged with placeholders and are not deployment receipts.

GitHub retention is requested for 30 days, subject to repository settings.
Keep the two original archives and their run and artifact IDs together if
the evidence needs to outlive GitHub retention.
