# Owner runbook for one hosted Ballista query

**Keep STOP present until the kit shows its proof.** Run this from your Mac
after the kit is merged and the offline job passes. Use a private scratch
directory and a terminal you control. The kit refuses CI.

1. **Prepare the inputs.** Use the merged checkout and an up-to-date local
   `origin/main`. Supply the exact scan JavaScript and WASM, sealed fixture,
   three Worker bundles, pinned Wrangler 4.177.0 and Node 22.19.0, and daemonless
   Skopeo. Use `stage.py` with an installed esbuild to prepare bundle and fixture
   inputs offline. Put the emitted hashes, Wrangler CLI hash, approved account,
   run ID, diagnostic setting, and approved GitHub image build and digest in the
   manifest. `kit.py dry-run --manifest MANIFEST` prints the plan and exact
   manifest SHA-256 without credentials or network.

2. **Approve this one plan.** Write a private approval file for that SHA-256.
   Approve the exact names and bytes, three Workers, one standard-1 Container
   app, one image, three buckets, the authenticated Wrangler bridge session,
   the token policy, the diagnostic setting, and deletion of everything the
   kit creates. Approve one attempt and a ten-minute cutoff with $1 of expected
   new usage. Ten minutes at full standard-1 CPU, memory and disk would cost
   about $0.013 at published overage rates, plus Workers, Durable Objects, logs,
   R2 and any image charges. The $1 estimate cannot cap the invoice. Record recent
   dashboard allowances and spending restrictions in the approval.
   [Container pricing](https://github.com/cloudflare/cloudflare-docs/blob/production/src/content/docs/containers/platform/pricing.mdx)

3. **Approve image publication separately.** The input is one GitHub-built
   linux/amd64 PR 1 supervisor image. After separate approval, use the PR 1
   staged inputs, pinned BuildKit and release build flags on a GitHub runner.
   Have that publish job push one amd64 manifest without attestations or a
   manifest index to `ghcr.io/daxis-io/axon-ballista:<owner-selected-tag>`.
   Supply package-write permission only to that job. Record its GitHub run,
   build commit and the published manifest digest. The kit only accepts the source by digest.
   Its separate copy approval covers exactly that manifest and its referenced
   blobs at the unique tag printed by dry run under
   `registry.cloudflare.com/<account>/axon-ballista-<run-id>:attempt`. Skopeo
   streams the copy without Docker. The app uses the verified registry digest.
   This kit has no GHCR publishing command.

4. **Preflight, then run.** Give the kit the manifest, approval, private state
   directory, staged inputs, and the three tool paths. Enter credentials at its
   hidden prompts or through an inherited pipe. Use a short-lived account token
   scoped to Workers scripts and DO reads, Containers, R2, account and token
   reads, and Workers observability reads. Use a separate short-lived registry
   pull password for read-only inventory. Keep the approved token valid through
   the cutoff and cleanup. The kit generates the two Worker secrets in memory.
   Run `preflight` first. Only proceed after its checks pass.

5. **Release STOP once.** The kit creates the buckets, confirms STOP, uploads
   the fixture, copies the image, and finishes all deployments and secrets.
   It checks the private bridge and proves STOP prevents a claim or start.
   Type the exact confirmation it prints to remove STOP and authorize the
   single query. Leave the Mac awake on AC power. The detached watchdog uses
   `caffeinate` and survives closing the terminal or killing the main process.
   If the Mac sleeps anyway, the watchdog compares its wall clock on wake.
   It cannot contact the provider while asleep or offline.

6. **Stop and check cleanup.** Restoring STOP rejects the answer, but can take
   about 47 seconds during the query or 68 seconds during startup to reach
   forced teardown. For an immediate stop, delete the recorded Container app
   by ID. The watchdog restores STOP and deletes the recorded app and door at
   ten minutes. Use `teardown` with the same manifest, approval and state after
   any interruption. Use `verify` to compare inventories and confirm no owned
   resources remain. Resolve any reported identity mismatch by inspecting its
   exact name and ID. Review query, shutdown and teardown verdicts separately,
   check billing after usage posts, then revoke the credentials.

[Manifest, commands, and provider checks](README.md)
