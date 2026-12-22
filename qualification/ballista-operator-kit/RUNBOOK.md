# Owner runbook for one hosted Ballista query

**Keep STOP present until the kit shows its proof.** Use the merged checkout on
one Mac, a private state directory, a logged-in desktop, and a terminal you
control. Pause other deployments and resource changes on the account until
teardown is verified. The one-use record is per Mac. Use this approval on one
Mac only and preserve its state and one-use record.

1. **Prepare the inputs.** Refresh local `origin/main`. Supply the two pinned
   scan files, Wrangler 4.177.0 with Node 22.19.0, daemonless Skopeo, and esbuild.
   Run `stage.py` to prepare the fixture and Worker bundles from the merged
   commit. Use its emitted pins in the manifest. The kit rebuilds and compares
   the Worker bundles before preflight or run. Use `kit.py dry-run` to review the
   exact names and manifest digest without credentials.

2. **Approve the plan.** Give the kit a private approval file for that digest.
   Approve three private Workers, one standard-1 app, one image copy, three
   temporary buckets, the authenticated bridge, the token policy, the diagnostic
   setting, and exact teardown. Approve one query and a ten-minute cutoff with
   $1 expected new usage. Ten minutes of full standard-1 compute costs about
   $0.013 at overage rates. A forgotten app can cost about **$1.78 per day at
   full CPU**, before Workers, Durable Objects, logs, R2 and image charges.
   Record dashboard allowances and spending restrictions. The readings expire
   after ten minutes. The estimate cannot cap the invoice.
   [Container pricing](https://github.com/cloudflare/cloudflare-docs/blob/production/src/content/docs/containers/platform/pricing.mdx)

3. **Approve image publication separately.** [PR #357](https://github.com/daxis-io/axon/pull/357)
   is a prerequisite. Approve the public GHCR package and image publication
   before using its workflow. Treat first public publication as permanent.
   Use the publishing run, commit and **published manifest digest from #357's
   receipt**. Put the workflow's `ballista-publish-receipt.json` in the staged
   inputs. Compression can change the manifest digest. The kit checks that
   digest and the pinned #349 config digest before any mutation. The copy
   approval covers that published manifest and its blobs at the Cloudflare
   tag in dry run.

4. **Preflight, then run.** Supply the manifest, approval, private state,
   inputs and tool paths. Use a short-lived Cloudflare account token scoped
   to Workers scripts and Durable Object reads, Containers, R2, account and
   token reads, and Workers observability reads. In a separately authorized
   session, obtain a pull-only Cloudflare registry password using
   `wrangler containers registries credentials registry.cloudflare.com --pull
--expiration-minutes 15`. Keep its output private and use a fresh password
   for preflight and run. The public GHCR source uses anonymous reads.
   For an authenticated source, optionally supply a GitHub username and
   `read:packages` token via the credential pipe. Use the hidden prompts or an
   inherited pipe for the Cloudflare credentials. Prefer the pipe for long passwords on macOS. The kit generates the
   Worker secrets. Proceed only after read-only preflight passes.

5. **Release STOP once.** Type the exact confirmation after STOP proof.
   The watchdog uses `caffeinate` and survives terminal close and main-process
   death. Keep the Mac on AC power. The cutoff begins on wake if the Mac slept
   through the deadline. When it cannot verify shutdown, it alerts on the Mac
   and retries with a capped delay. When its token expires or is rejected, it
   keeps alerting and waits for manual cleanup or a replacement-token teardown.

6. **Stop and verify.** STOP can take about 47 seconds during a query or 68
   seconds during startup to reach forced teardown. A hung `destroy()` can add
   10 seconds per call plus retries. For immediate shutdown, in the Cloudflare
   dashboard open Workers & Pages > Containers, delete the app by exact
   recorded ID, and confirm no instance is running. At cutoff the kit also
   restores STOP and deletes the exact door. Run `teardown` and `verify` with
   the same manifest, approval and journal. If needed, use an active same-account
   token with the same permissions for cleanup only. Inspect any reported
   identity mismatch. Check the separate verdicts and later usage, then revoke
   credentials.

[Manifest, commands, and provider checks](README.md)
