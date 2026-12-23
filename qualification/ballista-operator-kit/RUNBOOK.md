# Owner runbook for one hosted Ballista query

This checklist starts after the PRs have passed review. **Keep STOP present
until the kit shows its proof.** Follow the steps in order. **Owner** marks
decisions and actions the owner must do personally.

1. **Owner approves the merges.** Merge #349 first, then #352 and #357, then
   #356. Confirm the final kit is on `main`.
2. **Check the image on main.** Confirm the approved main commit's image
   qualification passed and reported config
   `sha256:879bee7faa6e0c8e6277f8788dfffcc5e251975e9a4c620b2f273462b4039816`.
   Stop if the config differs.
3. **Owner approves one permanent public release.** Fill in the full reviewed
   main commit in this approval.

   > I approve one public release of the Axon Ballista image to
   > `ghcr.io/daxis-io/axon-ballista` from main commit `<full-40-character-SHA>`
   > with config digest
   > `sha256:879bee7faa6e0c8e6277f8788dfffcc5e251975e9a4c620b2f273462b4039816`.
   > Anyone will be able to download the image. The package cannot be made
   > private again, and later deletion cannot recall copies. This covers one
   > run of the Publish reviewed Ballista image workflow from main, using
   > `PUBLISH AXON BALLISTA PUBLICLY`. Stop and ask me again if the run fails
   > or the commit or digest differs. This approval covers no Cloudflare
   > activity.

4. **Publish and save the receipt.** After that approval, run the
   [#357 publishing workflow](https://github.com/daxis-io/axon/pull/357) once.
   Download `ballista-publish-receipt.json` and check and record the GHCR
   package visibility. Use the **published manifest digest** from the
   receipt. Compression can change that digest.
5. **Stage the inputs.** Update the operator checkout to the approved main
   commit and refresh local `origin/main`. Gather the two pinned scan files,
   Wrangler 4.177.0, Node 22.19.0, Skopeo, and pinned esbuild. Run `stage.py`
   and put the publish receipt in the staged inputs.
6. **Write the manifest and run dry-run.** Use a new run ID, the pins from
   staging, and the publish receipt's run, commit, and published manifest
   digest. Keep the reviewed config digest in the manifest. Dry-run prints
   the digest of the manifest and the plan without credentials or network.
7. **Owner reviews the plan.** Check the account, resource names, digests,
   deletion list, and whether to enable the port diagnostic.
8. **Owner pauses account changes.** Pause other deployments and resource
   changes on the account through final verification.
9. **Owner creates the account token.** Scope it to this account and the
   Workers scripts, Durable Object reads, Containers, R2, account and token
   reads, and Workers observability reads. Give it several hours. At preflight, run, and
   typed confirmation, the kit requires enough time for the ten-minute
   cutoff plus at least two hours of retries. Record the token ID,
   permission group IDs, and UTC expiry. Keep its value out of chat and files.
10. **Owner gets a registry password.** In the separately authorized session,
    use the following command to obtain a pull-only password. Keep its output
    private. It expires after **15 minutes**. Use a fresh one for each command
    that needs it. Public GHCR reads use no password.

    ```sh
    wrangler containers registries credentials registry.cloudflare.com --pull --expiration-minutes 15
    ```

11. **Owner reads the allowances.** Record the dashboard's Workers, R2 and
    Containers allowances and confirm spending restrictions. Confirm that the
    account is already on the Workers Paid plan. These readings
    expire **ten minutes after observation**. Take them after all staging and
    immediately before approving the run. Step 15 needs a five-minute wait
    inside the same ten minutes.
12. **Owner approves the hosted run.** Approve the exact manifest digest,
    three private Workers, one standard-1 Container app, one image copy, three
    temporary buckets, the private bridge, token policy, diagnostic setting,
    one query, the ten-minute cutoff, $1 expected new usage, and exact cleanup.
    Save the private approval file with a UTC expiry. At overage rates ten
    minutes of full standard-1 compute is about $0.013. A forgotten app can
    cost about **$1.78 per day at full CPU**, before other usage. The estimate
    cannot cap the invoice.
    [Container pricing](https://github.com/cloudflare/cloudflare-docs/blob/production/src/content/docs/containers/platform/pricing.mdx)
13. **Run preflight. Owner enters credentials.** Use the hidden prompts or
    inherited credential pipe, which is preferable for long passwords.
    Stop on any refusal.
14. **Owner starts the run.** Use one Mac, AC power, a logged-in desktop, and
    an open terminal. Refresh stale allowance readings and update the
    approval file **before** starting. The kit also checks freshness at
    confirmation. If the snapshot has expired by then, the kit refuses the
    query and tears down. Another run requires a new approval and run ID.
15. **Owner personally types the exact confirmation.** Wait for the STOP
    proof to pass. **Then wait until at least five minutes after the kit
    recorded `app-ready`,** and check that the dashboard shows no error for the
    app. Cloudflare says a first Container deployment needs several minutes
    before requests succeed, and gives no exact time. Neither the kit nor the
    STOP proof starts a Container, so confirming early could use up the only
    attempt. The ten-minute cutoff starts at confirmation, so waiting does not
    shorten it. Typing the phrase releases STOP and authorizes the query.
    [Container setup](https://developers.cloudflare.com/containers/get-started/)
16. **Owner watches the result and alerts.** Keep the terminal open and do not
    press Ctrl-C while the query runs. Use the dashboard for an emergency stop.
    Exit 1 alone is no reason to start a second run. Check `query`, `shutdown`,
    `teardown`, `errors`, and `missing` first. If telemetry is missing, look
    up the door's logs in the dashboard before revoking access. Stay at the Mac.
    STOP can take about 47 seconds during a query or 68 seconds during startup
    to reach forced teardown. A hung `destroy()` can add 10 seconds per call plus
    retries. For immediate shutdown, go to Workers & Pages > Containers in
    the Cloudflare dashboard, delete only the recorded app by exact ID, and
    confirm no instance is running. Then delete the exact door. The watchdog
    preserves the door's own alarm while the app or its instances are
    unresolved. It still attempts STOP restoration separately. After an
    authorization refusal it retries about once per
    minute while the token is valid. After expiry it only alerts. A dialog
    stays open until dismissed.
17. **Run teardown, then verify. Owner enters credentials.** Always do this
    if the run did not report teardown `verified` or its terminal closed,
    even if no alert appeared. Use the same manifest, approval, and state. If needed, supply an
    active replacement token with the same account and permissions. It works
    for cleanup only.
18. **Confirm teardown.** Check that the kit reports `verified` and no pending
    resources. **Owner checks the dashboard** for the app and instances.
19. **Owner revokes credentials and resumes deployments.** Revoke the account
    token and any replacement after checking teardown.
20. **Owner checks billing the next day.** Check usage again after it posts.
    Keep the run folder and per-Mac one-use record.

[Manifest, commands, and provider checks](README.md)
