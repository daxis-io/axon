# Publish the reviewed Ballista image

## Build evidence

The [reviewed #349 job](https://github.com/daxis-io/axon/actions/runs/51147665017/job/157959531358)
and the [operator rehearsal](https://github.com/daxis-io/axon/actions/runs/51174783716/job/158053860778)
both exported config `sha256:879bee7faa6e0c8e6277f8788dfffcc5e251975e9a4c620b2f273462b4039816`
and BuildKit manifest `sha256:a174f2bf221f8bcd2fe4c886dabb3a3613500291022bab2f5636d402c1430845`.
The original #349 run retained zero artifacts. The build stages fixed inputs
and normalizes timestamps, and the supervisor build omits VCS metadata. It
does not use the merge SHA as an image input. Runner and tool changes can
still affect export, so the digest comparison is mandatory.

The dispatch calls the same qualification job as PR CI with read-only
permissions. It loads and tests the Docker archive, hashes the raw config
from the archive, and converts it to a compressed local image directory.
Conversion may change the manifest digest. It must preserve the config
bytes. The image artifact is downloadable by signed-in GitHub users for
one day because `daxis-io/axon` is public. The publish job verifies both
digests before using the registry and copies the directory with digest preservation enabled. It checks the manifest by tag
and the actual config bytes by digest after the push.

## Owner run and cleanup

Treat this workflow as a permanent public release. GitHub's Actions package
guide says packages created with `GITHUB_TOKEN` inherit the repository's
visibility by default, and `daxis-io/axon` is public. A public package cannot
be made private again. Use a different publication process if the image must
stay private. This workflow leaves package visibility settings alone.

1. After both PRs land and the owner approves a permanent public release,
   review the full current `main` SHA. Use the config digest from a green Ballista
   one-container image qualification summary on the merged `main` build.
   The read-only qualification runs automatically on relevant main pushes.
   If the config differs from #349's reviewed value, stop and review why
   before approving a new image. Coordinate any new reviewed pin with the
   operator kit.
2. In GitHub Actions, open **Publish reviewed Ballista image**, choose
   **Run workflow**, and select `main`. Enter the full reviewed main SHA
   as `reviewed_sha`, the reviewed `sha256:...` config as `expected_config`,
   and type `PUBLISH AXON BALLISTA PUBLICLY` as `confirmation`. If `main`
   advances before dispatch, review the new SHA before trying again.
3. Immediately after the first run, check and record the actual visibility of
   **axon-ballista** on the organization's **Packages** page. Use the successful
   job summary or the 30-day receipt artifact to record the commit, run ID,
   tag, manifest digest, config digest, and platform. The tag is
   `ghcr.io/daxis-io/axon-ballista:<full-commit>-run-<run-id>`. The workflow
   serializes publication and refuses reruns and existing tags. If readback
   fails, inspect the exact tag and expected manifest printed in the log before
   approving a fresh dispatch.
4. The #356 operator kit pulls anonymously and needs the published **manifest
   digest** from the receipt in both `image.source` (as `ghcr.io/daxis-io/axon-ballista@sha256:...`)
   and `image.digest`. Use the receipt's config digest for the kit's reviewed
   config check. The BuildKit manifest above identifies the pre-transfer archive.
5. To remove a published version, a package admin opens the organization's
   **Packages**, selects **axon-ballista**, then **View and manage all
   versions**. Match the receipt's manifest digest and tag, check for any
   other tags on that version, and choose **Delete version** for that
   version. Confirm with the package name. Deleting the version affects
   every tag on that digest. GitHub blocks owner deletion of a public version
   after more than 5,000 downloads. GitHub can restore a deleted version within
   30 days if the package namespace and version are still available.

See GitHub's documentation on [Actions package defaults](https://docs.github.com/en/packages/managing-github-packages-using-github-actions-workflows/publishing-and-installing-a-package-with-github-actions#default-permissions-and-access-settings-for-packages-modified-through-workflows),
[package visibility](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility#configuring-visibility-of-packages-for-an-organization),
[artifact downloads](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/download-workflow-artifacts),
and [version deletion and restoration](https://docs.github.com/en/packages/learn-github-packages/deleting-and-restoring-a-package).
