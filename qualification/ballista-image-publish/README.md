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
permissions. It loads and tests the Docker archive, then converts that
archive to a compressed local image directory. Conversion may change the
manifest digest. It must preserve the config bytes. The job retains the
verified directory for one day for transfer within that dispatch. The
publish job verifies both digests before using the registry and copies the
directory with digest preservation enabled. It checks the manifest by tag
and the actual config bytes by digest after the push.

## Owner run and cleanup

1. After both PRs land and the owner approves publication, review the full
   current `main` SHA. Use the config digest from a green Ballista
   one-container image qualification summary on the merged `main` build.
   The read-only qualification runs automatically on relevant main pushes.
   If the config differs from #349's reviewed value, stop and review why
   before approving a new image. Coordinate any new reviewed pin with the
   operator kit.
2. In GitHub Actions, open **Publish reviewed Ballista image**, choose
   **Run workflow**, and select `main`. Enter the full reviewed main SHA
   as `reviewed_sha`, the reviewed `sha256:...` config as `expected_config`,
   and type `PUBLISH AXON BALLISTA` as `confirmation`. If `main` advances
   before dispatch, review the new SHA before retrying.
3. Use the successful job summary or the 30-day receipt artifact to record
   the commit, run ID, tag, manifest digest, config digest, and platform.
   Pull by the manifest digest. The tag is
   `ghcr.io/daxis-io/axon-ballista:<full-commit>-run-<run-id>`. The workflow
   serializes publication and refuses an existing tag, including a retry
   after a successful upload. If readback fails, inspect that exact tag
   before approving another run.
4. A first GHCR publish defaults to private. The workflow leaves visibility
   and access settings alone. For private pulls, grant the pulling identity
   package read access and authenticate with a classic PAT scoped to
   `read:packages` (authorize SSO if required), or give a consuming Actions
   repository package read access and use its `GITHUB_TOKEN`. An anonymous
   operator kit pull requires a separately approved public visibility
   change or a kit update to support authenticated pulls.
5. To remove a published version, a package admin opens the organization's
   **Packages**, selects **axon-ballista**, then **View and manage all
   versions**. Match the receipt's manifest digest and tag, check for any
   other tags on that version, and choose **Delete version** for that
   version. Confirm with the package name. Deleting the version affects
   every tag on that digest.

[GHCR access and visibility](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)
and [version deletion](https://docs.github.com/en/packages/learn-github-packages/deleting-and-restoring-a-package)
are documented by GitHub.
