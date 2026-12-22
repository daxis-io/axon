# Ballista operator kit

This is the local, owner-started operator for the first hosted Ballista fixture
query. [Owner runbook](RUNBOOK.md)

## Local inputs and commands

Keep all inputs, state, and logs outside the repository, in a private directory.
`kit.py` requires Python 3.11 or newer and rejects CI. Use an explicit absolute
Node executable, Wrangler CLI module and Skopeo executable. The live bridge
child runs with its own home and config directory under the private run state.
It receives the operator-supplied token in its own environment and writes no
credential file. The parent supplies the registry copy credential through an
anonymous file descriptor and sends Worker secrets in the upload body only.
The account token and registry pull password are entered at hidden prompts or
supplied as JSON through an anonymous inherited pipe via `--credential-fd N`.
The JSON keys are `api_token` and `registry_pull`. No CLI argument contains a
credential value.

The scan input must contain the JS and WASM from the pinned #352 rehearsal.
An offline rebuild may use source
`1f49645f0b7f7d6f264b44a698271128a05b5ac1`, Rust 1.95.0,
`worker-build 0.9.0`, `wasm-bindgen-cli 0.2.130`, its locked esbuild,
`release-worker` with `--no-opt -- --locked`, and
`CONST_RANDOM_SEED=axon-ballista-hosted-workers-v1`. Both files must match:

| File            | SHA-256                                                            |
| --------------- | ------------------------------------------------------------------ |
| `index.js`      | `1c43fac5966754611331e37102b9b0ed5a0bcf137d260b092a0bc94c1b8030cf` |
| `index_bg.wasm` | `c57bbac08e3d56bdd2d34617d254ffcf7e99fadfdd98a1d16a209ac6734d5670` |

Run `python3 stage.py --scan-build SCAN_DIR --esbuild ESBUILD --out INPUTS`.
It checks the scan hashes, hashes the sealed fixture, bundles the three Worker
entrypoints offline, and writes `pins.json` for the manifest. Obtain esbuild
and Wrangler from the existing qualification lockfiles. `--wrangler` points
to `wrangler-dist/cli.js`. Hash that actual file and include the hash in the
manifest. Retain the reviewed tool tree at that path.

The manifest keys are:

| Key                                              | Required value                                                                                                                       |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------ |
| `schema`                                         | `1`                                                                                                                                  |
| `account`, `commit`, `run_id`                    | Account ID, merged 40-hex checkout SHA, fresh 16-hex run ID                                                                          |
| `diagnostic`                                     | Approved boolean for the optional operator port observation                                                                          |
| `image`                                          | `source` as `ghcr.io/daxis-io/REPOSITORY@sha256:DIGEST`, `digest` with the `sha256:` prefix, `build_commit`, and numeric `build_run` |
| `worker_sha256`, `scan_sha256`, `fixture_sha256` | Exact hashes from `pins.json`                                                                                                        |
| `wrangler`                                       | `version: "4.177.0"`, `node: "22.19.0"`, and `cli_sha256`                                                                            |

Only the exact clean tracked checkout at the approved commit, reachable from
the local `origin/main` ref, is accepted. Refresh that ref independently
before starting. The manifest pins the externally approved image build run and
commit. The kit checks source digest and architecture against GHCR in authorized
preflight. The owner must verify the image build receipt's source and ELF
identity before approving the manifest. There is no automatic tag-to-digest
selection or fallback scan bundle.

The owner writes a mode-0600 JSON approval file with these fields:

| Key                                                 | Required value                                                                                                                                                       |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `manifest_sha256`, `owner`, `expires_at`            | Exact SHA-256 of the manifest file, named owner, UTC expiration                                                                                                      |
| `limits`, `diagnostic`                              | `{"expected_usd":1,"attempts":1,"cutoff_seconds":600}` and the manifest boolean                                                                                      |
| `token_id`, `token_permissions`, `token_expires_at` | Account token ID, exact list of permission group IDs, and UTC expiry                                                                                                 |
| `allowances`                                        | UTC `checked_at`, integer remaining `container_seconds`, `worker_requests`, `r2_class_a`, `r2_class_b`, `r2_storage_bytes`, and `spending_restriction_checked: true` |
| `approvals`                                         | The separate scopes listed below                                                                                                                                     |

Required scopes are `manifest`, `temporary_resources`, `credential_policy`,
`one_attempt_600s_expected_1usd`, `port_diagnostic_setting`,
`exact_cloudflare_image_copy`, `authenticated_bridge_preview_session`, and
`delete_owned_resources`. Enter UTC timestamps with a timezone. The dashboard
allowance observation must be recent. At run time separately type the full
confirmation printed after STOP proof. No approval carries to another digest
or run ID. The operator Mac keeps a private one-use marker under
`~/axon/.polly-targets/ballista-operator-kit/consumed`. Preserve that directory
after teardown. Changing `--state` does not permit a second run. Use a new run ID
and approval for any retry.

```sh
python3 kit.py dry-run --manifest MANIFEST
python3 kit.py preflight --manifest MANIFEST --approval APPROVAL --state PRIVATE_STATE \
  --inputs INPUTS --node NODE --wrangler WRANGLER_CLI --skopeo SKOPEO
python3 kit.py run --manifest MANIFEST --approval APPROVAL --state PRIVATE_STATE \
  --inputs INPUTS --node NODE --wrangler WRANGLER_CLI --skopeo SKOPEO
python3 kit.py teardown --manifest MANIFEST --approval APPROVAL --state PRIVATE_STATE
python3 kit.py verify --manifest MANIFEST --approval APPROVAL --state PRIVATE_STATE
```

Preflight only reads provider state. The run repeats it before mutation. Each
creation has a durable intent followed by its confirmed remote identity. An
unconfirmed creation after a crash stays a named manual item when present.
Teardown never adopts it. A replacement ID halts deletion with exact manual
instructions. Exact IDs and names from the journal are the sole deletion
targets. Inventory lists support comparison, not selection of deletion targets.

The cutoff is armed before removing STOP or posting the query. Its credentials
live in the detached process's memory. If the main process dies during setup
before this point, STOP remains present and teardown reopens the durable run
record. At cutoff the watchdog restores STOP, deletes the exact Container app
and the exact door Worker, and verifies app absence and its instance endpoint.
Other owned resources remain recoverable with `teardown`. The kit reports
anything it cannot prove. It still attempts exact app and door deletion if the
STOP identity has changed. A 404 from a deleted app's instance endpoint is
control-plane absence, not an independent placement observation.

## Provider contract and checks

All provider steps in the stub suite are modeled in-process. The network
namespace and socket audit hook forbid real connections. No hosted behavior
was exercised by these tests.

| Operation                                                 | Source checked                                                                                                                                                                                                                                                                                                                                      | Authorized runtime check or limit                                                                                                                                                                                                                                                                                                                                                                                                                                |
| --------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Account identity, active account token, policy and expiry | [Account tokens SDK](https://github.com/cloudflare/cloudflare-typescript/blob/main/src/resources/accounts/tokens/tokens.ts)                                                                                                                                                                                                                         | Verify active token ID, exact account resources and approved permission group IDs. This requires read access to its policy. Reject unverifiable scopes.                                                                                                                                                                                                                                                                                                          |
| Usage, names, and monthly allowances                      | [Containers SDK](https://github.com/cloudflare/cloudflare-typescript/blob/main/src/resources/containers/containers.ts), [R2 pricing](https://github.com/cloudflare/cloudflare-docs/blob/production/src/content/docs/r2/pricing.mdx)                                                                                                                 | Read live CPU, memory and disk availability plus inventory. Monthly included quantities and account spending controls also require the owner's recent dashboard readings in the approval. Live capacity alone does not confirm free allowances.                                                                                                                                                                                                                  |
| R2 create/get/list/delete                                 | [Buckets SDK](https://github.com/cloudflare/cloudflare-typescript/blob/main/src/resources/r2/buckets/buckets.ts), Wrangler 4.177.0 `getR2Object`, `putRemoteObject`, `deleteR2Object`                                                                                                                                                               | Compare bucket creation timestamp and exact object hashes. Read back STOP and the fixture. Default jurisdiction only.                                                                                                                                                                                                                                                                                                                                            |
| Private Worker creation, upload and removal               | [Workers API SDK](https://github.com/cloudflare/cloudflare-typescript/blob/main/src/resources/workers/beta/workers/workers.ts), [multipart metadata](https://github.com/cloudflare/cloudflare-docs/blob/production/src/content/docs/workers/configuration/multipart-upload-metadata.mdx), Wrangler 4.177.0 `createWorkerUploadForm`                 | Use the Worker resource API to create an empty private Worker by UUID before uploading code. Check name/UUID and both URL settings before and after upload. No route assignment or resource provisioning. The exact door deletion uses the documented force option because a still-live authenticated bridge session may reference it. Whether the account permits both Worker API surfaces is a read-only preflight check followed by post-create verification. |
| Container app and instance lookup                         | [Applications SDK](https://github.com/cloudflare/cloudflare-typescript/blob/main/src/resources/containers/applications/applications.ts), [instances SDK](https://github.com/cloudflare/cloudflare-typescript/blob/main/src/resources/containers/applications/instances.ts), Wrangler 4.177.0 `containerConfigToCreateRequest`, `listDurableObjects` | Require standard-1, approved image digest, exact namespace, capacity one, zero instances, and logs enabled before releasing STOP. Accept configured readiness with zero instances. Actual placement occurs only after the one query request.                                                                                                                                                                                                                     |
| Registry credentials, catalog, copy and tag removal       | Wrangler 4.177.0 `ImageRegistriesService.generateImageRegistryCredentials`, `listReposWithTags`, `deleteTag`, [Skopeo copy](https://github.com/containers/skopeo/blob/main/docs/skopeo-copy.1.md), [Skopeo inspect](https://github.com/containers/skopeo/blob/main/docs/skopeo-inspect.1.md)                                                        | Supply registry pull access for read-only inventory. Mint narrowly timed credentials for approved copy/removal. Verify source and destination digests and linux/amd64. Delete the exact tag by its verified name, without the Wrangler command's additional registry-wide GC. No automatic GHCR publication.                                                                                                                                                     |
| Private loopback service binding                          | [Remote bindings](https://github.com/cloudflare/cloudflare-docs/blob/production/src/content/docs/workers/local-development/index.mdx), Wrangler 4.177.0 `startRemoteProxySession`, `createPreviewSession`, `createWorkerPreview`                                                                                                                    | The pinned CLI creates a token-authenticated edge-preview session as transport. The deployed door, leaf and STOP Workers have no route, workers.dev URL or preview URL. Require an existing account subdomain in preflight, so there is no intentional subdomain registration. Require a real `404 no_claim` and STOP proof before arming. Platform acceptance of a route-free target remains unverified.                                                        |
| Process events and cleanup                                | [Observability SDK](https://github.com/cloudflare/cloudflare-typescript/blob/main/src/resources/workers/observability/telemetry.ts)                                                                                                                                                                                                                 | Attempt a bounded read-only telemetry query for this door's fixed supervisor events. Delayed or unavailable logs, instance placement and usage evidence are explicitly marked missing. Forced teardown and graceful process exit are distinct.                                                                                                                                                                                                                   |

Creating exact names and checking their identities cannot make provider deletes
conditional on identity when the API has no such precondition. Keep the approved
names exclusive to the operation. The preflight and exact-ID checks fail closed
on disagreement. The kit does not fabricate token scope, bridge reachability,
data-plane liveness after app deletion, or an enforceable dollar cap.
