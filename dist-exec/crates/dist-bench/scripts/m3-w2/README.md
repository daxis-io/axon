# M3 private one-query W2 operator

Run only for a separately authorized M3 campaign. The operator consumes an
already approved runtime candidate and two already uploaded Door versions. The
closed version serves before launch. The opt-in version has the same Durable
Object classes and namespace, no public routes, and the exact launch ID and
absolute deadline in its bindings. Upload and approve these versions ahead of
the launch. This launcher changes serving traffic between those immutable
versions. It creates no Workers, images, apps, namespaces, buckets, or tokens.

Use the runtime from the first-parent main merge of
[#301](https://github.com/daxis-io/axon/pull/301) at
`fe06f1238bb0d64f521ab9e4f37ce3e4328ae35c`. Approve the retained clean
benchmark, guarded coordinator, Worker payload, registry manifests, and
fixture as one candidate. The benchmark must implement `--pinned-w2-execution-id`,
`--fixture-sha256`, durable pre-POST submission evidence, and typed Parquet
readback. The Door, Leaf and bridge must implement the
[#289 bound profile](../../../front-door/worker/PRIVATE.md#bounded-private-w2-export-profile).
Use the artifacts from the [GitHub retention run](https://github.com/daxis-io/axon/actions/runs/50726424497)
and the image receipts from the [GitHub image build](https://github.com/daxis-io/axon/actions/runs/50726440133)
for that merge.

## Private runtime inputs

Use Python 3.11+, Wrangler 4.169.1, and AWS CLI v2 with conditional
`PutObject` support. Run on Linux/amd64 or use the optional SSH route to a Linux
guest. For SSH, mount the files and private evidence parent at identical paths,
with the evidence parent writable and backed by storage that supports file and
directory fsync. Put this exact script at the guest launcher path. SSH starts
a bootstrap that hashes the guest script and executes the verified bytes from
memory. The worker binary digest is checked again inside the guest before
execution. The guest
uses `ss`, an IPv4 loopback-only reverse forward, and a process timeout. The
launcher rechecks that the port is vacant immediately before starting OpenSSH.
It requires that client's acknowledgement of the exact reverse forward before
checking the listener or sending the guest health probe. An SSH client that
cannot emit the expected acknowledgement to the private, unretained diagnostic
pipe fails closed. The launcher checks that the listener is gone at teardown.
Keep the working directory clear of ambient Wrangler configuration and use a
private, pinned SSH config with known host keys.

Supply two owned 0600 JSON files outside the checkout. Keep both files, binaries,
and all evidence private. The launcher uses fixed provider origins and exact
resource pins. No config or credential value goes to its terminal output.

```bash
python3 -I -B dist-exec/crates/dist-bench/scripts/m3-w2/launch.py "$OPERATOR_CONFIG" "$OPERATOR_CREDENTIALS"
```

The config uses the following fields.

| Field | Required contents |
| --- | --- |
| `source` | Exact #301 merge revision above |
| `files` | `benchmark`, `front_door`, `worker_bundle`, `bridge`, `dataset`, `pricing`, each with absolute `path` and independently approved `sha256`. Use the candidate private bridge source and the specific 1 GiB fixture manifest. |
| `identities` | `benchmark`, `guarded_native`, `workers`, each with `path` and `sha256` of the privately retained owner-readable `build.txt`. Each must assert the exact source and a clean tracked tree. |
| `account`, `door`, `leaf` | Approved Cloudflare account and exact Worker names |
| `versions` | `closed`, `active`, `leaf`, each with version `id`, `script_etag`, and `bindings_sha256` from the approved upload/readback. Hash UTF-8 JSON for the binding array sorted by binding name, with sorted object keys, ASCII escapes, and compact separators. Bind the script ETags to the retained Worker bytes at upload. The closed version omits the hosted and private-export opt-ins. |
| `namespace`, `apps` | Fresh W2 coordinator namespace distinct from W1 and exact `coordinator` and `native` app records with `id`, image repository name `image`, bare manifest `digest`, `instance_type` and `max_instances`. Set `apps.native.namespace` to the approved native namespace. Use the candidate tag or the manifest digest. Preflight requires no native instances in this app. |
| `fixture_bucket`, `exchange_bucket`, `control_bucket`, `prefix` | Three distinct approved buckets and the fresh exclusive output prefix ending in a slash. The fixture root is always `1g/`. Set the bound Door's exact catalog, scoped root, control bucket, account R2 endpoints, cap, owner, and bucket allowlist. The allowlist is ordered fixture, exchange, control. |
| `prior_w1` | Original `namespace`, control `bucket`, `exchange_bucket`, STOP `key`, and exact-byte STOP `sha256`. The launcher reads this STOP with a separate read-only lease. |
| `id`, `deadline_ms`, `handoff_seconds`, `owner` | Single approved ID, the exact absolute deadline from the opt-in version, a positive handoff margin up to 240 seconds, and the STOP owner. At activation there must be 600 seconds for work, 60 seconds reserved for STOP, and the handoff margin, within the 900-second profile lifetime. |
| `aws` | Exact `account`, `region`, `instance`, and local AWS CLI `profile` for read-only STS and EC2 checks |
| `budget` | Independently approved `application_cap_usd`, `provider_reserve_usd`, recorded `decision` covering both, and the named `billing_owner` who holds and reconciles the reserve |
| `lease_policies` | One approved `id` and canonical `policies_sha256` per R2 credential role, from that account-owned token's creation/verification evidence |
| `aws_cli`, `wrangler`, `tool_path`, `port` | Absolute executable paths, an absolute PATH list for their interpreters/helpers, and an unused IPv4 loopback port |
| `campaign_lock`, `evidence_dir` | Existing shared private lock file and a new directory under an existing 0700 private evidence parent |
| `guest` | Optional SSH route with absolute `ssh`, `config`, `python`, `launcher` and an SSH config host alias `host`. Guest-local inputs are optional and set together: `inputs` maps `benchmark`, `front_door`, `dataset`, and `pricing` to absolute guest paths; `run_dir` is an absolute guest path that must not exist yet; `min_free_bytes` is the free space required on its parent, at least 5 GiB (the 4 GiB engine spill cap plus 1 GiB of non-engine writes). Without these, the guest uses the shared host paths unchanged. |

Guest-local launches are Linux-only and use descriptor-relative access throughout.
The run parent's mount is identified from the open descriptor, not by path. The
kernel `mnt_id` from `/proc/self/fdinfo/<fd>` must match exactly one row of
`/proc/self/mountinfo`, and the device from `fstat` must match that row. A path
lookup could validate a hidden mount under a stacked overmount, so it is not
used for admission. Missing, duplicate, or malformed identities fail closed.
The run directory must stay on the same mount, and its anchor records that mount
ID. Admission reads the mount table once and resolves the parent,
root, and alias from that snapshot. The table is read again immediately before
the anchored directory is returned, and admission fails closed if the admitted
mount or the path's mount chain changed in between. The mount table must match
mandatory kernel row shape, including superblock options. Optional `tag:value`
fields are accepted. A new run directory is checked for identity and mount
before any mutation.
The guest helper refuses unless `run_dir` sits in an owned, private (no group or
world write), ext4 directory whose parent is a dedicated mount, with no symlink
anywhere on the path. Preflight verifies every staged input against its pinned
hash through a descriptor, requires the benchmark and STOP binaries to be
owner-executable, and only then creates the fresh 0700 run directory. A refused
preflight creates nothing and never touches the provider. The run directory is
re-anchored by its recorded parent and directory identity before every guest
call. Each benchmark or STOP invocation re-verifies its bound inputs, including
`dataset` and `pricing`, and runs them through `/proc/self/fd` descriptors
rather than by path.

The benchmark runs as a session leader. After it exits or times out, the helper
kills its process group and records `guest-finality.json` (role, execution ID,
return code, `timed_out`, `quiesced`). Score files count as final only for a
completed, quiesced benchmark with a recorded producer. The receipt pull runs
after STOP, rollback, drain, and revocation, and only then. It reads four
allowlisted names through the same pinned SSH route: the pre-POST submission
receipt, the finality record, `score.json`, and `score.md`. Each read is bounded,
rejects symlinks, hardlinks, non-regular or foreign or group- or world-writable
files, and any file mutated during the read. Publication order is the submission
first, then finality, then score files, and only when final. Each host write is
a no-clobber link. A later failure never removes an earlier publication, and any
failure leaves the launch unresolved. The stream has a fixed 30-second timeout.
The post-closeout phase has its own 60-second timer, armed after closeout and
disarmed after publication. The detached closeout watchdog is never extended. The
benchmark is never reissued.

Engine spill is bounded by the retained benchmark's 4 GiB DataFusion
`max_temp_directory_size` (`DEFAULT_SPILL_BYTES` in `dist-bench/src/oracle.rs`,
checked at `fe06f12`). The engine checks that cap as spill files are written, so
the physical overshoot is at most one in-flight batch. The scratch directory is
created under `TMPDIR` inside the run directory, and no other benchmark path
writes large local files. JSON, Markdown, and receipt writes total at most the
receipt limits, about 5 MiB. The 5 GiB floor is a start-of-run check. The
physical bound is the dedicated volume itself.

Keep the W1-owned applications pinned to W1. The operator compares the approved
`apps.*.instance_type` with the application's named type or the exact explicit
resources returned by Cloudflare. For example, these sanitized configuration
fragments match the `standard-1` coordinator and `standard-2` native pins,
respectively.

```json
[
  {"vcpu": 0.5, "memory_mib": 4096, "disk": {"size_mb": 8000, "size": "8GB"}},
  {"vcpu": 1, "memory_mib": 6144, "disk": {"size_mb": 12000, "size": "12GB"}}
]
```

A readback must use one representation. Mixed types and resources, incomplete
tuples, and mismatched values fail preflight. Memory and `disk.size_mb` are
JSON integers. The optional `disk.size` display value must match the preset
exactly. Extra disk fields fail preflight.
The account, app ID, namespace, scheduling policy, instance limit, and image
must still match their pins. See the
[Cloudflare application schema](https://developers.cloudflare.com/api/containers/applications/methods/list/)
and [instance sizes](https://developers.cloudflare.com/containers/platform/limits/).

The credential file has `management`, `provisioning`, `registry`, and
`coordinator` secrets and a `scopes` object. The scopes contain account-owned
R2 API tokens with `id` (the S3 key ID), `key` (the S3 secret), `expires_on` (UTC ISO 8601)
and `policies_sha256`. Use the approved exact bucket/scope and expiry for each
role. Verify privately that the uploaded Door secret bindings hold the
`door_*` pairs and coordinator/leaf secrets. Cloudflare readback cannot reveal
the stored secret bytes. The guest benchmark receives the fixture and result
reader pairs and the coordinator secret. #301 requires a nonempty Leaf secret
setting at startup, but pinned W2 disallows metrics and never uses that
setting, so the runner supplies a literal placeholder. The independent fence
command receives its separate result-reader and control-operator pairs. The
management, provisioning, and registry secrets stay on the operator host.
The launcher gives the management bearer to Wrangler only in the host
process environment. Wrangler 4.169.1 uses `WRANGLER_WRITE_LOGS=false` to
suppress its debug log file and `WRANGLER_LOG_SANITIZE=true` to omit sensitive
debug fields. The launcher discards Wrangler stderr, captures JSON readback
stdout privately, and discards stdout for deploy and dev. See the pinned
[Wrangler logger](https://github.com/cloudflare/workers-sdk/blob/wrangler%404.169.1/packages/wrangler/src/logger.ts#L221-L225)
and
[sanitization setting](https://github.com/cloudflare/workers-sdk/blob/wrangler%404.169.1/packages/workers-utils/src/environment-variables/misc-variables.ts#L211-L219).

- `fixture_reader` reads the pinned fixture. `result_reader` reads exchange and
  control for benchmark verification. `w1_reader` reads the old STOP only.
- `control_operator` can seed/resume/fence the fresh control root.
- `door_fixture`, `door_exchange`, and `door_control` are the separately
  scoped runtime credentials installed on the bound version.
- `management` is the Wrangler OAuth bearer for the private Workers' version
  transition, bridge, and readbacks, and for the two pinned apps' inventory.
  Closeout also uses it to read the launch-attributed Container usage sample
  through GraphQL for the billing owner's reserve reconciliation.
- `provisioning` is the separate scoped `axon-m3-provisioning` OAuth bearer.
  The launcher uses it only for account-token detail, inventory, and deletion
  of the seven approved leases on the pinned account. It never creates
  tokens or changes provider permissions. Both bearers need to remain valid
  through closeout.
- `registry` is the Cloudflare registry pull credential for the launcher's
  manifest digest reads at `registry.cloudflare.com`. The artifact owner
  verifies the retained GHCR artifacts separately before approving the
  candidate.

## Campaign and closeout

The campaign operator is the sole writer and sequences AWS and Cloudflare
launches. A future M3 AWS launch through this operator must acquire the **same
lock** and check the adjacent `.unresolved` marker before starting AWS. W2
takes the lock, verifies the intended AWS account and exact stopped EC2
instance before writing the STOP seed, and keeps the lock through drain. This
guarantee covers cooperating campaign launchers. Manual and external AWS
starts are outside its scope.

The detached owner seeds STOP once with `If-None-Match: *` and compares the
bytes before opening the fresh root. Before recording activation intent, it
requires HTTP 200 with the exact `ok` body from the pinned Door binding's
unauthenticated `GET /healthz`. With SSH, the probe goes through the verified
guest reverse listener. A serving-version readback confirms the closed pin
before deployment. The readiness cutoff is capped by the configured handoff
margin and by time available outside the activation handoff, work window, and
STOP reserve.
A readiness failure leaves the seed in place and records only the step,
category, elapsed milliseconds, and a process exit code or HTTP status when
available in `bridge-readiness-failure.json`. The launcher rechecks the full
wall-clock and monotonic reserves after persisting activation intent and the
campaign marker, and again at deploy dispatch. If the full reserve is unavailable, the
seed and marker remain and the operator drains its local processes and revokes
the attempt's leases. After activation, the authenticated fresh-profile check
must pass before the launcher records resume intent or removes STOP. It invokes
the single-shot benchmark once. The scorecard and submission receipt use real
paths in the private evidence directory. The Worker cutoff and the
local monotonic timeout leave the separate STOP reserve intact. The controller
makes one authenticated profile STOP delivery and checks the durable receipt,
leaving alarm/fallback capacity available. The 60 seconds are reserved for
the profile STOP and alarm. The detached owner bounds subsequent provider
closeout independently to nine minutes after the absolute deadline. The
scheduled watchdog fires after the preactivation cutoff, so its readiness
exception cannot lead to activation. An early externally delivered SIGALRM
falls outside the detached operator's cancellation contract.
Rollback
reads the account-scoped [Worker deployments API](https://developers.cloudflare.com/api/workers/deployments/methods/list/),
which identifies the serving deployment as `result.deployments[0]` on
unfiltered page 1. Wrangler 4.169.1 displays deployment history in ascending
order. The launcher uses the API's first row and requires a 100% allocation
to the exact pinned version. It rejects a history row newer than the first.
Because a [rollback creates a deployment](https://developers.cloudflare.com/workers/versions-and-deployments/rollbacks/),
the launcher polls without writing for up to 10 seconds after each write
attempt, including a lost reply. If closure is still unconfirmed, it verifies
the closed pin and rereads serving state before another write. The 10 seconds
are a local retry policy within the existing phase deadline. The closed version must have the pinned bindings,
public ingress off, and all admission flags absent. Drain polling leaves a
separate emergency rollback window. A late rollback alone cannot certify that
the prior drain was observed with closed admission.

If needed after rollback and app drain, the pinned coordinator's guarded
`stop --json` reconciles publication with the separate control-operator lease.
Before activation, the launcher uses the same provisioning bearer and account
planned for closeout to read every inventory page with `include_expired=true`
and `per_page=50`. The inventory must be complete and contain the seven
distinct approved launch token IDs. Unrelated visible account tokens are
allowed. The launcher reads each launch token individually and verifies its
identity, status, expiry, and policy hash against its pin. It retains verified
expiry and policy hashes without raw inventory or credentials.

Closeout reserves 75 seconds for all seven DELETE attempts and a bounded
readback. It records DELETE acknowledgements separately from confirmed
revocation. Confirmation uses a complete, authenticated
[account-token inventory](https://developers.cloudflare.com/api/accounts/tokens/methods/list/)
and prior proof of visibility or an exact DELETE acknowledgement for that
token. A lost reply can be resolved through absence of a previously verified
token. Auth errors, incomplete pagination, or a token still in the inventory
leave revocation unconfirmed. Use the provisioning credential for account-token
reconciliation, the management credential for Workers and apps, and freshly
authorized scoped R2 access for outstanding data-plane evidence.

Once the detached attempt owns the campaign lock, even a refused preflight
can consume its temporary leases. Before a separately authorized new attempt,
obtain fresh scoped tokens and update the approved lease pins and the uploaded
Door secret bindings. Reconcile any unresolved marker and keep any ambiguous
query on its original execution ID.

A lost query reply never triggers a second submission. The execution ID stays
in the retained evidence. An ambiguous query or unknown fence, drain, native placement, or
revocation leaves the campaign marker in place even after the bounded launcher
exits. An operator must reconcile that exact launch under the lock before
clearing the marker. A successful exit requires an independently verified
publication, settled application ledger, closed admission, drained placements
and listeners, W1 STOP identity, and scoped token revocation. Preflight and
drain paginate the same dashboard inventory endpoint as
[Wrangler 4.169.1](https://github.com/cloudflare/workers-sdk/blob/wrangler%404.169.1/packages/containers-shared/src/client/services/ApplicationsService.ts#L574-L588).
They read both deployment and actor rows directly because
[Wrangler's JSON view](https://github.com/cloudflare/workers-sdk/blob/wrangler%404.169.1/packages/wrangler/src/containers/instances.ts#L72-L98)
joins the two and can omit unmatched deployments and actor assignment IDs.
A page with no next cursor ends the read, including the fresh-app response
with empty lists and `"result_info": {"per_page": 50}`. A nonblank next cursor
continues the read even when that page has no rows. Optional page size and
current-cursor echoes must match the request when present. The launcher
rejects malformed or repeated cursors. See the pinned
[pagination type](https://github.com/cloudflare/workers-sdk/blob/wrangler%404.169.1/packages/containers-shared/src/client/core/PaginatedResult.ts#L5-L13)
and
[terminal page fixture](https://github.com/cloudflare/workers-sdk/blob/wrangler%404.169.1/packages/wrangler/src/__tests__/containers/instances.test.ts#L376-L386).
Historical coordinator actors can remain after drain when they have no
deployment or placement reference and the app inventory has no deployments.
Any native actor or deployment row defeats zero-native verification.

Successful closeout leaves the provider reserve held for the named billing
owner. The post-drain usage sample filters by account, launch label, and time
window. It retains transmitted bytes, allocated resources, and the observed
coordinator actor IDs for reconciliation. Billing lag, sampling, and missing placement data need
independent reconciliation before releasing the provider reserve. The
application cap does not establish a provider cost cap.

## Pinned runtime evidence

- #289 derives the work cutoff as the absolute profile deadline minus 60
  seconds. The Worker clamps the request deadline before forwarding and the
  Door clamps it again before admission. The authenticated STOP closes the
  work budget. After resume has cleared the seed, it writes the configured
  owner, reason `private export launch retired`, and millisecond timestamp if
  STOP is absent. If STOP already exists, it fences against that record and
  rereads it before confirming. The operator's independent record check uses
  the pinned execution ID under `x/<id>/_control/<id>/_execution.json`.
  [Worker deadline](../../../front-door/worker/src/private-export.js#L160-L215),
  [Door cutoff](../../../front-door/src/deploy.rs#L414-L434),
  [STOP write and fence](../../../front-door/src/server.rs#L393-L448).
- #301 stages distinct JSON and Markdown scorecards, passes the estimate and
  spend checks, and publishes `<json>.submission.json` with
  `mode: pinned-w2-export`, `state: may_have_submitted`, execution ID and root
  before sending the query. The launcher joins the final scorecard's typed
  oracle result and seal to the independently read execution record.
  [Submission code](https://github.com/daxis-io/axon/blob/fe06f1238bb0d64f521ab9e4f37ce3e4328ae35c/dist-exec/crates/dist-bench/src/main.rs#L517-L534),
  [POST order](https://github.com/daxis-io/axon/blob/fe06f1238bb0d64f521ab9e4f37ce3e4328ae35c/dist-exec/crates/dist-bench/src/main.rs#L707-L716),
  [Scorecard schema](https://github.com/daxis-io/axon/blob/fe06f1238bb0d64f521ab9e4f37ce3e4328ae35c/dist-exec/crates/dist-bench/src/main.rs#L1120-L1176).

The source trace and offline tests leave provider behavior and live setup
unverified. The local deadline bounds new attempts. It cannot cancel a write
already accepted by the provider or establish data-plane convergence from a
control-plane response. A stalled system resolver can also consume time
before the socket timeout takes effect. A live run still requires the approved
exact-candidate artifacts, pre-uploaded versions and token bindings, provider
readbacks, and the private runtime manifests described above.

Offline validation uses only Python's standard library. Run from the checkout root.

```bash
python3 -B -m unittest discover -s dist-exec/crates/dist-bench/scripts/m3-w2 -p 'test_launch.py' -v
```
