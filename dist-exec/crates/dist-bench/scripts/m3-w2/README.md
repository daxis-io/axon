# M3 private one-query W2 operator

Run only for a separately authorized M3 campaign. The operator consumes an
already approved runtime candidate and two already uploaded Door versions. The
closed version serves before launch. The opt-in version has the same Durable
Object classes and namespace, no public routes, and the exact launch ID and
absolute deadline in its bindings. Upload and approve these versions ahead of
the launch. This launcher changes serving traffic between those immutable
versions. It creates no Workers, images, apps, namespaces, buckets, or tokens.

Use the runtime from [#301](https://github.com/daxis-io/axon/pull/301) at
`31210aabe5212545f852b2a07b7ba4d149bab59f`. Approve the retained clean
benchmark, guarded coordinator, Worker payload, registry manifests, and
fixture as one candidate. The benchmark must implement `--pinned-w2-execution-id`,
`--fixture-sha256`, durable pre-POST submission evidence, and typed Parquet
readback. The Door, Leaf and bridge must implement the
[#289 bound profile](../../../front-door/worker/PRIVATE.md#bounded-private-w2-export-profile).
The launcher uses the candidate binaries as supplied. The retained GitHub
workflow accepts only first-parent main sources. Obtain the exact PR-head
inputs from a separately verified private build when that workflow cannot
select the pinned revision. This support branch does not depend on #301
merging or dispatch that workflow.

## Private runtime inputs

Use Python 3.11+, a pinned Wrangler installation, and AWS CLI v2 with conditional
`PutObject` support. Run on Linux/amd64 or use the optional SSH route to a Linux
guest. For SSH, mount the files and private evidence parent at identical paths,
with the evidence parent writable and backed by storage that supports file and
directory fsync. Put this exact script at the guest launcher path. SSH starts
a bootstrap that hashes the guest script and executes the verified bytes from
memory. The worker binary digest is checked again inside the guest before
execution. The guest
uses `ss`, an IPv4 loopback-only reverse forward, and a process timeout. The
launcher checks the port before it starts the forward and verifies the listener
again at teardown. Keep the working directory clear of ambient Wrangler
configuration and use a private, pinned SSH config with known host keys.

Supply two owned 0600 JSON files outside the checkout. Keep both files, binaries,
and all evidence private. The launcher uses fixed provider origins and exact
resource pins. No config or credential value goes to its terminal output.

```bash
python3 -I -B dist-exec/crates/dist-bench/scripts/m3-w2/launch.py "$OPERATOR_CONFIG" "$OPERATOR_CREDENTIALS"
```

The config uses the following fields.

| Field | Required contents |
| --- | --- |
| `source` | Exact #301 revision above |
| `files` | `benchmark`, `front_door`, `worker_bundle`, `bridge`, `dataset`, `pricing`, each with absolute `path` and independently approved `sha256`. Use the candidate private bridge source and the specific 1 GiB fixture manifest. |
| `identities` | `benchmark`, `guarded_native`, `workers`, each with `path` and `sha256` of the privately retained owner-readable `build.txt`. Each must assert the exact source and a clean tracked tree. |
| `account`, `door`, `leaf` | Approved Cloudflare account and exact Worker names |
| `versions` | `closed`, `active`, `leaf`, each with version `id`, `script_etag`, and `bindings_sha256` from the approved upload/readback. Hash UTF-8 JSON for the binding array sorted by binding name, with sorted object keys, ASCII escapes, and compact separators. Bind the script ETags to the retained Worker bytes at upload. The closed version omits the hosted and private-export opt-ins. |
| `namespace`, `apps` | Fresh coordinator namespace and exact `coordinator` and `native` app records with `id`, image repository name `image`, bare manifest `digest`, `instance_type` and `max_instances`. Set `apps.native.namespace` to the approved native namespace. Use the candidate tag or the manifest digest. Preflight requires no native instances in this app. |
| `fixture_bucket`, `exchange_bucket`, `control_bucket`, `prefix` | Three distinct approved buckets and the fresh exclusive output prefix ending in a slash. The fixture root is always `1g/`. Set the bound Door's exact catalog, scoped root, control bucket, account R2 endpoints, cap, owner, and bucket allowlist. The allowlist is ordered fixture, exchange, control. |
| `prior_w1` | Original `namespace`, control `bucket`, `exchange_bucket`, STOP `key`, and exact-byte STOP `sha256`. The launcher reads this STOP with a separate read-only lease. |
| `id`, `deadline_ms`, `handoff_seconds`, `owner` | Single approved ID, the exact absolute deadline from the opt-in version, a positive handoff margin up to 240 seconds, and the STOP owner. At activation there must be 600 seconds for work, 60 seconds reserved for STOP, and the handoff margin, within the 900-second profile lifetime. |
| `aws` | Exact `account`, `region`, `instance`, and local AWS CLI `profile` for read-only STS and EC2 checks |
| `budget` | Independently approved `application_cap_usd`, `provider_reserve_usd`, recorded `decision` covering both, and the named `billing_owner` who holds and reconciles the reserve |
| `lease_policies` | One approved `id` and canonical `policies_sha256` per R2 credential role, from that account-owned token's creation/verification evidence |
| `aws_cli`, `wrangler`, `tool_path`, `port` | Absolute executable paths, an absolute PATH list for their interpreters/helpers, and an unused IPv4 loopback port |
| `campaign_lock`, `evidence_dir` | Existing shared private lock file and a new directory under an existing 0700 private evidence parent |
| `guest` | Optional SSH route with absolute `ssh`, `config`, `python`, `launcher` and an SSH config host alias `host` |

The credential file has `management`, `registry`, and `coordinator` secrets
and a `scopes` object. The scopes contain account-owned R2 API tokens
with `id` (the S3 key ID), `key` (the S3 secret), `expires_on` (UTC ISO 8601)
and `policies_sha256`. Use the approved exact bucket/scope and expiry for each
role. Verify privately that the uploaded Door secret bindings hold the
`door_*` pairs and coordinator/leaf secrets. Cloudflare readback cannot reveal
the stored secret bytes. The guest benchmark receives the fixture and result
reader pairs and the coordinator secret. #301 requires a nonempty Leaf secret
setting at startup, but pinned W2 disallows metrics and never uses that
setting, so the runner supplies a literal placeholder. The independent fence
command receives its separate result-reader and control-operator pairs. The
provider management and registry secrets stay on the operator host.

- `fixture_reader` reads the pinned fixture. `result_reader` reads exchange and
  control for benchmark verification. `w1_reader` reads the old STOP only.
- `control_operator` can seed/resume/fence the fresh control root.
- `door_fixture`, `door_exchange`, and `door_control` are the separately
  scoped runtime credentials installed on the bound version.
- `management` authorizes the exact private Workers' version transition and
  readback, selected app inventory, token read/revoke and billing query. Keep
  it separate from the expiring R2 tokens so emergency rollback and provider
  reconciliation remain available after lease revocation.
  `registry` is the private registry pull credential for digest readback.

## Campaign and closeout

The campaign operator is the sole writer and sequences AWS and Cloudflare
launches. A future M3 AWS launch through this operator must acquire the **same
lock** and check the adjacent `.unresolved` marker before starting AWS. W2
takes the lock, verifies the intended AWS account and exact stopped EC2
instance before writing the STOP seed, and keeps the lock through drain. This
guarantee covers cooperating campaign launchers. Manual and external AWS
starts are outside its scope.

The detached owner records activation and resume intent, seeds STOP once with
`If-None-Match: *`, and compares the bytes before opening the fresh root. It
invokes the single-shot benchmark once. The scorecard and submission receipt
use real paths in the private evidence directory. The Worker cutoff and the
local monotonic timeout leave the separate STOP reserve intact. The controller
makes one authenticated profile STOP delivery and checks the durable receipt,
leaving alarm/fallback capacity available. The 60 seconds are reserved for
the profile STOP and alarm. The detached owner bounds subsequent provider
closeout independently to nine minutes after the absolute deadline. Rollback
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
Before activation, use the same management principal and account planned for
closeout to read the full account-token inventory with
`include_expired=true`, `per_page=50`, and every page. Verify the success,
pagination counts, and visibility of all seven approved temporary token IDs.
Record only the check outcome in private operator evidence. Keep credential
values and raw inventory out of shared reports.

Closeout reserves 75 seconds for all seven DELETE attempts and a bounded
readback. It records DELETE acknowledgements separately from confirmed
revocation. Confirmation uses a complete, authenticated
[account-token inventory](https://developers.cloudflare.com/api/accounts/tokens/methods/list/)
and prior proof of visibility or an exact DELETE acknowledgement for that
token. A lost reply can be resolved through absence of a previously verified
token. Auth errors, incomplete pagination, or a token still in the inventory
leave revocation unconfirmed. Use the independent management credential and
freshly authorized scoped R2 access to reconcile outstanding evidence.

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
and listeners, W1 STOP identity, and scoped token revocation. It still leaves
the provider reserve held for the named billing owner. The post-drain sample
uses the launch label, app and instances, and retains transmitted bytes and
allocated resources. Billing lag, sampling, and missing placement data need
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
  [Submission code](https://github.com/daxis-io/axon/blob/31210aabe5212545f852b2a07b7ba4d149bab59f/dist-exec/crates/dist-bench/src/main.rs#L517-L534),
  [POST order](https://github.com/daxis-io/axon/blob/31210aabe5212545f852b2a07b7ba4d149bab59f/dist-exec/crates/dist-bench/src/main.rs#L707-L716),
  [Scorecard schema](https://github.com/daxis-io/axon/blob/31210aabe5212545f852b2a07b7ba4d149bab59f/dist-exec/crates/dist-bench/src/main.rs#L1120-L1176).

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
