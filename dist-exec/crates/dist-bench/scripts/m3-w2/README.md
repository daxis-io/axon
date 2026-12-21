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
directory fsync. Put this script at the pinned guest launcher path. The guest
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

The credential file has `management`, `registry`, `coordinator`, and `leaf`
secrets and a `scopes` object. The scopes contain account-owned R2 API tokens
with `id` (the S3 key ID), `key` (the S3 secret), `expires_on` (UTC ISO 8601)
and `policies_sha256`. Use the approved exact bucket/scope and expiry for each
role. Verify privately that the uploaded Door secret bindings hold the
`door_*` pairs and coordinator/leaf secrets. Cloudflare readback cannot reveal
the stored secret bytes.

- `fixture_reader` reads the pinned fixture. `result_reader` reads exchange and
  control for benchmark verification. `w1_reader` reads the old STOP only.
- `control_operator` can seed/resume/fence the fresh control root.
- `door_fixture`, `door_exchange`, and `door_control` are the separately
  scoped runtime credentials installed on the bound version.
- `management` authorizes the exact private Workers' version transition and
  readback, selected app inventory, token read/revoke and billing query.
  `registry` is the private registry pull credential for digest readback.

## Campaign and closeout

The campaign operator is the sole writer and sequences AWS and Cloudflare
launches. A future M3 AWS launch through this operator must acquire the **same
lock** and check the adjacent `.unresolved` marker before starting AWS. W2
takes the lock, verifies the exact EC2 principal and stopped instance, and
keeps the lock through drain. This guarantee covers cooperating campaign
launchers. Manual and external AWS starts are outside its scope.

The detached owner records activation and resume intent, seeds STOP once with
`If-None-Match: *`, and compares the bytes before opening the fresh root. It
invokes the single-shot benchmark once. The scorecard and submission receipt
use real paths in the private evidence directory. The Worker cutoff and the
local monotonic timeout leave the separate STOP reserve intact. The controller
makes one authenticated profile STOP delivery and checks the durable receipt,
leaving alarm/fallback capacity available. The 60 seconds are reserved for
the profile STOP and alarm. The detached owner bounds subsequent provider
closeout independently to nine minutes after the absolute deadline. It restores verified closed
admission and then independently checks the STOP and exact execution record.
If needed after rollback and app drain, the pinned coordinator's guarded
`stop --json` reconciles publication with the separate control-operator lease.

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

Offline validation uses only Python's standard library. Run from the checkout root.

```bash
python3 -B -m unittest discover -s dist-exec/crates/dist-bench/scripts/m3-w2 -p 'test_launch.py' -v
```
