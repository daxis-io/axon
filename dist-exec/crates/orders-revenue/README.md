# Local orders revenue adapter

`axon-orders-revenue` is a single-invocation private process for the `orders_revenue_v1` Surface. Its caller must supply a private, immutable directory containing a verified Arco Delta bundle and must validate the complete orders schema, USD units, order ID uniqueness and source limits before starting the child. The caller owns the wall-clock timeout and delivery authorization.

The executable accepts one JSON object on stdin, limited to 64 KiB. It requires `contract: "orders_revenue_v1"`, an absolute `delta_directory`, an explicit `delta_version` (0–15), the authorized `active_snapshot_sha256` and Arco `manifest_sha256`, ISO `start_date` and exclusive `end_date`, a UTF-8 `status` of at most 4096 bytes, and `deadline_ms` (1–10000). The private response contains the contract, version, ordered rows and execution metadata. An out-of-domain monetary result is a typed error.

Each invocation starts the authenticated coordinator and native executor routers on ephemeral IPv4 loopback ports. The coordinator receives a V1 aggregate on the single catalog name `orders`. Both executor pools point to the same native HTTP server. V3 partial scans apply typed Date32 and string predicates and group equal day/amount pairs. The native final reducer counts the groups. After verifying the published seal and its parts, the adapter computes exact weighted cents in i128, checks the signed i64 output domain and emits days in ascending order. This preserves sums whose intermediate values exceed i64. There is no SQL input.

The child freezes the bounded log prefix into a private in-memory object store. An unfiltered Delta Kernel scan at the explicit version resolves the active Parquet files, including those that the requested predicates can skip. Only flat ASCII bundle basenames are accepted. The child hashes each file's bytes, checks the log size and installs those exact bytes in the store used by the coordinator and native executor. Before the first HTTP task it compares SHA-256 of compact JSON `[resolved_version, [[basename, size, lowercase_content_sha256], ...]]`, sorted by basename, with the caller's authorized fingerprint. It also reconstructs Arco's canonical manifest from those frozen bytes: the numbered commit JSON entries in version order, followed by active Parquet entries in basename order. Each entry binds the normalized path, byte size and SHA-256. Both digests must match before HTTP execution. The result reports the independently resolved version, file count and both digests. Qualification HTTP proxying requires explicit `AXON_QUALIFICATION_PROXY=1` and a loopback proxy. The V3 commit store and both hop secrets live in this process for one invocation. A `s3://` namespace in a V3 receipt names the in-memory store. No object service is contacted. The profile assumes a verified source of at most 8 MiB and one million rows, has a 128-task admission cap, and permits at most 10000 output days.

Build from `dist-exec/` with `cargo shared build --locked -p axon-orders-revenue`. The Turntable qualification drives this executable through its ordinary delegated Surface API.

For Turntable's opt-in local qualification, `--fixture-coordinator CATALOG SHA256` verifies and freezes each of up to four preprovisioned synthetic snapshots into one read-only planning store. The table name is the complete owner snapshot ID. The long-lived coordinator uses the standard HTTP task pools. The qualification binds a separate private Miniflare R2 table bucket to each WASM leaf, verifies its full contents before admitting callers, and shares a local exchange with the native final reducer. The table buckets have no S3 credentials. The loopback Worker and its Execution and container Durable Objects run under workerd.

The typed producer accepts the original stdin contract with `--local-worker CATALOG SHA256 SNAPSHOT INVOCATION`. It independently verifies the admitted directory, checks the private catalog version and both hashes, and uses the hash of the contract, invocation, snapshot and typed parameters as the execution ID. Each process verifies the exact private configuration bytes against the pinned SHA-256 before using its loopback port and credentials. Before finalization the producer checks the returned execution and publication root, the immutable manifest entries (up to 128 parts, 64 MiB and one million intermediate rows) before loading Parquet, and the V3 execution record, seal, receipts, pages and Parquet parts. An identical resubmission reads and verifies the sealed result again. The Turntable trial owns local fixture provisioning, process lifetime, the shared deadline, and final delivery authorization.

## Private synthetic Worker trial

The opt-in adapter also requires the trusted supervisor’s absolute Unix millisecond `deadline_at_ms` and `caller_scope_sha256` (the digest of the verified caller and Workspace). Its private profile supplies all origins, credentials, physical roots and fixture names. The hosted deployment requires the revenue changes and the hosted safeguards from Axon #186 at `9a55ba5e8723fff2979837a4a79af7c3a3404362`. The dedicated entry imports the guarded Worker implementation from that revision. Turntable's synthetic qualification pins and checks the combined source tree.

```sh
# Both checks are offline. The hosted-shaped profile requires the explicit flag.
axon-orders-revenue --check-hosted-worker "$PROFILE" "$PROFILE_SHA" --allow-hosted
# Actual submission, exclusively by the configured supervisor under separate trial authority.
axon-orders-revenue --hosted-worker "$PROFILE" "$PROFILE_SHA" "$SNAPSHOT" "$INVOCATION" --allow-hosted < "$AUTHORIZED_REQUEST"
```

Use a regular mode-0600 JSON file outside source control. The schema is closed. The fields are:

| Fields | Value supplied by the operator |
|---|---|
| `profile`, `safeguards_revision` | `orders_revenue_v1/hosted-worker/1` and the full #186 SHA above |
| `front_door`, `account_id`, `s3_endpoint` | Dedicated HTTPS Worker origin, approved account's 32 hex characters, and `https://<account>.r2.cloudflarestorage.com` |
| `output_uri_prefix`, `control_bucket`, `bucket_allowlist` | `r2://<exchange>/synthetic-orders-v1/<64-lowercase-hex-trial-id>/`, separate control bucket and explicit fixture/exchange/control bucket names |
| `stop_owner`, `spend_cap_usd` | Named operator with STOP authority and positive approved USD cap. The #186 coordinator's global spend ledger uses the deployment cap. |
| `budget` | Exact expected V1 spend guard after applying the request and deployment caps. Include every `per_execution` and `global` field. The scan cap is at most 8 MiB, the task cap is at most 128, and retries must be zero. The effective global USD cap must not exceed the approved spend cap. These are coordinator limits, not a provider billing guarantee. |
| `cleanup_ttl_hours`, `expires_at_ms` | Integer 1–24 hours and an absolute Unix millisecond expiry within that window. Both adapter and trial ingress check the window. |
| `coordinator_secret`, `exchange_read_key`, `exchange_read_secret`, `control_read_key`, `control_read_secret` | Dedicated coordinator credential and separate read-only exchange/control credentials. The adapter needs no table credential. |
| `fixtures` | One to four entries keyed by the owner's complete snapshot ID. Each contains exactly `delta_version`, `active_snapshot_sha256`, `manifest_sha256` and `table_uri`. |

Preprovision each synthetic fixture under `r2://<tables>/synthetic-orders-v1/<manifest_sha256>/<snapshot_id>/`. Store the owner's numbered Delta logs and active Parquet files at their relative keys. Store the canonical owner manifest array at `_fixture.json`. Each object has the keys `byte_size`, `path`, `sha256`, in that order, encoded as compact UTF-8 JSON without a trailing newline. List numbered commits first, then active data files in path order. The SHA-256 of those exact bytes must equal the owner's manifest digest. The two owner identities and their authorized active fingerprints come from the existing Arco descriptor/read protocol.

The coordinator freezes the manifest's complete log and data objects, verifying each size and hash before listening. The R2 WASM reader verifies one manifest per task and retains verified whole objects by key, at most 8 MiB of object bodies plus a 16 KiB manifest. Every actual GET attempt is metered, including failed reads. Native input scans refuse the reserved prefix before a read. Native final reduction reads sealed exchange inputs. Synthetic aggregates use at most 10,000 groups, at most the ordinary configured group limit, and reserve 1 KiB per group against the tighter existing task byte budget. Ordinary table limits are unchanged.

The synthetic execution ID binds the typed invocation, verified scope digest, normalized absolute deadline (no later than profile expiry), and private profile hash. The coordinator enforces the absolute deadline and reports its applied per-execution and global budget and STOP owner only on the synthetic route. The adapter refuses rows unless these match the pinned profile and the bounded publication and part checks pass. This is an execution binding, not independent provider evidence. The Turntable qualification separately verifies independently observed, signed provider receipts.

Use a dedicated copy of #186's hosted topology with `src/synthetic-hosted.js` as the front Worker entry. Set `TABLE_URI_PREFIX=r2://<tables>/synthetic-orders-v1/` and `TABLES_CATALOG=<snapshot_id>=<table_uri>,...` from the profile. Bind the hosted leaf's TABLES and OUTPUT to those exact buckets and its STOP_STATUS service to the dedicated front Worker's named StopStatus entrypoint. Bind CONTROL on the front Worker. Set the leaf and native endpoints to the dedicated routes. Keep #186's distinct coordinator and executor control credentials, guarded admission, STOP polling, bounded container instances and idle timeout. Supply `SYNTHETIC_PROFILE_SHA256` as the hash of the adapter's private file, `SYNTHETIC_EXPIRES_AT_MS` from that file, and `SYNTHETIC_STOP_OWNER` and `SYNTHETIC_SPEND_CAP_USD` equal to the deployment's explicit `STOP_OWNER` and `SPEND_CAP_USD`. Use privately supplied secrets for authentication at each hop. The trial route admits a named aggregate at `/synthetic/v1/<snapshot_id>/<manifest_sha256>/queries`.

Before a provider trial, the stop owner must verify the deployed source and image digests, effective token scopes, account, bucket bindings, spend ledger and scoped lifecycle rules. Reserve a fresh trial prefix in exchange and control. Record expiration for those exact prefixes, the fixture prefixes and the dedicated trial DO namespace. At expiry close ingress, apply STOP, drain and retain the receipt before authorized retirement. Preserve shared fixtures when their owner requires retention. Admission expiry closes the trial window. Object expiration, DO retirement and the final provider bill require provider-side evidence. No profile check performs them.

## Authorized count handoff

The browser app's `resolveQueryExecuteInput` and `runQuery` support a host-configured
`POST /private/v1/authorized-count` for `SELECT COUNT(*) AS row_count FROM axon_table`.
The dist-exec adapter expects a committed Delta bundle with a physical `value` column.
The browser result and the sealed native result carry one signed Int64 count. The browser
represents the count as a decimal string in its preview.

An embedding host supplying `AuthorizedHandoffPolicy.resolve` owns the read decision for the
selected canonical resource. The service verifies the resource on both browser-ready and remote
decisions. An eligible `remoteRequired` decision and matching grant can select the configured
same-origin route before browser admission. The grant binds the execution ID, authority decision,
caller scope, resource, Delta version and owner digests. Only the caller's explicit
`snapshotVersion` constrains the authorized pin. A newer catalog observation can coexist with an
older captured grant. Successful service results expose the executed `snapshot_version`.

The browser submits one request and verifies the returned execution ID, snapshot version, manifest
and Arrow schema. A missing configured route fails during preflight. A transport failure after
dispatch leaves the execution outcome unknown. Hosts pass `includeExplain=false` and use offset zero.
The adapter refuses a separate speculative overfetch budget. The standard editor uses its ordinary
browser resolver.

Run `axon-orders-revenue --authorized-handoff PROFILE PROFILE_SHA256` on Unix. It binds to
IPv4 loopback at the configured port and prints its address. The host owns the same-origin
HTTPS proxy, the private staging directory, grant issuance and revocation. Provision one
profile per authorized invocation in a mode-0700 owner directory with a mode-0600 JSON file.
Pass SHA-256 of the exact file bytes from the trusted supervisor. Set the following fields in the profile.

- `port` (zero selects an ephemeral port), `source_directory` (absolute), and `manifest_json`
  (the owner manifest's exact compact UTF-8 JSON encoded as a string).
- `bearer_sha256` (SHA-256 of the 64-lowercase-hex-character grant secret the host gives the
  browser), `deadline_at_ms` (the original absolute expiry), `max_scan_bytes` (up to 8 MiB),
  and `max_arrow_ipc_bytes` (up to 4096 bytes).
- `binding` with `execution_id`, `enforcement_owner`, `scope_id`, `policy_decision_id`,
  `table_uri`, `delta_version` (0–15), `active_snapshot_sha256`, `manifest_sha256`, and
  `resource` containing `connection_id`, `provider_namespace` and `provider_object_id`.

The request body contains `binding`, `deadline_at_ms`, `sql` and optional integer caps
`max_scan_bytes`, `max_arrow_ipc_bytes`, `max_result_rows` and `max_preview_string_bytes`.
The ingress compares the binding to the profile and clamps the remaining deadline and caps
to the stricter values. It rejects caps too small for the fixed count output before consuming the
grant. The ingress consumes an eligible grant by exclusively creating a receipt in the profile
directory before reading source data. Retain that receipt through grant expiry.
The reader verifies each listed object before accepting its bytes and opens the numbered
commit prefix and active files through directory handles with symlink following disabled.
The existing snapshot loader resolves the pinned version and checks the full active set.
Bundle copies, Delta log reconstruction, planning and both executor stages share one table-read
meter. Metadata-only requests carry no object body. The coordinator places and seals the typed dist-exec request, and the recipient
verifies the seal before encoding or returning any Arrow data. Errors are JSON with a typed
`error` code. The read meter covers source bundle bodies and table-store reads. The internal
seal exchange uses an isolated in-memory store, with a single bounded result part and an
independent Arrow delivery cap.

The local ingress binds to loopback. The qualification uses the real coordinator and separate
native HTTP endpoints for the two task pools. The fixture provides the grant and profile at the
same integration boundary where a production owner supplies its atomic policy decision and
snapshot provisioning.
Hosted WASM leaf placement and production owner integration require separate qualification.

Run the Chromium regression from `apps/axon-web` after building the browser WASM and
`axon-orders-revenue` from this checkout. Resolve the native binary through Cargo metadata.

```sh
AXON_HANDOFF_BIN="$(cargo shared metadata --no-deps --format-version 1 --manifest-path ../../dist-exec/Cargo.toml | jq -r .target_directory)/debug/axon-orders-revenue" \
  npm exec -- playwright test --config=playwright.authorized-handoff.config.ts --reporter=list
```

### Private COUNT with a WASM leaf

For loopback qualification through the same ingress, add a `hosted` object to the trusted
profile with these required fields.

| Field | Owner-supplied value |
|---|---|
| `plan` | `one_wasm_scan_one_native_count_reducer` |
| `planning_read_bytes` | The positive byte allowance for source capture, Delta reconstruction, and both planning passes |
| `output_root`, `control_bucket` | The exact `OUTPUT_URI_PREFIX` and `CONTROL_BUCKET` of the scoped dist-exec deployment |

Use a lowercase SHA-256 execution ID and a synthetic `table_uri` with the profile's manifest
digest in its path. The manifest lists the numbered commits through the explicit version,
followed by exactly one active Parquet object. The runtime verifies those exact bytes and
resolves the active set again from Delta. The source directory may also contain newer commits.

Use the front door's existing pricing, spend guard, and exchange/control store settings. Set
`TABLES=orders=<table_uri>`, one `LEAF_ENDPOINTS` base and one distinct `NATIVE_ENDPOINTS`
base, and the private `LEAF_SHARED_SECRET`. The adapter builds a separate empty planning
store and makes no startup fixture reads. The ingress and the task and store endpoints are
loopback-only for this mode. The adapter creates its own internal coordinator credential.

The ingress compares the sum of the planning allowance and the leaf's 16 KiB manifest plus
Parquet allowance with the smallest of the owner cap, any explicit caller cap and the deployed
per-execution scan cap. This precedes source capture. An atomic create in the deployment's
control store must acknowledge the owner/execution reservation before any table body read.
The reservation identifies the exact profile digest and effective deadline. Replacements for
the same owner/execution use the same control location and key, including after expiry or an
ambiguous response. The owner must supply a stable control namespace and authorize retention
of these reservations and the leaf slots for the full replay window. The route never deletes
them. Source and table reads use this allocation. STOP, spend, exchange and bounded result
readback keep their own controls.

The receiver's loopback task bridge must forward `POST /v3/count` to the adapter's named
`CountDispatch` Service entrypoint. Grant that binding only to the owner-operated bridge.
The bridge carries the exact bytes and the three `x-axon-count-*` headers. The coordinator
and adapter share a dedicated `COUNT_DISPATCH_HMAC_KEY` (32 random bytes encoded as 64 lowercase
hex characters). Access to that key is the coordinator identity. Scope the key to this owner
and control/output namespace, and keep it out of ingress clients, the bridge and the leaf.

The coordinator HMAC-SHA256 signs the ASCII string
`axon-count-dispatch-v1\n<owner-sha256>\n<profile-sha256>\n<leaf-allowance>\n`
followed by the exact serialized V3 bytes. The bytes carry the execution ID and absolute
deadline. The adapter uses its configured `COUNT_OWNER_SHA256` and validates the MAC before
reading the stable receipt at `_ops/count-admission-v1/<owner-sha256>/<execution-id>` under
the authorized output prefix in `CONTROL`. It compares the receipt's profile, allocation and
absolute deadline and observes live STOP on that same control root. Only the adapter receives the
`CountLeaf` binding. It passes the unchanged bytes and the receipt's leaf allowance through a
named RPC call. The leaf verifies the bytes again against the per-invocation reservation,
checks STOP independently and creates its single-use claim before reads.

The configured output URL uses canonical percent escapes. The receipt and STOP keys use its
once-decoded path segments. Native `object_store` preserves that string as the object key and
escapes it for HTTP transport. Workerd uses the same string directly in the R2 binding.

Both `wrangler.private-count.toml` overlays are opt-in placeholders. Hosting needs the native
receiver and reducer, the owner-operated loopback bridge, provisioned scoped control and exchange
transport, and an immutable authorized fixture available both to the receiver's local source
directory and to the leaf's `TABLES` binding. Use the existing `StopStatus` named entrypoint
with the same control bucket and output root. Keep the ordinary Worker configurations for ordinary
tasks. The physical plan must contain one eligible WASM scan and one native reducer. The two
dispatches have no resends, replacement fences, or speculative copies. Arrow delivery requires
verified published state and the bounded single-result checks above. In this mode
`x-axon-scan-bytes` reports the reserved upper bound, including unused allowance.

### Local receiver launch readiness

A trusted local supervisor can opt in through the same private, hash-pinned
`--authorized-handoff` profile. Include the `hosted` configuration above and a
`readiness` object with two fields.

- `launch_id` is the canonical lowercase UUIDv4 the supervisor assigned to this launch.
- `bearer_sha256` is the digest of a separate 32-byte random credential encoded as
  64 lowercase hex characters before hashing. Use a fresh credential per launch.

The receiver validates the private profile, manifest, and COUNT configuration
before it creates a fresh boot UUID and serves the optional route. Send
`POST /private/v1/count-readiness` directly to the printed loopback address with
the readiness bearer and a JSON body containing exactly `role` and `launch_id`.
The role must be `coordinator`. The receiver reads at most 256 body bytes with
a one-second timeout. A matching, authenticated request before profile expiry
returns `launch` (the trusted role and launch ID), `boot_id`, and
`profile_sha256` with `Cache-Control: no-store`. The returned digest matches
the supervisor's trusted SHA-256 of the exact private profile file bytes. Its
coverage ends at those bytes. Environment-derived hosted COUNT configuration
and full deployment identity require separate verification. Repeated probes
return the same boot ID. A receiver started again with the same profile gets
a new boot ID.
Omitting `readiness` leaves the route unregistered. Probes have no access to
query admission, the source, or the task and store clients.

The proof relies on the supervisor's ownership of the loopback listener and
trusted profile injection. Keep the route and credential inside that boundary.
Connecting it to the provider launch observed in #258 requires a trusted owner
to deliver that claim's launch ID to the intended receiver process, provision
the probe credential, and verify replies over a process-bound private transport.
An admission consumer would also need to revalidate the launch and boot before
dispatch and establish ownership before any retirement.

From `dist-exec`, run the receiver checks against the existing local COUNT
fixture. The binary unit tests assert zero table and output operations. The
integration test starts two receiver processes, checks refusals across contexts,
and prints both launch IDs, profile digests, PIDs, and boot IDs before and after
restart.

```sh
cargo shared test --locked -p axon-orders-revenue --bin axon-orders-revenue -j2 count_readiness -- --nocapture
cargo shared test --locked -p axon-orders-revenue --test count_readiness -j2 -- --nocapture
```

### Receiver container image (build and smoke test only)

`Dockerfile` builds `axon-orders-revenue` for linux/amd64 with `--authorized-handoff` as the
entrypoint (non-root user, no exposed port, no default arguments, no baked-in secret or profile).
Build and verify it only with `scripts/image-gate.sh`. The script refuses unless the checkout HEAD
equals the 40-hex `--commit` and has no tracked changes. It then builds from an isolated
`git archive` of that commit: a fresh bare repository that borrows only the object store, so
local `info/attributes`, replace refs, system and user config do not affect the bytes. Untracked
and ignored files cannot reach the build. It checks platform, revision label, user and ELF
executable, and confirms startup refuses a missing staging profile, a proxy variable and wrong
arguments, each with the receiver's own diagnostic.

The script suite is `cargo test -p axon-orders-revenue --features gate-suite --test image_gate`.
It stays outside default test discovery, and the `count receiver image` PR workflow runs it.
A manual `docker build` does not verify its source, so its `SOURCE_COMMIT` label proves nothing.
Nothing is published: the tag-driven `dist-exec-images.yml` does not build this image, and it
stays unpublished until a reviewed transport and an operator qualify it. The smoke test starts no
receiver and serves no COUNT.

#### Opt-in startup supervisor (image side only)

The image also carries three binaries from the same verified build: `axon-count-loopback` (the
forwarder), `axon-count-receiver-supervisor` and `axon-count-receiver-exec` (the fixed helper). The
default ENTRYPOINT is still the receiver directly, so #277's exact start command and this gate's
entrypoint check are unchanged. A caller opts in per run with
`--entrypoint /usr/local/bin/axon-count-receiver-supervisor`.

- Pins: `axon-count-receiver-supervisor <profile-sha256> <launch-id> <forwarder-listen>`. The
  digest and launch id are known before any profile byte arrives; the forwarder address is loopback.
- Control: the supervisor binds `/run/axon-count-receiver/control.sock` inside a directory it
  verifies as owned, mode 0700 and empty. The socket's own mode follows the process umask; it is not
  chmod'ed, because the 0700 parent is what keeps it private, and no pathname mode change is made. `axon-count-receiver-exec profile|readiness` reads
  bounded stdin (profile at most 65536 bytes, readiness bearer 64 hex digits) and delivers it. The
  helper has no shell and no other argument, and it never prints its input.
- Order: forwarder started and answering HTTP on its bound address; one profile whose bytes match
  the pinned digest and launch (any other bytes are refused and not counted; a second accepted
  profile is refused); the profile is written once with create-new at mode 0600; the receiver starts
  with an allowlisted environment (only the deployment keys in `RECEIVER_ENV`) and reports its bound
  loopback address; a readiness bearer whose digest matches the profile must produce two responses
  with the exact launch and profile digest and the same boot id before the supervisor reports ready.
- Lifecycle: the whole startup has one deadline. TERM is handled at every stage. A child exit fails
  the supervisor. Only owned children are signalled, first with TERM and then with KILL after a
  bound, and both are reaped. Readiness does not query the store.
- Artifacts and trust contract (what is provable on Linux). The supervisor deletes no pathname, ever.
  A launch needs a fresh, empty control directory: any entry already there is refused, and the
  launch touches nothing in it. The socket and the profile are created with `bind` and `create_new`,
  which never replace an entry. The profile's descriptor is held for the launch's whole life, and at
  stop its bytes are zeroed through that descriptor, so the step looks up no name: whatever the name
  refers to by then, nothing else is written, and this launch's bytes are overwritten. The descriptor
  is retained before the first byte is written, and it is never replaced or dropped: a failed write
  after it is held is terminal, and a second profile is refused before anything is created or written. The profile
  name and the socket name are left as found; a stopped socket accepts no connection. This is exact
  for the descriptor the launch holds. It is not a claim about pathnames, which are not checked or
  changed, and it is not protection from a process with root in the guest, which can read the
  profile while the launch runs. The trust boundary is the private guest: the 0700 directory, owned
  by the receiver's uid, and the container's own storage, which is disposed of with the launch.
- Helper reply contract: exit 0 only for the exact success for the request's kind (`delivered`, two
  fields; `ready`, six fields with a loopback receiver address, a v4 launch id, the profile digest
  and a v4 boot id); the reply must be one canonical compact JSON line. Exit 1 is a well-formed
  refusal with a stable code and bounded fields. Exit 3 is a transport or wire failure
  (`HELPER_UNAVAILABLE`, `HELPER_TIMEOUT`, `HELPER_IO`, `HELPER_NO_REPLY`) or a reply that is not
  that shape (`HELPER_REPLY`); its content is never printed.

Proof in this PR is image and runtime only:

- `tests/count_receiver_supervisor.rs` (feature `gate-suite`) runs the real Linux binaries natively
  in hosted CI against the receiver's synthetic hosted fixture in a private temporary directory.
- `image-gate.sh` runs the three new binaries and their refusals in the assembled image under
  `--network none`.
- `scripts/guest-smoke.sh` boots the exact assembled image on linux/amd64 with `--network none`, a
  read-only root, `--cap-drop ALL`, no published ports and the shipped entrypoint. Inside the guest
  it delivers the exact synthetic profile through `axon-count-receiver-exec`, checks the negative
  cases (readiness before a profile, one changed byte, a duplicate, a wrong bearer), requires the
  supervisor's two-probe readiness with the exact profile digest and launch, checks the children are
  the supervisor's own and the guest listens only on loopback, then stops the container with SIGTERM
  and requires exit 0 and both children's TERM status. It submits no COUNT query and makes no
  outbound call. Its evidence directory is uploaded as the `count-receiver-guest-smoke` artifact.

The STOP record in the smoke fixture is written by the operator's supported path
(`axon_object_commit::set_stop` on the output store that `stop` uses), with no guard, fence or
query. The smoke observes that it is present before startup and unchanged after shutdown. It does
not exercise a fence, and it claims none.

Nothing here is the Cloudflare Container exec path, and the production CONTROL and exchange adapter
is not part of this PR.

## Local scoped COUNT admission preflight

A digest-pinned hosted profile can set `hosted.read_only_store_endpoint` to
`http://127.0.0.1:<port>/v1/count-store` for offline qualification. Supply
a canonical `r2://` output root and omit the startup `readiness` block. The
receiver validates the private request and its scan cap first. The loopback
endpoint serves `count-scoped-preflight.js` with a named
`COUNT_COORDINATOR_STORE` Service binding to the exact #247 adapter.
The Rust `CountStoreClient` verifies the returned coordinator role, root and
execution before reading STOP. The Worker also checks the owner through
the Store's reservation key policy. The profile pins the trusted loopback
endpoint. The endpoint needs its own trusted listener or namespace.

A present STOP returns `503 stopped`. Unavailable or mismatched Store
evidence returns `502 outcome_unknown` when the transport fails before
the effective receiver deadline, including when its two-second timeout
expires first. If the effective deadline expires while waiting for the
request or Store, the receiver returns `504 deadline_exceeded`. A clear
STOP returns `503 durable_authority_required` before either one-shot
claim, Delta source capture, or task dispatch. This mode constructs no direct S3 backend.
Its local Worker serves only the binding handshake and the scoped STOP read.
The receiver cannot use it for execution, settlement or resume.

The focused PR job builds the native receiver from the exact PR head and
uses #255's verified module allowlist to load #247 into pinned Workerd.
The existing Worker job tests the PR merge ref. The focused test counts
every loopback request before bridge validation, each Store RPC, and the
local R2 reads. It also checks the exchange bucket and receiver exit.
It uses the #231 v0 manifest and its byte contract. The 16,384-byte planning allowance plus a 16,384-byte
manifest bound and the 548-byte Parquet object total 33,316. A cap of 33,315
produces zero loopback requests and zero Store RPCs. At 33,316 the receiver
reaches the scoped STOP and authority checks. A held STOP reply exercises
the receiver's deadline refusal. The test verifies that no leaf or reducer
is dispatched. The historical verified Arrow and v0/v1 COUNT results belong
to #231's separate executable harness.

To reproduce from `dist-exec/` with the pinned lockfile dependencies and the
verified #247 source in a separate checkout or archive:

```sh
cargo shared build --locked -p axon-orders-revenue --bin axon-orders-revenue
AXON_COUNT_STORE_PAIR=1 AXON_COUNT_SCOPED_PREFLIGHT=1 \
AXON_COUNT_STORE_PAIR_SOURCE=/path/to/verified-247/dist-exec/crates/front-door/worker \
AXON_ORDERS_REVENUE_TEST_BIN=/absolute/path/to/the-built/axon-orders-revenue \
  node --test --test-name-pattern='^scoped preflight reads|^native authorized COUNT joins' \
  crates/front-door/worker/test/count-store-pair.test.mjs
```

The PR workflow retains source trees, executable digest, build commands
and TAP evidence as `count-scoped-preflight`. The Store pin is
`239e58338ad329acca2726089ce5b34cfba4a987` (tree
`4d914cbcd8bc72966dcbbff9f60a47f84d39c71b`), which includes #238
`7b52940adbe1e911296e5360b290cc5d7706e77f`. Their tip patch IDs are
`b35564af14ff877393c8c2b645e62532f1f5b685` and
`fab54c05f192b1d91768b87ca016fe1f6c01bb4f`. The receiver changes
start from merged main `708fdac00f3f15f853111042c93a2e4185740c45`.

Writable admission requires deployed scope validation and deployed scan
cap and wall-time guards alongside the profile and request limits.
Write enablement also requires a single durable authority for STOP identity,
generation-bound registration, and verified settlement of resolved or
ambiguous actions. #249 has only publication and marker actions and no
bound verifier. The receiver reservation, leaf read claim, owner slot,
ledger, and other control and exchange writers require explicit ordering
under the same authority. #243's STOP installation identity must agree
with #249's epoch and request ID. The other reviewed tips remain outside
this candidate.

| PR | Reviewed tip | Stable tip patch ID | Assembly dependency |
| --- | --- | --- | --- |
| #248 | `baf8515476cfa2f648d6e06f3cca39b8e537cc50` | `9a134f8988f0c4733eed071bc055dd005c7a3a34` | Generation-scoped marker client |
| #249 | `a67aae2b83f37b067660686708be4df9920c54ec` | `92634df20467808282c4d39b19138bec5d8beea0` | Lifecycle authority prototype and verifier seam |
| #241 | `ec5a08e8a77f793b2962ba35d5ba0fdbe270e471` | `10f3cb4d1d52c89186342d381804cfc6dc6c3b73` | Completed publication fence before settlement |
| #243 | `6845d0425dfa2fd221a4003cf608de7fe9d649a2` | `18789fc360d48e6f941ca67cb4d4207aeceb6ae2` | STOP installation identity |
| #227 | `6ff03d137e2e530e11ed89495e8ccc0bc70bd0c4` | `77c5463c7044271afaea1b13fd2a70f133a9501c` | Independent ordinary task routing |

The #288 startup receipt and the scoped R2 read receipt cover different
cuts of the receiver lifecycle.
