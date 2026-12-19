# Private editor staging target (#175)

This is a disposable staging target for the opt-in private Delta reader in [#175](https://github.com/daxis-io/axon/pull/175), consumed by the hosted runner in [#178](https://github.com/daxis-io/axon/pull/178) in its `--staging-test-broker` mode. It serves the recorded #175 enabled build unchanged, behind Vercel deployment protection, with a same-origin test broker over a private S3 copy of the synthetic #148 fixture. It is not production, holds no customer data, and is meant to be torn down after the live trial.

## What runs where

| Piece          | Where                                                                                                                                                                                                                 | Identity                                                                                                                                                                                                |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Editor         | Vercel project `daxis-tech/axon-private-editor-staging` (`prj_gRVB3XOA2cm3WxMtl9v6Op9slfin`). **Preview** deployments only, Vercel Authentication (standard protection), preview toolbar off, no env vars, no domains | Clean build `f4b6516a33259a9b1806e24607df16cfaac8fbd6`, 56-file manifest `ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a`, facade wire `28ace3d8…` decoding to `26909a99…`            |
| Broker         | Two Node functions in the same deployment (`cle1`). Rewrites send `/v1/catalog/read-access-plan`, `/object-grants/:grant/:action` and `/v1/staging-test/:op` to them                                                  | Code in `broker/`, deployed from a clean commit recorded in deployment metadata (`stagingCommit`) and reported by its health endpoint                                                                   |
| Fixture        | Private S3 bucket `axon-private-editor-stg-<account>-<stamp>` under `orders/`. Block Public Access on, TLS-only policy, SSE-S3, bucket-owner-enforced                                                                 | #148 `8d52f15`: v5 V2 checkpoint and sidecar, v6 removal, v7 restore, fixture-only v8 copy of v6                                                                                                        |
| Broker state   | DynamoDB `axon-private-editor-stg-<stamp>`, on demand, TTL                                                                                                                                                            | Sessions (by SHA-256 of the token, bound to one deployment ID), executions, grants, operation markers and records                                                                                       |
| Storage access | Role `axon-private-editor-stg-broker-<stamp>`, assumed with the deployment's Vercel OIDC token                                                                                                                        | Trusts only `owner:daxis-tech:project:axon-private-editor-staging:environment:preview`. It can list `orders/_delta_log/`, get `orders/*`, and get, put, update, condition-check and query the one table |

The AWS resources form one CloudFormation stack (`stack.yaml`) in the Axon development account (`axon-dev` SSO, us-east-2). The stack carries the tags `Project=Axon`, `Environment=staging`, `Purpose=private-editor-qualification`, `PullRequest=daxis-io/axon/pull/175` and `Teardown=infra/staging/private-editor/README.md`. That account already hosts Axon's public S3 fixture and other Daxis staging stacks. It is also the organization's management account, so a dedicated member account would be better for anything long-lived.

## Coverage: HTTP versus browser

`verify.mjs` is **HTTP-only**. It issues direct requests, without a browser, against the bound deployment and the bucket. It establishes:

- served build bytes
- deployment protection and broker or operator rejection without credentials
- storage privacy
- scoped listings and reads
- controlled renewal through `control.mjs`

It says nothing about the editor UI, workers, WASM compilation, browser caching or CDN behaviour as seen by a browser.

Browser coverage belongs to the #178 runner. Earlier diagnostic browser runs used a modified copy of the runner (labelled `NOT-QUALIFYING`). They are not qualification evidence and are not part of this PR.

Access-control invariants under concurrency, partial failure and retries are exercised only by the deterministic local tests in `test/`, on synthetic state. They are not tested by probing the live deployment.

## Trusted binding to one deployment

Every command that sends a secret goes through `binding.mjs`: `operator.mjs login`/`revoke`, `control.mjs` and `verify.mjs`.

- **Pinned in code:** the team (`team_6IZpCCCwp6s0gWM5gVGSCQOo`, `daxis-tech`), project ID and name, preview target, OIDC subject and deployment purpose.
- **`binding.json`** (owner-only) names one immutable deployment ID, its URL, origin and broker commit. `operator.mjs bind` (or `deploy.mjs`) writes it only after fetching that deployment from the Vercel API and checking every pinned field. The deployment must be `READY`, private, not deleted, with no aliases, the right purpose and the exact OIDC claims.
- **Before each use** the record is re-checked against the pins, and the deployment is re-fetched by ID and re-checked. A provider error, a changed commit or URL, a production target or a tampered origin throws before any request is sent. An unreconciled deploy run in the journal blocks it too.
- **Session and cookie files** carry `origin` and `deploymentId`, and must match the binding.
- **Server-side**, each session is bound to the runtime `VERCEL_DEPLOYMENT_ID` that minted it, so it cannot be used on another deployment. Login checks that the server's deployment ID is the bound one.
- **`tools.json`** (owner-only, `operator.mjs tools`) pins the Vercel CLI entry script. The runner starts `control.mjs` with a minimal `env -i` PATH, so the CLI is run with the same Node.

## State model

All transitions are conditional and run as `TransactWriteItems` with a `ClientRequestToken`. A retry after an ambiguous failure (the request was sent but the outcome is unknown) is therefore idempotent. Transient failures get at most three attempts; conditional failures are answers, not retries. The invariants, each tested in `test/state.test.mjs`:

- **Terminal revocation.** Nothing clears `revoked`. Arming, creating an execution, renewing and issuing a grant all require `revoked = false` in the same transaction, so a reader holding a pre-revocation copy also fails.
- **Table read withdrawal.** The operator can withdraw the cookie's read access to the sole configured fixture table for the rest of that session. The authenticated session remains usable for controls such as `collect`. Initial plans and renewals check permission in the transaction that would change the execution or issue a grant. List, head and range check current permission at admission, including after an awaited first-range reservation.
- **Stable execution binding.** The first plan creates the execution (version, scope, mode, generation 1) and its grant atomically. A renewal advances `generation` by exactly one from the value read, with version, mode and scope unchanged. Concurrent first plans or renewals yield contiguous generations with none lost.
- **Single arm consumption.** An arm is removed in the same transaction that creates the one execution it applies to, conditioned on its `armId` and window. A racing execution sees the cancellation and proceeds ordinary. `collect` clears only the arm it observed.
- **Admission on the current execution.** Each object request re-reads the execution. A denied renewal marks the execution `denied`, which is terminal: every grant of that execution, including an earlier one that has not expired, is refused with `blocked`. A grant whose generation is no longer current gets `grant_expired`, so the client renews.
- **First-range reservation before storage I/O.** The whole request is validated before any reservation: object, method, bounds and scope. On an armed first grant exactly one valid data range (path, start, end) is then reserved, and the holder may retry it.
  - Only a confirmed conditional failure, meaning a competing reservation, makes a range wait for expiry and return `grant_expired`.
  - Store errors and exhausted transaction conflicts stay service errors (503).
  - After the awaited reservation, expiry and the execution are checked again before S3 is read.
- **Fail closed on reads.** A failed session read returns 503 and touches neither storage nor records. Any other state or storage failure returns 503 and is recorded as failed traffic.
- **Issued timestamps.** Plan records carry `grantIssuedAtMs` and `grantExpiresAtMs`. The verifier derives the first grant's lifetime from them.

## Evidence and counters

Each attributable broker operation (valid session and `x-daxis-request-id`) writes a start marker before doing any work and a record after replying. Records are ordered by an atomic per-execution completion counter, not by clocks, so causally later requests sort later across function instances. `collect` returns:

- `operations` in completion order. Operations include failed ones (`failed: true`, 5xx).
- `completeness`: `started`, `recorded`, `unknownOutcome` (markers without a record), `failed`, and `storageUnknown` (S3 attempts with no response, recorded with null status and bytes).
- `layers`:
  - `broker` only when `unknownOutcome` is 0.
  - `storage` only when, in addition, `storageUnknown` is 0.
  - `cdn` never, because no CDN logs are available.

  A missing layer means unmeasured, never zero.

`control.mjs` exits non-zero for an `approved` or `denied` collect with any unknown outcome.

Requests that fail before attribution are not counted. That covers no session, a session read failure and a failed start marker. They never reach storage. Broker counts are the bodies the function received and emitted, not edge-observed bytes. Storage counts are the bodies of the broker's own S3 responses, not S3 server logs.

## Verification receipt

```sh
node infra/staging/private-editor/verify.mjs --origin "$(node infra/staging/private-editor/operator.mjs origin)" \
  --expect-commit <broker commit> --receipt ~/.config/axon/private-editor-staging/verification.json
```

The verifier prints the receipt path and its SHA-256. The receipt is written only after every check and comparison passed, with `"status": "verified"`, and it contains no secret. It records:

- **`expected`:** the pinned team and project, the requested origin, the expected broker commit, `target: preview` and the OIDC subject.
- **`provider.atStart` / `provider.atEnd`:** the Vercel API's view of the deployment before and after verification. That is owner and team, project ID and name, immutable deployment ID and URL, target (`preview`), readiness, OIDC subject and deployment metadata (broker commit, stack, build, fixture).
- **`health`:** the running broker's own deployment ID, project, environment, commit, stack, bucket, table, `tableRoot`, inventory digest and config digest.
- **`stack`, `privacy`, `build`, `module`, `checks`:**
  - stack ownership
  - the `tableRoot` returned by a real plan
  - the live bucket inventory digest against the pinned fixture and the broker's baked inventory
  - Block Public Access, policy status and anonymous list and GET results
  - served bytes, scope and renewal results
- **`comparisons`:** every equality the success depends on, all `true`.

Fields read by the #178 runner (`qualificationTarget` at `de8ff7c`) keep their v1 locations:

| Runner check                                               | Receipt field                                                                                      |
| ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `schema === 'axon.private-editor-staging-verification.v1'` | `schema`                                                                                           |
| exact origin                                               | `origin` (equals `expected.origin` and `provider.atEnd.origin`)                                    |
| `authority === 'mock_broker'`                              | `deployment.authority`                                                                             |
| broker revision (40 hex, not the withdrawn `622e1b5`)      | `deployment.stagingCommit` (equals `provider.atEnd.meta.stagingCommit` and `health.stagingCommit`) |
| app manifest                                               | `build.manifestSha256`                                                                             |
| fixture                                                    | `fixtureRevision`                                                                                  |
| table                                                      | `fullName`                                                                                         |

## Runner inputs (#178 `--staging-test-broker`)

| Input                              | Value                                                                                            |
| ---------------------------------- | ------------------------------------------------------------------------------------------------ |
| `PLAYWRIGHT_BASE_URL`              | the bound origin (`operator.mjs origin`)                                                         |
| `AXON_PRIVATE_TABLE`               | `axon_staging.analytics.orders`                                                                  |
| `AXON_STAGING_VERIFICATION_FILE`   | `~/.config/axon/private-editor-staging/verification.json`                                        |
| `AXON_STAGING_VERIFICATION_SHA256` | the SHA-256 printed by `verify.mjs`, confirmed independently                                     |
| `AXON_DEPLOYMENT_COOKIE_FILE`      | `~/.config/axon/private-editor-staging/deployment-cookies.json`                                  |
| `AXON_PRIVATE_SESSION_FILE`        | `~/.config/axon/private-editor-staging/session.json` (table scope, 8 h, bound to the deployment) |
| `AXON_PRIVATE_CONTROL`             | absolute path of `infra/staging/private-editor/control.mjs`                                      |
| `AXON_STAGING_OPERATOR_DIR`        | optional; defaults to `~/.config/axon/private-editor-staging` under `HOME`                       |

The runner checks the receipt digest and fields before reading either cookie file. `control.mjs` implements the contract:

- `capabilities` returns `{"renewal":true}`.
- `arm` is one-shot. The next new execution gets an 8 s first grant, one reserved data range, `grant_expired` on a later range, then an approved (generation 2, 60 s) or denied renewal. An unused arm lapses after 180 s.
- `collect` returns the session's ordered operations with completeness and layers.

Staging reports `policyAuthority.authority: mock_broker`. That is the only honest value for a first-party test broker. #178 classifies these receipts as `hosted-staging-test-broker`, separate from Unity Catalog or Delta Sharing qualification.

### Same-table permission checks

```sh
node infra/staging/private-editor/operator.mjs withdraw-table-read \
  --operator-dir "$D" --session-file "$SESSION_FILE"
```

The command revalidates the preview binding and uses the operator key with the specified bound session cookie. The control acts on that cookie's session and is safe to repeat. Use one freshly signed-in session with withdrawal before its first request, one with withdrawal after a successful exact-snapshot plan and data range, and a separate authorized session as a positive control. Use `axon_staging.analytics.orders` and the same snapshot for all three.

The session without read access gets `403 blocked` for the plan. After withdrawing access from the session that already has a grant, reuse its original cookie, request ID and grant ID for list, head and range. Renew with the original request ID and snapshot. Expect `403 blocked` on all four while the issued grant's expiry is still in the future. The same cookie can collect complete evidence showing zero storage requests for those denied operations. The separately authorized session can still plan and read the same data range. The admission check applies to new requests, and storage I/O already admitted can finish.

## Trust: this trial versus production

| Concern             | This staging target                                                                                                                                                                                    | What production needs                                                                                  |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------ |
| Outer access        | Vercel Authentication. The runner uses an automation bypass exchanged for a `_vercel_jwt` cookie (7 days)                                                                                              | Production domain and auth, no automation bypass                                                       |
| Project identity    | Test-only login with the operator key. A random 256-bit `private_session` cookie (HttpOnly, Secure, SameSite=Strict, 8 h, terminally revocable, bound to one deployment). No identity provider or user | Identity-provider-backed Daxis session for a real user and project, with audit                         |
| Policy authority    | The broker itself (`mock_broker`): fixture allowlist, snapshot or table scope, grants bound to session, execution, table, version and generation                                                       | Unity Catalog or Delta Sharing entitlements per user and table, including row filters, masks and views |
| Renewal control     | Operator-armed, one-shot, scoped to the caller's session                                                                                                                                               | Policy-driven, with no test controls deployed                                                          |
| Storage             | Private S3. The role is reachable only from this project's preview OIDC subject and is read-only on the table prefix                                                                                   | Per-tenant credentials with CloudTrail and S3 access logs                                              |
| Telemetry           | Self-reported by the broker, with completeness. No CDN layer                                                                                                                                           | Independent service logs                                                                               |
| Deployment identity | Provider-verified binding plus a verified receipt pinned by digest                                                                                                                                     | Release workflow attestation (`deploy-axon-web.yml`)                                                   |

## Pinned revisions

| Pin                                        | Use                                                                              | Ancestor of this branch?                                                                                |
| ------------------------------------------ | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `f4b6516a33259a9b1806e24607df16cfaac8fbd6` | #175 clean build source                                                          | yes                                                                                                     |
| `0aa3812b0b2de252665e666a369714616044e88b` | #175 head and receipt archive (`bundle-manifest.json`)                           | yes (this PR's base)                                                                                    |
| `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` | #148 fixture and oracle (`fixture.mjs`, `seed.mjs`, `verify.mjs`, tests)         | **no**: `git fetch origin 8d52f15dfd303e1dec500afc5fd4d3cc29d414e2` (`refs/pull/148/head`)              |
| `8bd7b122c06b6465a3d6d5563cefb107aeb72426` | #178 evidence contract (`staging-evidence.mjs`) loaded by tests and the verifier | **no**: `git fetch origin 8bd7b122c06b6465a3d6d5563cefb107aeb72426`, an ancestor of #178 head `de8ff7c` |

Tools that need a non-ancestor pin read it with `git show <sha>:<path>` and fail if the object is missing.

## Operator runbook

Run these from the repository root with the `axon-dev` AWS profile and a Vercel CLI login that can access `daxis-tech`. Each command passes the team explicitly and never changes the CLI's default team.

```sh
D=~/.config/axon/private-editor-staging
node infra/staging/private-editor/operator.mjs init            # operator key and bypass secret (0600)
node infra/staging/private-editor/operator.mjs tools           # pin the Vercel CLI entry for env -i callers
node infra/staging/private-editor/operator.mjs register-bypass # once, on the pinned project ID

# AWS: create (or update) the stack, then seed the fixture
STAMP=$(date -u +%Y%m%dt%H%Mz)
aws cloudformation create-stack --region us-east-2 --stack-name axon-private-editor-stg-$STAMP \
  --template-body file://infra/staging/private-editor/stack.yaml --capabilities CAPABILITY_NAMED_IAM \
  --parameters ParameterKey=Stamp,ParameterValue=$STAMP \
  --tags Key=Project,Value=Axon Key=Environment,Value=staging \
    Key=Purpose,Value=private-editor-qualification Key=Owner,Value=ethan-urbanski \
    Key=PullRequest,Value=daxis-io/axon/pull/175 Key=Teardown,Value=infra/staging/private-editor/README.md
node infra/staging/private-editor/seed.mjs axon-private-editor-stg-<account>-$STAMP

# Deploy from a clean commit. Reconciles, journals, deploys a preview and writes binding.json.
node infra/staging/private-editor/deploy.mjs --stack axon-private-editor-stg-$STAMP \
  --dist <checkout>/apps/axon-web/dist --out <empty scratch dir> --operator-dir $D

# Verify (HTTP-only), preserve the previous preview's evidence, retire it, mint the runner's files
node infra/staging/private-editor/verify.mjs --origin "$(node infra/staging/private-editor/operator.mjs origin)" \
  --expect-commit <deployed commit> --receipt $D/verification.json
node infra/staging/private-editor/operator.mjs export-evidence --deployment <previous dpl_...>
node infra/staging/private-editor/operator.mjs retire            # dry run; review, then --execute
node infra/staging/private-editor/operator.mjs login --scope table
```

Before the first deploy, set the project to Node 24.x and disable preview feedback (`PATCH /v9/projects/<id>` with `{"nodeVersion":"24.x","enablePreviewFeedback":false}`). The toolbar injects a script into HTML at deploy time. `deploy.mjs` refuses to run unless protection, team OIDC, Node 24.x, preview feedback off and no env vars all hold.

### Recovering an interrupted deploy

`deploy.mjs` writes a journal entry (`journal.json`) before calling Vercel. The entry lists the deployments that already exist. Each new deployment ID, URL, target and alias set is recorded as soon as it is known.

While Vercel shows no production deployment, it promotes the next CLI deployment to production even with `--target=preview`. Such deployments are recorded and removed. They are inert, because the broker role does not trust `environment:production`.

If a run stops partway, every credential-bearing command refuses until the journal is reconciled:

```sh
node infra/staging/private-editor/operator.mjs reconcile           # dry run: shows what would be removed and why
node infra/staging/private-editor/operator.mjs reconcile --execute
```

The bound preview is decided by `binding.json` verified against the provider, not by the journal. A run interrupted between writing `binding.json` and journaling it as bound is therefore settled as bound, and its preview is kept. A run interrupted before `binding.json` was written loses its new preview, and the previous binding stays. `retire` only removes previews whose evidence was exported with `export-evidence`. The export is an owner-only JSON of that deployment's sessions (by token digest), executions and ordered operation records. Grant IDs are not exported.

When `binding.json` exists, reconciliation acts only if the provider verifies the binding, or positively confirms that its deployment no longer exists (the CLI's `(404)`). Any other outcome halts reconciliation before anything is removed or journaled, and the preview and journal are preserved. That includes a timeout, a denied or throttled call, malformed output, an unreadable record or a failed check. The deployment named in `binding.json` is never removed, whatever the provider reports.

Reconcile only ever removes deployments of the pinned project that carry this tool's purpose metadata. That covers production promotions and deployments created by an interrupted run, which are found through the journal or the provider listing. Each one's ownership is re-checked by ID before removal. Reconcile never removes the bound deployment. Any foreign deployment or surviving alias makes it refuse.

## Gates

```sh
node --test infra/staging/private-editor/test/*.test.mjs   # offline state, broker, binding, recovery, lookup and teardown tests
aws cloudformation validate-template --region us-east-2 \
  --template-body file://infra/staging/private-editor/stack.yaml
node infra/staging/private-editor/verify.mjs --origin <origin> --expect-commit <sha> --receipt <path>
```

## Scoped limits

- **Out-of-bounds range on an armed grant.** The broker validates a range's shape (non-negative start, end after start, at most 4 MiB, visible path), but not its bounds against the object's size, before it reserves an armed first grant's single data range. A range whose start lies beyond the object therefore takes the reservation, then fails with 416 from S3. The same execution's next data range then waits for expiry and must renew.
  - This affects only the test-only armed renewal mode and the caller's own execution. It exposes no data and grants no access.
  - The #175 editor derives its ranges from object sizes and does not issue such ranges.
  - Checking the bounds against the broker's baked inventory before reserving would close it. That needs a broker change and redeploy, which was out of scope while a browser run was in progress.

## Cost

Everything is serverless and idle-priced: about 45 KB in S3, DynamoDB on demand with TTL, two Vercel functions within the Pro plan's included usage, and IAM at no cost. No plan was upgraded and no paid add-on is used.

## Teardown

`teardown.mjs` is a dry run unless `--execute`. It is tied to one identity:

- the pinned project
- the exact bound deployment, from the provider-verified binding
- the stack's immutable ID (ARN)
- the stack's bucket

Before any destructive step, that identity and the step list are saved in the retained `journal.json`. Each step is then marked started and done.

Observations distinguish **confirmed absence** from **unknown state**. Only these service answers count as absence:

- Vercel `(404)`
- CloudFormation `Stack with id … does not exist`, or a stack read by ID in `DELETE_COMPLETE`
- S3 `NoSuchBucket`
- IAM `NoSuchEntity`

Anything else halts the run before a plan is built or a step is marked: a timeout, `AccessDenied`, an expired token, throttling, a network error or malformed output. A step is marked done only after a fresh confirming read in the same operation. An effect that cannot be confirmed leaves the step `started` for the next attempt. Credentials are unlinked only after every earlier step is confirmed done. An interrupted teardown resumes from the journal. On resume, whatever still exists must match the recorded identity: same project and bound deployment, same stack ID, name and bucket, and only pinned fixture objects left. Any mismatch refuses.

- **Vercel project:** only this tool's deployments, including the bound one; no aliases or custom domains. The project's own default `axon-private-editor-staging.vercel.app` domain goes with it.
- **Fixture objects:** only keys of the pinned fixture with matching size and ETag. The first run requires the complete fixture.
- **Stack:** deleted by stack ID. The template must retain the OIDC provider.
- **OIDC provider:** the team-scoped `oidc.vercel.com/daxis-tech` provider is **retained** by default. It is deleted only with `--delete-oidc-provider` and only when no other IAM role trusts it.
- **Operator directory:** never removed or traversed recursively. It must be an owner-only directory holding this tool's `operator.json`. The plan lists the recognized credential files it will unlink: `operator.json`, `session.json`, `deployment-cookies.json`, `binding.json` and `tools.json`, and only regular files, never symlinks. `journal.json`, `verification.json` and `evidence/` are retained. Unknown files and directories are preserved and listed.

```sh
node infra/staging/private-editor/teardown.mjs --stack axon-private-editor-stg-<stamp>            # plan
node infra/staging/private-editor/teardown.mjs --stack axon-private-editor-stg-<stamp> --execute  # after the trial
```

Any refusal blocks the whole teardown. Resources are retained for the live trial.
