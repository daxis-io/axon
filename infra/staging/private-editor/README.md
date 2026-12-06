# Private editor staging target (#175)

This is a disposable staging target for the opt-in private Delta reader in [#175](https://github.com/daxis-io/axon/pull/175), hosted by the qualification runner in [#178](https://github.com/daxis-io/axon/pull/178). It serves the recorded #175 enabled build unchanged, behind Vercel deployment protection, with a same-origin broker over a private S3 copy of the synthetic #148 fixture. It is not production, it holds no customer data, and it is meant to be torn down after the live test.

## What runs where

| Piece          | Where                                                                                                                                                                | Identity                                                                                                                                                                                          |
| -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Editor         | Vercel project `daxis-tech/axon-private-editor-staging`, **preview** deployments only, Vercel Authentication (standard protection), preview toolbar off              | Clean build `f4b6516a33259a9b1806e24607df16cfaac8fbd6`, 56-file manifest SHA-256 `ddfbc42a360b753f1ca1b08a7ff07074852248226d8f75326a98e2998f5ada1a`, decoded facade `26909a99…`, wire `28ace3d8…` |
| Broker         | Two Node functions in the same deployment (`cle1`). Rewrites send `/v1/catalog/read-access-plan`, `/object-grants/:grant/:action` and `/v1/staging-test/:op` to them | Code in `broker/`, deployed from a clean commit recorded as `stagingCommit`                                                                                                                       |
| Fixture        | S3 bucket `axon-private-editor-stg-<account>-<stamp>` (us-east-2) under `orders/`. Block Public Access on, TLS only, SSE-S3                                          | #148 `8d52f15dfd303e1dec500afc5fd4d3cc29d414e2`: v5 V2 checkpoint and sidecar, v6 removal, v7 restore, fixture-only v8 copy of v6                                                                 |
| Broker state   | DynamoDB `axon-private-editor-stg-<stamp>`, on demand, TTL                                                                                                           | Sessions (stored as SHA-256 of the token), executions, grants, per-session operation records                                                                                                      |
| Storage access | IAM role `axon-private-editor-stg-broker-<stamp>`, assumed with the deployment's Vercel OIDC token                                                                   | Trusts only `owner:daxis-tech:project:axon-private-editor-staging:environment:preview`. It can list `orders/_delta_log/`, get `orders/*` and use the one state table                              |

The AWS resources are one CloudFormation stack (`stack.yaml`) in the Axon development account (`axon-dev` SSO session, us-east-2). They are tagged `Project=Axon`, `Environment=staging`, `Purpose=private-editor-qualification`, `PullRequest=daxis-io/axon/pull/175` and `Teardown=infra/staging/private-editor/README.md`. That account already hosts the public S3 fixture used by the deploy workflow and other Daxis staging stacks. It is also the organization's management account. A dedicated member account would be better for anything long-lived.

The project has no environment variables, no custom domain and no production deployment. Its only secrets live in an owner-only directory outside the repository (default `~/.config/axon/private-editor-staging/`, mode 0700, files 0600):

| File                      | Contents                                                                                                        | Used by                                               |
| ------------------------- | --------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| `operator.json`           | Origin, the operator key (its SHA-256 is baked into the deployment) and the project's automation-bypass secret  | `operator.mjs`, `control.mjs`, `verify.mjs`           |
| `session.json`            | `{"origin","cookies":[{"name":"private_session","value"}]}`, a table-scope project session, 8 h                 | Runner `AXON_PRIVATE_SESSION_FILE`, and `control.mjs` |
| `deployment-cookies.json` | `{"origin","cookies":[{"name":"_vercel_jwt","value"}]}`, Vercel's protection cookie for this deployment, 7 days | Runner `AXON_DEPLOYMENT_COOKIE_FILE`                  |

Nothing prints these values. `verify.mjs` refuses to write a receipt that contains any of them.

## Runner inputs (#178)

```sh
cd apps/axon-web            # in the #178 checkout, Node 25.4.0
export PLAYWRIGHT_BASE_URL=https://<preview>.vercel.app
export AXON_PRIVATE_TABLE=axon_staging.analytics.orders
export AXON_DEPLOYMENT_COOKIE_FILE=$HOME/.config/axon/private-editor-staging/deployment-cookies.json
export AXON_PRIVATE_SESSION_FILE=$HOME/.config/axon/private-editor-staging/session.json
export AXON_PRIVATE_CONTROL=<this checkout>/infra/staging/private-editor/control.mjs
# Optional; this is the default:
export AXON_STAGING_OPERATOR_DIR=$HOME/.config/axon/private-editor-staging
unset VERCEL_AUTOMATION_BYPASS_SECRET   # not needed; the cookie file carries outer access
node tests/private-delta/hosted.mjs [chromium|firefox|webkit]
```

`control.mjs` implements the #178 control contract:

- **`capabilities`** returns `{"renewal":true}`.
- **`arm`** sets a one-shot control on the runner's own session. The session's next new execution gets an 8 s first grant. Its second data range is held until that grant expires and then returns the typed `grant_expired`. The renewal is then approved (generation 2, 60 s grant, exact retry) or denied with `403 blocked`. An arm that is not used within 180 s lapses.
- **`collect`** returns that session's broker operations for the given `x-daxis-request-id`s, in order. Each operation carries `requestId`, `snapshotVersion`, `action`, `status`, `generation`, `path`, `start`/`end` and `code`. `collect` also returns the `broker` and `storage` layers. `collect` also clears any unused arm.

The `broker` counts are the bodies the function received and sent. The `storage` counts are the S3 requests the broker made and the bodies it received. Both are attributed by session and execution. Fixture setup, probes, control calls and other sessions are excluded. `cdn` is omitted because Vercel CDN logs are not available on this plan without a paid drain.

Operations contain no grant IDs, cookies or row data. Paths are the synthetic fixture keys.

### The one incompatibility: policy authority

#178 requires a hosted plan to report `policyAuthority.authority` as `unity_catalog` or `delta_sharing`. This broker is neither. It is a first-party test broker that enforces a fixed fixture allowlist and snapshot or table scope over a private bucket. The only honest value in the editor's enum (`unity_catalog | delta_sharing | mock_broker`) is `mock_broker`, and that is what staging returns.

Unmodified, #178 therefore verifies the served build, anonymous broker denial and the session file. It then stops at `authenticated broker authority`. Making that check pass would require either a real Unity Catalog or Delta Sharing authority behind the broker, or a runner decision to accept `mock_broker` for an explicitly declared staging target and record it as such.

## Trust: this trial versus production

| Concern          | This staging target                                                                                                                                           | What production needs                                                                                  |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Outer access     | Vercel Authentication for team members. Automation bypass (`_vercel_jwt` cookie, 7 days) for the runner                                                       | Production domain and auth with no automation bypass                                                   |
| Project identity | Test-only login. Holding the operator key mints a random 256-bit `private_session` cookie (HttpOnly, Secure, SameSite=Strict, 8 h, revocable). No IdP or user | IdP-backed Daxis session tied to a real user and project, with server-side revocation and audit        |
| Policy authority | The broker itself (`mock_broker`): fixture allowlist, snapshot or table scope, grants bound to session, execution, table, version and generation              | Unity Catalog or Delta Sharing entitlements per user and table, and row filter, mask and view handling |
| Renewal control  | Operator-armed, one-shot, scoped to the caller's session                                                                                                      | Policy-driven renewal with no test controls deployed                                                   |
| Storage          | Private S3, role reachable only from this project's preview OIDC subject. Read-only list on the log prefix and read-only get on the table prefix              | Per-tenant roles or credential vending with CloudTrail and S3 access logging                           |
| Telemetry        | Self-reported by the broker (function bodies and its own S3 requests). No CDN layer                                                                           | Independent service logs (CDN, load balancer, S3 server access logs)                                   |
| Data             | Synthetic #148 fixture only                                                                                                                                   | Customer data with retention, encryption and incident controls                                         |

What this target does establish:

- The production-built editor and worker run against a real protected origin, with real CDN delivery of the Brotli facade.
- The private bucket rejects anonymous list and GET.
- The broker rejects callers without a session.
- A real object store serves complete scoped listings with continuation tokens, half-open ranges, ETags and literal `%` keys.
- Expiry, approval and denial happen against wall-clock grants over the network.

## Operator runbook

All commands run from the repository root. They need the AWS CLI on the `axon-dev` SSO profile and the Vercel CLI signed in with access to `daxis-tech`. Each command passes `--scope daxis-tech` explicitly and never changes the CLI's default team.

```sh
# 1. Secrets (owner-only, outside the repository)
node infra/staging/private-editor/operator.mjs init

# 2. AWS (us-east-2): stack, then the fixture
STAMP=$(date -u +%Y%m%dt%H%Mz)
aws cloudformation create-stack --region us-east-2 --stack-name axon-private-editor-stg-$STAMP \
  --template-body file://infra/staging/private-editor/stack.yaml --capabilities CAPABILITY_NAMED_IAM \
  --parameters ParameterKey=Stamp,ParameterValue=$STAMP \
  --tags Key=Project,Value=Axon Key=Environment,Value=staging \
    Key=Purpose,Value=private-editor-qualification Key=Owner,Value=ethan-urbanski \
    Key=PullRequest,Value=daxis-io/axon/pull/175 Key=Teardown,Value=infra/staging/private-editor/README.md
aws cloudformation wait stack-create-complete --region us-east-2 --stack-name axon-private-editor-stg-$STAMP
node infra/staging/private-editor/seed.mjs axon-private-editor-stg-<account>-$STAMP

# 3. Vercel project (once): create it, set Node 24.x and disable preview feedback
#    (the toolbar would inject a script into HTML), then register the runner's bypass
vercel project add axon-private-editor-staging --scope daxis-tech
printf '{"nodeVersion":"24.x","enablePreviewFeedback":false}' > /tmp/p.json
vercel api /v9/projects/axon-private-editor-staging -X PATCH --input /tmp/p.json --scope daxis-tech
node infra/staging/private-editor/operator.mjs register-bypass

# 4. Deploy the verified #175 dist (any checkout whose dist matches the manifest)
node infra/staging/private-editor/deploy.mjs --stack axon-private-editor-stg-$STAMP \
  --dist <checkout>/apps/axon-web/dist --out <empty scratch dir>
node infra/staging/private-editor/operator.mjs set-origin --origin <printed origin>

# 5. Verify, then mint the runner's files
node infra/staging/private-editor/verify.mjs --stack axon-private-editor-stg-$STAMP --receipt <path>
node infra/staging/private-editor/operator.mjs login --scope table
```

`deploy.mjs` checks the project before deploying: protection on, team OIDC, preview feedback off, Node 24.x, no environment variables. It also requires a clean `infra/staging/private-editor` tree. It verifies the dist against the archived #175 manifest both before and after `vercel build`, deploys with `--target=preview` and confirms the target.

While a project has no production deployment, Vercel promotes a CLI deployment to production even with `--target=preview`. Such a deployment is inert here, because its OIDC subject is not trusted, and protected. The script deploys again and removes it. The project ends up with only previews and no aliases.

Re-mint `session.json` with `operator.mjs login` whenever it expires. Revoke a session through `POST /v1/staging-test/control {"action":"revoke"}`.

Unit tests run without network or AWS and load #178's pinned evidence contract from Git:

```sh
node --test infra/staging/private-editor/test/broker.test.mjs
```

## Cost

Everything is serverless and idle-priced:

- S3 storage of about 45 KB.
- DynamoDB on demand with TTL.
- Two Vercel functions within the Pro plan's included usage.
- IAM and the OIDC provider have no charge.

No plan was upgraded and no paid add-on is used.

## Teardown

Run this after the live test, in this order:

```sh
vercel project rm axon-private-editor-staging --scope daxis-tech   # deployments, bypass, functions
aws s3 rm --region us-east-2 s3://axon-private-editor-stg-<account>-<stamp> --recursive
aws cloudformation delete-stack --region us-east-2 --stack-name axon-private-editor-stg-<stamp>
aws cloudformation wait stack-delete-complete --region us-east-2 --stack-name axon-private-editor-stg-<stamp>
rm -rf ~/.config/axon/private-editor-staging
```

Deleting the stack removes the bucket, table, broker role and the account's `oidc.vercel.com/daxis-tech` OIDC provider. The stack created that provider, and nothing else uses it. Deleting the project invalidates the bypass secret, the `_vercel_jwt` cookies and every session, because no deployment remains to accept them.
