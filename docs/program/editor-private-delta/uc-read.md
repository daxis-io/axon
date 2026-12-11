# Verify one Unity Catalog read on staging

For one snapshot-v7 editor Run, this opt-in gate verifies that **at least one S3 GetObject** used the access key ID returned by UC. It joins that event's object and request ID to a browser data range using the broker-forwarded S3 response header. The browser checks the served build, anonymous broker denial, grid, physical plan, Arrow IPC and v6 reconnect. Coverage of other object reads and snapshots remains unverified. A browser pass leaves provider evidence incomplete. The ordinary hosted check and the staging test-broker trial have separate receipts. Delta Sharing remains unqualified.

## Capture the browser Run

Use the pinned build, fixture, session files, Node 25 and existing staging origin described in the [hosted runner instructions](README.md#run-against-a-signed-in-staging-origin). Use a synthetic fixture and dedicated staging identities. The operator attests the project-session-to-UC-principal pin using the identity owner's mapping. The operator also attests that the origin belongs to staging. Matching origin digests establish agreement about the URL. Classifying a deployment as staging or production depends on that attestation. Fix the authority identifier (the exact staging endpoint and metastore), positive UC subject and a distinct active no-grant subject. Both users must be authenticated with the same parent/external-access prerequisites. For Databricks this includes an already external-access-enabled metastore and EXTERNAL USE SCHEMA. Have the authority owner confirm that the control lacks effective table read access, including inherited access and ownership. Reserve these identities and table for the trial.

The staging broker must pass the upstream S3 GetObject response header `x-amz-request-id` through on the corresponding successful data range. Confirm this behavior on the existing target. A broker-generated ID, a CDN ID, or an unrelated storage request cannot establish this link. The independent observer needs existing access to the actual UC exchanges and the matching storage data event. If any of these inputs are unavailable, record the gate as incomplete. This procedure requires no new deployment, logging subscription or entitlement change.

Use SHA-256 of the exact UTF-8 identifiers agreed with the identity owner, without a trailing newline. Keep the subject IDs and scope mapping private. Arm the observer before the browser starts. From `apps/axon-web` run one browser at a time.

```sh
env -u AXON_PRIVATE_CONTROL \
  PLAYWRIGHT_BASE_URL="$STAGING_ORIGIN" AXON_PRIVATE_TABLE="$FIXTURE_TABLE" \
  AXON_PRIVATE_SESSION_FILE="$PROJECT_SESSION_FILE" AXON_DEPLOYMENT_COOKIE_FILE="$OUTER_COOKIE_FILE" \
  AXON_UC_AUTHORITY_SHA256="$AUTHORITY_PIN" AXON_UC_READER_SHA256="$READER_PIN" \
  AXON_UC_DENIED_SHA256="$NO_GRANT_PIN" AXON_RECEIPTS="$PRIVATE_OUTPUT_DIR" \
  node tests/private-delta/hosted.mjs --uc-read chromium
```

Exit 2 means the runner produced a pending capture. Exit 1 means a browser or configuration check failed. For the v7 Run the runner observes the worker's request ID, its actual same-origin plan response, and HTTP 206 responses for data Parquet objects under that grant. It retains only digests of names, IDs, paths and IPC. A loopback capture is ineligible. The trusted browser runner owner records the capture's SHA-256 for the verifier.

## Collect independent observations

Use an existing authority-owner-controlled observation point, for example an authenticated UC ingress with in-memory access to request/response pairs and the resolved UC security context. Restrict it to the agreed authority, two subjects, table, endpoints and trial interval. Extract each principal from the authenticated context. Take UTC response times in epoch milliseconds from the observer's synchronized clock. Obtain the positive observations from the actual staging reader traffic. Require a temporary session attributable to that reader and table. Shared static test credentials or ambiguous reuse across principals cannot supply this observation. During the same trial, send the same valid credential request directly to UC as the no-grant identity for the known table ID. This exercises denial at the authority. Browser and broker behavior for that identity are outside the control. An expired session, anonymous request, broker renewal refusal or unrelated HTTP 403 leaves this control incomplete.

| Exchange | Required evidence |
| --- | --- |
| GetTable | Successful Delta metadata response for the reader during Connect or Run. Compare the three name components, table UUID and storage location with the browser plan. |
| GenerateTemporaryTableCredential | During the v7 Run, the reader requests `{table_id, operation: "READ"}`. Require HTTP 200, scoped URL, usable expiry and all three AWS temporary credential fields. The observer projects the access key ID to a digest in memory. |
| No-grant control | Authenticated no-grant subject requests the same `READ` for the same table and receives HTTP 403 with `error_code: "PERMISSION_DENIED"` and no credentials. |
| Storage use | Independently retrieve the successful S3 `GetObject` data event from the fixture bucket's existing CloudTrail records. Match its service request ID and exact bucket/key to a browser data range, and its signing access key ID to the UC-issued credential. Use the event timestamp, allowing for second precision. |

UC 0.7.0 uses `/api/2.1/unity-catalog/tables/{full_name}` and `/api/2.1/unity-catalog/temporary-table-credentials`. Databricks documents the same table lookup and a **2.0** temporary-table-credentials endpoint. The credential request supplies the table ID and operation. The response supplies `url`, `expiration_time` and the credential variant. Principal, observation time and execution correlation come from the separately identified sources above. This procedure assumes no UC audit event name, response principal, or propagation of `x-daxis-request-id` through UC. A managed workspace offering only audit metadata without the issuance-to-storage link remains incomplete. [UC 0.7.0 API](https://github.com/unitycatalog/unitycatalog/blob/2b17f3b5a1d06c0adbf22f4c11ea888c01a36415/api/all.yaml) · [Databricks GetTable](https://docs.databricks.com/api/uc-tables/v1/get-table) · [Databricks credential vending](https://docs.databricks.com/api/uc-credentials/v1/generate-temporary-table-credential) · [CloudTrail event fields](https://docs.aws.amazon.com/awscloudtrail/latest/userguide/cloudtrail-event-reference-record-contents.html)

Use the following envelope at the observer, with the projection functions exported by `tests/private-delta/uc-read.mjs`. Each UC exchange carries the observed HTTP method, URL pathname, status, response body and (for POST) request body. Only their projections leave the observer. Never persist the raw credential bodies, headers, error messages, tenant rows or storage keys. The source label is an operator attestation reserved for independently obtained live UC and storage observations.

```js
const evidence = {
  source: 'live-uc-s3',
  origin: hash(stagingOrigin),
  authority: hash(observedAuthority),
  table: { ...projectTable(get), principal: hash(get.subject), at: get.timeMs },
  issue: { ...projectVend(vend), principal: hash(vend.subject), at: vend.timeMs },
  noGrant: { ...projectVend(deny), principal: hash(deny.subject), at: deny.timeMs },
  storage: projectGetObject(cloudTrailDataEvent),
};
```

The authority/storage observer delivers the exact evidence-file SHA-256 over an authenticated channel independent of the application and broker. Verify the runner pin through its own trusted handoff. Computing a hash of an untrusted file cannot establish its provenance. Delayed delivery of the storage export is fine. The verifier compares event times to the recorded execution window.

```sh
AXON_UC_RUN_SHA256="$TRUSTED_RUNNER_DIGEST" AXON_UC_EVIDENCE_SHA256="$TRUSTED_OBSERVER_DIGEST" \
  node tests/private-delta/uc-read.mjs "$PENDING_BROWSER_JSON" "$PROJECTED_OBSERVER_JSON"
```

Accept a successful command only after parsing its JSON output, checking `status === "verified"` and matching both output digests to their trusted pins. Missing records, mismatched identity, stale issuance, absent storage linkage or an invalid control exit 1 with `UC read incomplete`.

## Reproduce the offline CLI checks

From `apps/axon-web`, set the three variables below to the absolute paths of the corresponding Node executables. These subprocess tests use synthetic files and pins and require no credentials or services.

```sh
for node_bin in "$NODE_20_19_4" "$NODE_22_17_0" "$NODE_25_4_0"; do
  "$node_bin" --version && \
    "$node_bin" --test --test-name-pattern='offline' tests/private-delta/uc-read.test.mjs || exit 1
done
```

The checks parse the verified fixture result, exercise missing and unreadable inputs, both wrong pins and a correctly pinned plan label alone, and check that importing the module leaves stdout, stderr and the exit status untouched.

## Local verification

The isolated trial used Maven `io.unitycatalog:unitycatalog-server:0.7.0` (JAR SHA-256 `f5298f93be1efabf0e1a1144140ac82c996a20dd4cacd31fa62361328fe2f6bf`), Java 17, a disposable H2 metastore and UC native authorization. Two local users had USE CATALOG and USE SCHEMA. Only the reader had SELECT on the external Delta table. The server used its STS generator against a loopback AssumeRole stub. UC returned GetTable 200 with separate catalog/schema/name and no `full_name`, a READ 200 with an expiring AWS credential, and a genuine same-table READ 403/PERMISSION_DENIED for the second user. STS was simulated. The local trial had no live S3 data event, hosted UC browser access or Databricks entitlement result.

To repeat the response check with an isolated, configured UC 0.7.0 server, supply its loopback API port and the two short-lived local token files. Without the port the provider case is skipped. The other cases use synthetic fixtures.

```sh
cd apps/axon-web
AXON_LOCAL_UC_PORT="$LOCAL_PORT" AXON_PRIVATE_TABLE="$LOCAL_FIXTURE_TABLE" \
  AXON_LOCAL_UC_READER_FILE="$LOCAL_READER_FILE" AXON_LOCAL_UC_DENIED_FILE="$LOCAL_DENIED_FILE" \
  node --test tests/private-delta/{hosted-authority,uc-read}.test.mjs
UV_OFFLINE=1 node tests/private-delta/hosted-validation.mjs chromium
```
