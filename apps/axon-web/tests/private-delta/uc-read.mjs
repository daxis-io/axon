import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { existsSync, readFileSync, realpathSync } from 'node:fs';

export function hash(value) {
  assert(typeof value === 'string' && value.length);
  return createHash('sha256').update(value).digest('hex');
}

// Run these projections at the observer. Raw UC bodies, tokens and S3 keys stay there.
export function projectTable({ method, path, status, body: table }) {
  assert(status === 200 && table.data_source_format === 'DELTA');
  const parts = [table.catalog_name, table.schema_name, table.name];
  assert(parts.every((s) => typeof s === 'string' && s.length));
  const name = parts.join('.');
  assert(method === 'GET' && path === '/api/2.1/unity-catalog/tables/' + name);
  assert(table.full_name == null || table.full_name === name);
  return {
    name: hash(name),
    id: hash(table.table_id),
    root: hash(table.storage_location),
  };
}

const vendEndpoints = ['2.0', '2.1'].map(
  (version) => '/api/' + version + '/unity-catalog/temporary-table-credentials',
);
export function projectVend({ method, path, status, request, body }) {
  assert(method === 'POST' && vendEndpoints.includes(path));
  assert.equal(request.operation, 'READ');
  const record = { id: hash(request.table_id), operation: request.operation, status, path };
  if (status === 403) {
    assert(
      body.error_code === 'PERMISSION_DENIED' &&
        !body.aws_temp_credentials &&
        !body.azure_user_delegation_sas &&
        !body.gcp_oauth_token &&
        !body.azure_aad &&
        !body.r2_temp_credentials,
    );
    return { ...record, code: body.error_code };
  }
  const aws = body.aws_temp_credentials;
  assert(
    status === 200 &&
      typeof aws?.secret_access_key === 'string' &&
      aws.secret_access_key &&
      typeof aws.session_token === 'string' &&
      aws.session_token &&
      Number.isSafeInteger(body.expiration_time),
  );
  return {
    ...record,
    accessKey: hash(aws.access_key_id),
    root: hash(body.url),
    expires: body.expiration_time,
  };
}

export function projectGetObject(event) {
  assert(
    event.eventSource === 's3.amazonaws.com' &&
      event.eventName === 'GetObject' &&
      !event.errorCode &&
      !event.errorMessage,
  );
  const { bucketName, key } = event.requestParameters;
  assert(typeof bucketName === 'string' && bucketName && typeof key === 'string' && key);
  return {
    object: hash('s3://' + bucketName + '/' + key),
    request: hash(event.requestID),
    accessKey: hash(event.userIdentity.accessKeyId),
    at: Date.parse(event.eventTime),
  };
}

export function browserRead(fullName, requestId, plan, ranges) {
  assert(
    plan.fullName === fullName &&
      plan.plan_type === 'brokered_delta' &&
      plan.policyAuthority.authority === 'unity_catalog' &&
      plan.policyAuthority.directExternalEngineRead === 'confirmed',
  );
  assert(typeof plan.grantId === 'string' && plan.grantId && /^s3:\/\//.test(plan.tableRoot));
  return {
    name: hash(fullName),
    id: hash(plan.tableId),
    root: hash(plan.tableRoot),
    execution: hash(requestId),
    ranges: ranges
      .filter(
        (r) =>
          r.requestId === requestId &&
          r.grantId === plan.grantId &&
          r.s3RequestId &&
          r.path?.endsWith('.parquet') &&
          !r.path.startsWith('_delta_log/'),
      )
      .map((r) => ({
        request: hash(r.s3RequestId),
        object: hash(plan.tableRoot.replace(/\/$/, '') + '/' + r.path),
      })),
  };
}

const digest = (s) => typeof s === 'string' && /^[0-9a-f]{64}$/.test(s);
export function verifyUcRead(run, evidence) {
  assert(run.mode === 'hosted-uc-read' && run.status === 'incomplete' && run.version === 7);
  assert(['chromium', 'firefox', 'webkit'].includes(run.browser));
  assert(
    [
      run.origin,
      run.authority,
      run.reader,
      run.denied,
      run.execution,
      run.name,
      run.id,
      run.root,
      run.ipcSha256,
    ].every(digest),
  );
  assert(
    run.reader !== run.denied &&
      evidence.source === 'live-uc-s3' &&
      evidence.authority === run.authority &&
      evidence.origin === run.origin,
  );
  const { table, issue, noGrant, storage } = evidence;
  assert(
    table.principal === run.reader &&
      issue.principal === run.reader &&
      noGrant.principal === run.denied,
  );
  assert(table.id === run.id && table.name === run.name && table.root === run.root);
  assert(
    vendEndpoints.includes(issue.path) &&
      issue.path === noGrant.path &&
      issue.id === run.id &&
      issue.root === run.root &&
      issue.operation === 'READ' &&
      issue.status === 200,
  );
  assert(
    noGrant.id === run.id &&
      noGrant.operation === 'READ' &&
      noGrant.status === 403 &&
      noGrant.code === 'PERMISSION_DENIED' &&
      !('accessKey' in noGrant) &&
      !('expires' in noGrant),
  );
  assert(
    [
      run.trialStart,
      run.start,
      run.end,
      run.trialEnd,
      table.at,
      issue.at,
      issue.expires,
      noGrant.at,
      storage.at,
    ].every(Number.isSafeInteger),
  );
  assert(
    run.trialStart <= table.at &&
      table.at <= issue.at &&
      run.trialStart <= run.start &&
      run.start <= issue.at &&
      issue.at <= run.end &&
      run.end <= run.trialEnd &&
      run.trialStart <= noGrant.at &&
      noGrant.at <= run.trialEnd &&
      issue.expires > issue.at &&
      issue.expires > storage.at,
  );
  // CloudTrail eventTime has second precision. The S3 request ID supplies the exact join.
  assert(Math.floor(issue.at / 1000) <= Math.floor(storage.at / 1000) && storage.at <= run.end);
  assert(digest(storage.accessKey) && issue.accessKey === storage.accessKey);
  assert(
    digest(storage.request) &&
      digest(storage.object) &&
      run.ranges.some((r) => r.request === storage.request && r.object === storage.object),
  );
  return {
    status: 'verified',
    scope:
      'At least one S3 GetObject matched the UC-issued access key ID and a browser data range by object and broker-forwarded S3 request ID.',
    sessionToPrincipal: 'operator-attested',
    originEnvironment: 'operator-attested',
    denial:
      'UC returned 403 PERMISSION_DENIED to the no-grant principal’s direct READ credential request.',
    version: 7,
    browser: run.browser,
    execution: run.execution,
    ipcSha256: run.ipcSha256,
  };
}

// On older Node, argv[1] is the script path for a file launch but a user argument under --eval.
const entry = process.argv[1];
if (
  import.meta.main ??
  (entry &&
    !process.execArgv.some((arg) => /^(?:-[ep]+$|--(?:eval|print)(?:=|$))/.test(arg)) &&
    (entry === import.meta.filename ||
      (existsSync(entry) && realpathSync(entry) === import.meta.filename)))
) {
  try {
    const [runPath, evidencePath] = process.argv.slice(2);
    const evidence = readFileSync(evidencePath);
    assert.equal(
      createHash('sha256').update(evidence).digest('hex'),
      process.env.AXON_UC_EVIDENCE_SHA256,
    );
    const runBytes = readFileSync(runPath);
    const runSha256 = createHash('sha256').update(runBytes).digest('hex');
    assert.equal(runSha256, process.env.AXON_UC_RUN_SHA256);
    const result = verifyUcRead(JSON.parse(runBytes), JSON.parse(evidence));
    console.log(
      JSON.stringify({ ...result, runSha256, evidenceSha256: process.env.AXON_UC_EVIDENCE_SHA256 }),
    );
  } catch {
    console.error('UC read incomplete: missing, untrusted or unmatched trial evidence');
    process.exitCode = 1;
  }
}
