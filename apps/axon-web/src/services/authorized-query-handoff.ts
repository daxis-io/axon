import { equals } from '@bufbuild/protobuf';
import { timestampMs } from '@bufbuild/protobuf/wkt';
import { Type, tableFromIPC } from '@uwdata/flechette';
import {
  CanonicalResourceRefSchema,
  ResourceKind,
  type CanonicalResourceRef,
} from '../generated/contracts/protobuf/axon/common/v1/common_pb.ts';
import {
  ReadResolutionReason,
  type ReadResolution,
} from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import {
  ExecutionTarget,
  type ExecuteRequest,
} from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import type { TableNode } from '../generated/contracts/protobuf/axon/catalog/v1/catalog_pb.ts';
import {
  BrowserReadResolutionFailure,
  type DataAccessResolver,
} from './browser-read-resolution.ts';
import { defaultQueryPage, queryPageFromRequest } from './query-pagination.ts';
import type { QueryRunOutcome } from './types.ts';

const PATH = '/private/v1/authorized-count';
const SQL = 'SELECT COUNT(*) AS row_count FROM axon_table';
const IPC = 'application/vnd.apache.arrow.stream';
const MAX_IPC_BYTES = 4096;
const SHA256 = /^[0-9a-f]{64}$/;

// The host returns this continuation with the original read decision. Only the receiving
// authority can authenticate it. It is memory-only and is never put in ExecuteRequest.
type AuthorizedReadGrant = Readonly<{
  bearer: string;
  resource: CanonicalResourceRef;
  enforcementOwner: string;
  scopeId: string;
  policyDecisionId: string;
  executionId: string;
  tableUri: string;
  snapshotVersion: number;
  activeSnapshotSha256: string;
  manifestSha256: string;
}>;

export type AuthorizedHandoffPolicy = Readonly<{
  enforcementOwner: string;
  // Configure the recipient separately from the resolver. Browser deployments use a same-origin proxy.
  endpoint: string;
  resolve(
    ...args: Parameters<DataAccessResolver['resolve']>
  ): Promise<{ resolution: ReadResolution; grant?: AuthorizedReadGrant }>;
}>;

type Binding = Readonly<{
  execution_id: string;
  enforcement_owner: string;
  scope_id: string;
  policy_decision_id: string;
  resource: {
    connection_id: string;
    provider_namespace: string;
    provider_object_id: string;
  };
  table_uri: string;
  delta_version: number;
  active_snapshot_sha256: string;
  manifest_sha256: string;
}>;

export type AuthorizedExecuteInput = Readonly<{
  table: TableNode;
  request: ExecuteRequest;
  handoff: Readonly<{ endpoint: string; bearer: string; binding: Binding }>;
}>;

export function selectAuthorizedHandoff(
  policy: AuthorizedHandoffPolicy,
  decision: Extract<ReadResolution['outcome'], { case: 'remoteRequired' }>['value'],
  grant: AuthorizedReadGrant | undefined,
  table: TableNode,
  executionId: string,
  requestedVersion: number | undefined,
): AuthorizedExecuteInput['handoff'] {
  let endpoint: URL;
  try {
    endpoint = new URL(policy.endpoint, globalThis.location?.href);
    const isLocal = endpoint.protocol === 'http:' && endpoint.hostname === '127.0.0.1';
    if (
      endpoint.pathname !== PATH ||
      endpoint.username ||
      endpoint.password ||
      endpoint.search ||
      endpoint.hash ||
      (endpoint.protocol !== 'https:' && !isLocal) ||
      (globalThis.location && endpoint.origin !== globalThis.location.origin)
    ) {
      throw new Error('unconfigured recipient');
    }
  } catch {
    throw new BrowserReadResolutionFailure(
      'Authorized query route is unavailable.',
      'route_unavailable',
    );
  }

  const resource = table.resource;
  if (
    !grant ||
    (decision.reason !== ReadResolutionReason.POLICY_ENFORCEMENT_REQUIRED &&
      decision.reason !== ReadResolutionReason.BROWSER_UNSUPPORTED) ||
    !decision.enforcementOwner ||
    decision.enforcementOwner !== policy.enforcementOwner ||
    grant.enforcementOwner !== decision.enforcementOwner ||
    grant.executionId !== executionId ||
    resource?.kind !== ResourceKind.TABLE ||
    !resource.connectionId ||
    !resource.providerNamespace ||
    resource.identity.case !== 'providerObjectId' ||
    !resource.identity.value ||
    !decision.resource ||
    !equals(CanonicalResourceRefSchema, resource, decision.resource) ||
    !equals(CanonicalResourceRefSchema, resource, grant.resource) ||
    !grant.scopeId ||
    !grant.policyDecisionId ||
    !grant.tableUri ||
    !SHA256.test(grant.bearer)
  ) {
    throw new BrowserReadResolutionFailure(
      'Read decision did not authorize this recipient and scope.',
      'access_denied',
    );
  }
  if (
    !Number.isSafeInteger(grant.snapshotVersion) ||
    grant.snapshotVersion < 0 ||
    (requestedVersion !== undefined && requestedVersion !== grant.snapshotVersion) ||
    !SHA256.test(grant.activeSnapshotSha256) ||
    !SHA256.test(grant.manifestSha256)
  ) {
    throw new BrowserReadResolutionFailure(
      'The read decision lacks a matching pinned snapshot.',
      'snapshot_mismatch',
    );
  }
  return {
    endpoint: endpoint.href,
    bearer: grant.bearer,
    binding: {
      execution_id: executionId,
      enforcement_owner: grant.enforcementOwner,
      scope_id: grant.scopeId,
      policy_decision_id: grant.policyDecisionId,
      resource: {
        connection_id: resource.connectionId,
        provider_namespace: resource.providerNamespace,
        provider_object_id: resource.identity.value,
      },
      table_uri: grant.tableUri,
      delta_version: grant.snapshotVersion,
      active_snapshot_sha256: grant.activeSnapshotSha256,
      manifest_sha256: grant.manifestSha256,
    },
  };
}

const refusalMessages = {
  access_denied: 'The recipient refused the authorized read.',
  scope_mismatch: 'The recipient could not verify the authorized scope.',
  snapshot_mismatch: 'The recipient could not verify the pinned Delta snapshot.',
  deadline_exceeded: 'Execution deadline exceeded.',
  read_limit_exceeded: 'The handoff read budget was exhausted.',
  output_limit_exceeded: 'The handoff output budget was exhausted.',
  unsupported_shape: 'The recipient cannot execute this query shape.',
  execution_used: 'The authorized execution has already been used.',
  execution_failed: 'The recipient could not execute the authorized query.',
  route_unavailable: 'Authorized query route is unavailable.',
  cancelled: 'Query cancelled.',
} as const;

class ResponseLimitExceeded extends Error {}

async function boundedBody(response: Response, max: number): Promise<Uint8Array<ArrayBuffer>> {
  const reader = response.body?.getReader();
  if (!reader) throw new Error('missing response body');
  const bytes = new Uint8Array(max);
  let length = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return bytes.subarray(0, length);
      if (value.length > max - length)
        throw new ResponseLimitExceeded('response exceeded the admitted budget');
      bytes.set(value, length);
      length += value.length;
    }
  } finally {
    void reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export async function runAuthorizedCount(
  { request, handoff, table: selectedTable }: AuthorizedExecuteInput,
  signal: AbortSignal,
  deadlineSignal?: AbortSignal,
): Promise<QueryRunOutcome> {
  const start = performance.now();
  const elapsed = () => Math.round(performance.now() - start);
  const fail = (code: keyof typeof refusalMessages): QueryRunOutcome => ({
    status: 'error',
    code,
    message: refusalMessages[code],
    target: 'native',
    elapsed_ms: elapsed(),
  });
  const deadline = request.deadline ? Math.floor(timestampMs(request.deadline)) : 0;
  const remaining = deadline - Date.now();
  if (signal.aborted) return fail('cancelled');
  if (remaining <= 0 || deadlineSignal?.aborted) return fail('deadline_exceeded');
  const query = request.query;
  const page = query?.options?.resultPage;
  if (
    selectedTable.name !== 'axon_table' ||
    query?.sql.trim() !== SQL ||
    query.parameters.length ||
    query.preferredTarget !== ExecutionTarget.NATIVE ||
    query.options?.includeExplain ||
    (page && ((page.offset ?? 0n) !== 0n || (page.limit ?? 0n) < 1n))
  ) {
    return fail('unsupported_shape');
  }
  const caps = query.options?.runtimeLimits;
  if (caps?.maxScanOverfetchBytes !== undefined) return fail('unsupported_shape');
  let size: number;
  try {
    ({ size } = page ? queryPageFromRequest(query) : defaultQueryPage());
  } catch {
    return fail('unsupported_shape');
  }
  if (caps?.maxResultRows === 0n || caps?.maxArrowIpcBytes === 0n)
    return fail('output_limit_exceeded');
  if (caps?.maxScanBytes === 0n) return fail('read_limit_exceeded');
  const maxIpc = Math.min(MAX_IPC_BYTES, Number(caps?.maxArrowIpcBytes ?? MAX_IPC_BYTES));
  const cap = (value: bigint | undefined) =>
    value === undefined
      ? undefined
      : Number(value > BigInt(Number.MAX_SAFE_INTEGER) ? BigInt(Number.MAX_SAFE_INTEGER) : value);

  const expiry = AbortSignal.timeout(Math.min(remaining, 0x7fffffff));
  const abort = AbortSignal.any(
    deadlineSignal ? [signal, deadlineSignal, expiry] : [signal, expiry],
  );
  const { binding } = handoff;
  let response: Response | undefined;
  try {
    response = await fetch(handoff.endpoint, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + handoff.bearer },
      body: JSON.stringify({
        binding,
        deadline_at_ms: deadline,
        sql: query.sql,
        max_result_rows: cap(caps?.maxResultRows),
        max_arrow_ipc_bytes: cap(caps?.maxArrowIpcBytes),
        max_preview_string_bytes: cap(caps?.maxPreviewStringBytes),
        max_scan_bytes: cap(caps?.maxScanBytes),
      }),
      credentials: 'omit',
      redirect: 'error',
      cache: 'no-store',
      referrerPolicy: 'no-referrer',
      signal: abort,
    });
    if (response.status === 404 || response.status === 405) {
      void response.body?.cancel().catch(() => {});
      return fail('route_unavailable');
    }
    if (!response.ok) {
      const body: { error?: unknown } = JSON.parse(
        new TextDecoder().decode(await boundedBody(response, 512)),
      );
      return typeof body.error === 'string' && Object.hasOwn(refusalMessages, body.error)
        ? fail(body.error as keyof typeof refusalMessages)
        : fail('execution_failed');
    }
    if (
      response.headers.get('x-axon-execution-id') !== binding.execution_id ||
      response.headers.get('x-axon-snapshot-manifest') !== binding.manifest_sha256 ||
      response.headers.get('x-axon-snapshot-version') !== String(binding.delta_version)
    ) {
      void response.body?.cancel().catch(() => {});
      return fail('snapshot_mismatch');
    }
    if (response.headers.get('content-type') !== IPC) {
      void response.body?.cancel().catch(() => {});
      return fail('execution_failed');
    }
    const bytesFetched = Number(response.headers.get('x-axon-scan-bytes') ?? NaN);
    const files = Number(response.headers.get('x-axon-snapshot-files') ?? NaN);
    if (
      !Number.isSafeInteger(bytesFetched) ||
      bytesFetched < 0 ||
      !Number.isSafeInteger(files) ||
      files < 0
    ) {
      void response.body?.cancel().catch(() => {});
      return fail('execution_failed');
    }
    if (caps?.maxScanBytes !== undefined && BigInt(bytesFetched) > caps.maxScanBytes) {
      void response.body?.cancel().catch(() => {});
      return fail('read_limit_exceeded');
    }
    const bytes = await boundedBody(response, maxIpc);
    const result = tableFromIPC(bytes, { useBigInt: true });
    const fields = result.schema.fields;
    const field = fields[0];
    const count: unknown = result.getChildAt(0)?.at(0);
    if (
      fields.length !== 1 ||
      field.name !== 'row_count' ||
      field.nullable ||
      field.type.typeId !== Type.Int ||
      !field.type.signed ||
      field.type.bitWidth !== 64 ||
      result.numRows !== 1 ||
      typeof count !== 'bigint' ||
      count < 0n
    )
      return fail('execution_failed');
    if (signal.aborted) return fail('cancelled');
    if (abort.aborted || Date.now() >= deadline) return fail('deadline_exceeded');

    const value = count.toString();
    if (
      caps?.maxPreviewStringBytes !== undefined &&
      BigInt(value.length) > caps.maxPreviewStringBytes
    ) {
      return fail('output_limit_exceeded');
    }
    return {
      status: 'done',
      executed_on: 'native',
      capabilities: { capabilities: {} },
      metrics: {
        bytes_fetched: bytesFetched,
        files_touched: files,
        files_skipped: 0,
        duration_ms: elapsed(),
        ...(query.options?.collectMetrics !== false && {
          arrow_ipc_bytes: bytes.length,
          rows_emitted: 1,
        }),
      },
      result: {
        columns: [{ name: 'row_count', type: 'int64' }],
        rows: [[value]],
        row_count: 1,
        truncated: false,
        page: { offset: 0, size, returned_rows: 1, loaded_rows: 1, has_more: false },
      },
      elapsed_ms: elapsed(),
    };
  } catch (error) {
    if (signal.aborted) return fail('cancelled');
    if (abort.aborted || Date.now() >= deadline) return fail('deadline_exceeded');
    if (response?.ok && error instanceof ResponseLimitExceeded)
      return fail('output_limit_exceeded');
    return fail(response ? 'execution_failed' : 'route_unavailable');
  }
}
