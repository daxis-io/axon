import { afterEach, expect, it, vi } from 'vitest';
import { ExecutionTarget } from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import { brokeredCanonicalTable } from '../services/canonical-table-identity.ts';
import { resolveBrowserExecuteInput } from '../services/query.ts';
import { cancelExecutionRequest } from '../services/execution-lifecycle.ts';
import { browserQueryRequest } from '../services/query-pagination.ts';
import type { BrokeredDeltaSource } from '../services/query-source.ts';
import {
  claimActiveEditorExecution,
  editorExecutionController,
  releaseActiveEditorExecution,
} from './execution-ownership.ts';

vi.mock(import('../services/connector-features.ts'), async (importOriginal) => ({
  ...(await importOriginal()),
  CONNECTOR_FEATURES: { bffAuthServiceConnectors: true },
}));
afterEach(() => vi.unstubAllGlobals());

it.each(['abort', 'rejection', 'replay'])(
  'terminates the resolved private worker on %s before Run',
  async (exit) => {
    const source: BrokeredDeltaSource = {
      kind: 'brokered_delta',
      fullName: 'project.analytics.orders',
      tableId: 'orders',
      tableUri: 's3://private/orders',
      storage: 's3://private/orders',
      region: 'brokered',
      catalogName: 'project',
      schemaName: 'analytics',
      tableName: 'orders',
      snapshot: 6,
    };
    const terminate = vi.fn();
    const post = vi.fn();
    vi.stubGlobal(
      'Worker',
      class {
        onmessage?: (event: { data: unknown }) => void;
        terminate = terminate;
        postMessage(command: unknown) {
          post(command);
          queueMicrotask(() =>
            this.onmessage?.({
              data: {
                tableId: source.tableId,
                fullName: source.fullName,
                tableRoot: source.tableUri,
                expiresAtEpochMs: Date.now() + 60_000,
              },
            }),
          );
        }
      },
    );
    const reserved = editorExecutionController.prepare({ timeoutMs: 120_000 });
    if (reserved.kind === 'rejected') throw Error('Failed to prepare private read');
    const { execution } = reserved;
    const lifetime = new AbortController();
    claimActiveEditorExecution(execution.executionId);
    editorExecutionController.attachCancellation(execution.executionId, () => lifetime.abort());
    try {
      const { request } = await resolveBrowserExecuteInput({
        selection: { kind: 'resource', source, ref: brokeredCanonicalTable(source) },
        query: browserQueryRequest({
          sql: 'SELECT id FROM orders',
          preferredTarget:
            exit === 'rejection' ? ExecutionTarget.NATIVE : ExecutionTarget.BROWSER_WASM,
        }),
        snapshotVersion: 6,
        execution,
        signal: lifetime.signal,
      });
      expect(post).toHaveBeenCalledTimes(1);
      expect(terminate).not.toHaveBeenCalled();
      if (exit === 'abort') {
        editorExecutionController.cancel(cancelExecutionRequest(execution.executionId));
      } else if (exit === 'replay') {
        expect(editorExecutionController.admit(request).admission.outcome.value).toMatchObject({
          launch: true,
        });
      }
      const { outcome } = editorExecutionController.admit(request).admission;
      if (exit === 'replay') expect(outcome.value).toMatchObject({ launch: false });
      else expect(outcome.case).toBe('rejected');
    } finally {
      releaseActiveEditorExecution(execution.executionId, lifetime);
    }
    expect(terminate).toHaveBeenCalledTimes(1);
    expect(post).toHaveBeenCalledTimes(1);
  },
);
