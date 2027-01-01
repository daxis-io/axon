import { Type, tableFromIPC } from '@uwdata/flechette';
import {
  BROWSER_SAFE_ARROW_IPC_BYTES,
  BROWSER_SAFE_PREVIEW_STRING_BYTES,
  BROWSER_SAFE_RESULT_ROW_LIMIT,
  type AxonQueryResult,
  type BrowserWorkerResultPreviewCell,
} from '../axon-browser-sdk.ts';
import type { QueryRequest } from '../generated/contracts/protobuf/axon/exec/v1/exec_pb.ts';
import type { ResolvedBrowserRead } from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';
import { brokeredBinding } from './brokered-delta.ts';
import { queryPageFromRequest } from './query-pagination.ts';

export async function runBrokeredQuery(
  read: ResolvedBrowserRead,
  request: QueryRequest,
  tableName: string,
  signal: AbortSignal,
): Promise<AxonQueryResult> {
  const binding = brokeredBinding(read);
  if (!binding) throw new Error('Private read binding expired.');
  const started = performance.now();
  const page = queryPageFromRequest(request);
  const limits = request.options?.runtimeLimits;
  const limit = page.size + 1;
  if (
    limit > Number(limits?.maxResultRows ?? BROWSER_SAFE_RESULT_ROW_LIMIT) ||
    limits?.maxScanBytes !== undefined
  )
    throw new Error('Unsupported private scan budget.');
  const maxBytes = Math.min(
    BROWSER_SAFE_ARROW_IPC_BYTES,
    Number(limits?.maxArrowIpcBytes ?? BROWSER_SAFE_ARROW_IPC_BYTES),
  );
  // The release facade registers its provider as fixture. A scoped SQL alias preserves strings and nested SQL.
  const alias = tableName.replaceAll('"', '""');
  const statement = request.sql.trim().replace(/;$/, '');
  const sql = `WITH "${alias}" AS (SELECT * FROM fixture) (\n${statement}\n) LIMIT ${limit} OFFSET ${page.offset}`;
  const result = await binding.query({ sql, maxBytes }, signal);
  const table = tableFromIPC(result.bytes, { useBigInt: true });
  if (table.numRows > limit) throw new Error('Private result exceeded its row budget.');
  const previewTypes = new Set<number>([
    Type.Null,
    Type.Bool,
    Type.Int,
    Type.Float,
    Type.Utf8,
    Type.LargeUtf8,
    Type.Utf8View,
  ]);
  const columns = table.schema.fields.map((field) => {
    if (!previewTypes.has(field.type.typeId))
      throw new Error(
        'Private Delta preview supports boolean, integer, floating-point, and text columns. Cast other output columns to text.',
      );
    return field.name;
  });
  let previewBytes = 0;
  const encoder = new TextEncoder();
  const maxPreview = Math.min(
    BROWSER_SAFE_PREVIEW_STRING_BYTES,
    Number(limits?.maxPreviewStringBytes ?? BROWSER_SAFE_PREVIEW_STRING_BYTES),
  );
  const rows = Array.from({ length: table.numRows }, (_, r) =>
    columns.map((_, c): BrowserWorkerResultPreviewCell => {
      const value = table.getChildAt(c)!.at(r);
      if (value === null || typeof value === 'boolean' || typeof value === 'number') return value;
      if (typeof value === 'bigint' && Number.isSafeInteger(Number(value))) return Number(value);
      const str = String(value);
      previewBytes += encoder.encode(str).byteLength;
      if (previewBytes > maxPreview) throw new Error('Private result exceeded its preview budget.');
      return str;
    }),
  );
  return {
    request_id: read.correlationId,
    response: {
      executed_on: 'browser_wasm',
      // Report what the pinned engine supports, independent of this table’s requirements.
      capabilities: { capabilities: { column_mapping: 'supported' } },
      explain: result.provider + ' · snapshot v' + result.version,
      metrics: {
        duration_ms: Math.round(performance.now() - started),
        bytes_fetched: result.bytesFetched,
        files_touched: result.filesTouched,
        files_skipped: 0,
        access_envelope_refresh_count: result.refreshes,
        rows_emitted: rows.length,
      },
    },
    result: {
      format: 'stream',
      content_type: 'application/vnd.apache.arrow.stream',
      delivery: 'single_buffer',
      bytes: result.bytes,
      byte_length: result.bytes.length,
      chunk_count: 1,
    },
    preview: { columns, rows, row_count: rows.length, preview_row_limit: limit, truncated: false },
    // Without sort-key metadata the editor cannot safely resume an ordered page at an indeterminate boundary.
    result_page: { ordered: true, order_key_columns: [] },
    rowLimit: { limit, offset: page.offset, defaulted: false, complete: rows.length < limit },
  };
}
