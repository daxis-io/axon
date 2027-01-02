import type { BrowserHttpSnapshotDescriptor } from '../generated/contracts/protobuf/axon/dataaccess/v1/dataaccess_pb.ts';

// The table schema that Kernel resolved for each snapshot descriptor. The engine takes a table's
// columns from it. The generated contract has no field for it, so it travels beside the descriptor.
export const kernelSchemas = new WeakMap<BrowserHttpSnapshotDescriptor, string>();

export type KernelSchemaField = { name: string; type: string; nullable: boolean };

export function kernelSchemaFields(
  schemaString: string | undefined,
): KernelSchemaField[] | undefined {
  if (typeof schemaString !== 'string') return undefined;
  try {
    const schema = JSON.parse(schemaString) as unknown;
    if (!isRecord(schema) || schema.type !== 'struct' || !Array.isArray(schema.fields)) {
      return undefined;
    }
    const fields: KernelSchemaField[] = [];
    for (const field of schema.fields as unknown[]) {
      if (
        !isRecord(field) ||
        typeof field.name !== 'string' ||
        typeof field.nullable !== 'boolean' ||
        !(
          typeof field.type === 'string' ||
          (isRecord(field.type) && typeof field.type.type === 'string')
        )
      ) {
        return undefined;
      }
      fields.push({
        name: field.name,
        type: typeof field.type === 'string' ? field.type : 'unknown',
        nullable: field.nullable,
      });
    }
    return fields;
  } catch {
    return undefined;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
