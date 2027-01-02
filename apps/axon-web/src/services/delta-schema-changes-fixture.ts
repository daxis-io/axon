// Loads the tables of tests/conformance/delta-schema-changes for the reader tests.
import { readFileSync, readdirSync } from 'node:fs';
import { expect } from 'vitest';

export const SCHEMA_CHANGE_ROOT = new URL(
  '../../../../tests/conformance/delta-schema-changes/',
  import.meta.url,
);

type Cell = number | string | null;
type VersionCase = {
  schema: [name: string, type: string][];
  rows: Cell[][];
  // Set where the data file holds a column that the version does not declare.
  rows_if_undeclared_column_shown?: Cell[][];
};
type TableCase = { stats?: Record<string, unknown>; versions?: VersionCase[] };

const expected = JSON.parse(
  readFileSync(new URL('expected.json', SCHEMA_CHANGE_ROOT), 'utf8'),
) as Record<string, TableCase>;

export function schemaChangeVersions(table: string): VersionCase[] {
  return expected[table]!.versions!;
}

// The checked-in logs carry no statistics. `withStats` adds truthful ones to every add action.
export function schemaChangeFiles(
  table: string,
  withStats = false,
): Map<string, Buffer<ArrayBuffer>> {
  const root = new URL(`${table}/`, SCHEMA_CHANGE_ROOT);
  const files = new Map<string, Buffer<ArrayBuffer>>();
  for (const path of readdirSync(root, { recursive: true, encoding: 'utf8' })) {
    if (!/\.(?:json|parquet)$/.test(path)) continue;
    const bytes = readFileSync(new URL(path, root));
    files.set(
      path,
      withStats && path.endsWith('.json') ? addStats(table, bytes.toString()) : bytes,
    );
  }
  return files;
}

function addStats(table: string, log: string): Buffer<ArrayBuffer> {
  const lines = log
    .trimEnd()
    .split('\n')
    .map((line) => {
      const action = JSON.parse(line) as { add?: { path: string; stats?: string } };
      if (action.add) {
        const stats = expected[table]!.stats![action.add.path];
        expect(stats).toBeDefined();
        action.add.stats = JSON.stringify(stats);
      }
      return JSON.stringify(action);
    });
  return Buffer.from(lines.join('\n') + '\n');
}

// Query shapes over `score`, with the answers computed from the whole expected rows.
export function scoreQueries(table: string, rows: Cell[][]): [sql: string, rows: Cell[][]][] {
  const ids = (keep: (score: Cell) => boolean) =>
    rows.filter((row) => keep(row[2]!)).map((row) => [row[0]!]);
  const present = rows.map((row) => row[2]!).filter((score) => typeof score === 'number');
  return [
    [`SELECT * FROM ${table}`, rows],
    [`SELECT score FROM ${table}`, rows.map((row) => [row[2]!])],
    [`SELECT id FROM ${table} WHERE score IS NULL`, ids((score) => score === null)],
    [`SELECT id FROM ${table} WHERE score IS NOT NULL`, ids((score) => score !== null)],
    [`SELECT id FROM ${table} WHERE score = 40`, ids((score) => score === 40)],
    // 10 exists only in files written at version 0.
    [`SELECT id FROM ${table} WHERE score = 10`, ids((score) => score === 10)],
    [
      `SELECT COUNT(*), COUNT(score), SUM(score) FROM ${table}`,
      [[rows.length, present.length, present.length ? present.reduce((a, b) => a + b) : null]],
    ],
  ];
}

// Readers encode 64-bit integers as text, and rows have no order without ORDER BY.
export function comparableRows(rows: readonly (readonly unknown[])[]): string[] {
  return rows
    .map((row) => JSON.stringify(row.map((cell) => (cell === null ? null : String(cell)))))
    .sort();
}
