import { expect, it } from 'vitest';
import { calibrationOpenProof } from './calibration-open-proof';

it('retains only scalar assertions even for a large historical descriptor', () => {
  const files = Array.from({ length: 100_000 }, () => ({
    url: 'https://must-not-be-retained.invalid/data',
    metadata: 'x'.repeat(100),
  }));
  const proof = calibrationOpenProof({
    open_delta_table: { snapshot: { snapshot_version: 1, active_files: files } },
  });
  expect(proof).toEqual({
    selection: 'resolved',
    resolved_version: 1,
    active_files_present: true,
    active_file_count: 100_000,
  });
  expect(JSON.stringify(proof).length).toBeLessThan(256);
  expect(
    Object.values(proof!).every(
      (value) => value === null || ['string', 'number', 'boolean'].includes(typeof value),
    ),
  ).toBe(true);
  expect(
    calibrationOpenProof({ open_delta_table: { snapshot: { snapshot_selection: 'latest' } } }),
  ).toEqual({
    selection: 'latest',
    resolved_version: null,
    active_files_present: false,
    active_file_count: 0,
  });
});

it('ignores unrelated commands and rejects malformed open observations', () => {
  expect(calibrationOpenProof({ sql: {} })).toBeUndefined();
  expect(() => calibrationOpenProof({ open_delta_table: { snapshot: null } })).toThrow();
});
