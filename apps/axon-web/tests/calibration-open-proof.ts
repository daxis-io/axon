export function calibrationOpenProof(command: unknown) {
  if (!command || typeof command !== 'object' || !('open_delta_table' in command)) return;
  const open = command.open_delta_table;
  if (
    !open ||
    typeof open !== 'object' ||
    !('snapshot' in open) ||
    !open.snapshot ||
    typeof open.snapshot !== 'object'
  )
    throw new Error('invalid calibration open command');
  const snapshot = open.snapshot as Record<string, unknown>;
  return {
    selection: snapshot.snapshot_selection === 'latest' ? 'latest' : 'resolved',
    resolved_version:
      typeof snapshot.snapshot_version === 'number' ? snapshot.snapshot_version : null,
    active_files_present: Object.hasOwn(snapshot, 'active_files'),
    active_file_count: Array.isArray(snapshot.active_files) ? snapshot.active_files.length : 0,
  };
}
