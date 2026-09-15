"""Guard the exact local fixture closure before native oracle execution."""
import copy
import hashlib
from pathlib import Path
import tempfile
import unittest
from check_native_table_provider import path_under, verify_objects, validate_report


class InputChecks(unittest.TestCase):
    def test_fixture_identity_and_closure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = b'fixture'
            obj = dict(relative_path='data', size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest())
            (root / 'data').write_bytes(data)
            verify_objects(root, [obj])
            with self.assertRaisesRegex(ValueError, 'duplicate'):
                verify_objects(root, [obj, obj])
            (root / 'extra').write_text('extra')
            with self.assertRaisesRegex(ValueError, 'closure'):
                verify_objects(root, [obj])
            (root / 'extra').unlink()
            (root / 'data').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'SHA-256'):
                verify_objects(root, [obj])
            (root / 'data').unlink()
            (root / 'data').symlink_to('/dev/null')
            with self.assertRaisesRegex(ValueError, 'symlink'):
                verify_objects(root, [obj])
            for path in ('../outside', '/absolute', ''):
                with self.assertRaisesRegex(ValueError, 'unsafe'):
                    path_under(root, path)

    def test_required_execution_evidence(self):
        cell = dict(id='test', version=5, logical_schema=[['id', 'long']], expected_rows=[['4']])
        report = dict(status='passed', id='test', version=5, logical_schema=cell['logical_schema'],
                      rows=1, plan='DeltaScan', plan_metrics='DeltaScan output_rows=1',
                      session_config=[['datafusion.execution.batch_size', '8192']],
                      profile=dict(operator_bytes=134217728, spill_bytes=603979776,
                                   target_partitions=2, batch_size=8192, runtime_threads=2),
                      terminal=dict(operator_reserved_bytes=0, spill_bytes=0, spill_handles=0, spill_files=0),
                      timestamps_ns_since_setup_start=dict(setup=1, loaded_discovery_replay=2,
                          provider_registered=3, logical_plan=4, physical_plan_including_active_file_selection=5,
                          stream_created=6, first_output_batch=7, exhausted_including_oracle=8, cleanup=9))
        validate_report(report, cell)
        for key in ('plan', 'plan_metrics', 'session_config', 'profile', 'timestamps_ns_since_setup_start'):
            changed = copy.deepcopy(report)
            del changed[key]
            with self.assertRaises((KeyError, ValueError)):
                validate_report(changed, cell)
        for value in (None, float('nan'), -1, True, 10):
            changed = copy.deepcopy(report)
            changed['timestamps_ns_since_setup_start']['first_output_batch'] = value
            with self.assertRaises(ValueError):
                validate_report(changed, cell)
        selected = dict(cell, selection='Latest')
        with self.assertRaises((KeyError, ValueError)):
            validate_report(report, selected)
        selected_report = dict(report, selection='Latest')
        validate_report(selected_report, selected)
        with self.assertRaises(ValueError):
            validate_report(dict(selected_report, selection='Version'), selected)
        changed = copy.deepcopy(report)
        changed['profile']['operator_bytes'] *= 2
        with self.assertRaises(ValueError):
            validate_report(changed, cell)
        changed = copy.deepcopy(report)
        changed['terminal']['spill_handles'] = 1
        with self.assertRaises(ValueError):
            validate_report(changed, cell)


if __name__ == '__main__':
    unittest.main()
