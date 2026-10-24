import copy
import unittest

from check_engine_calibration_assets import check_engine_assets


class EngineCalibrationAssets(unittest.TestCase):
    def setUp(self):
        self.manifest = {'assets': [
            dict(path='pkg/datafusion_wasmtest_bg.wasm', kind='wasm', bytes=3, sha256='a'*64),
            dict(path='pkg/datafusion_wasmtest.js', kind='module_js', bytes=4, sha256='b'*64),
        ]}
        self.rows = [dict(path='/'+a['path'], bytes=a['bytes'], sha256=a['sha256'],
                          complete=True, user_agent='Mozilla/test',
                          destination='empty' if a['kind']=='wasm' else 'script')
                     for a in self.manifest['assets']]

    def test_requires_both_exact_page_module_and_wasm_receipts(self):
        self.assertTrue(check_engine_assets(self.manifest, self.rows)['passed'])
        queried = [dict(r, path=r['path']+'?fresh=1') for r in self.rows]
        self.assertTrue(check_engine_assets(self.manifest, self.rows + queried)['passed'])
        for rows in [[], self.rows[:1], self.rows[1:]]:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                check_engine_assets(self.manifest, rows)

    def test_rejects_incomplete_mismatched_or_nonbrowser_receipts(self):
        for field, value in [('bytes', 0), ('sha256', 'bad'), ('complete', False),
                             ('user_agent', 'curl'), ('destination', 'document')]:
            bad = copy.deepcopy(self.rows); bad[0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                check_engine_assets(self.manifest, bad)
        bad = copy.deepcopy(self.rows); bad[0]['sha256'] = 'bad'
        with self.assertRaises(ValueError):
            check_engine_assets(self.manifest, self.rows + bad)

    def test_rejects_worker_relabeling_and_changed_manifest_closure(self):
        for change in ['worker-kind', 'extra', 'duplicate', 'other-module']:
            bad = copy.deepcopy(self.manifest)
            if change == 'worker-kind': bad['assets'][1]['kind'] = 'worker_js'
            elif change == 'extra': bad['assets'].append(dict(path='other.js', kind='module_js'))
            elif change == 'duplicate': bad['assets'].append(copy.deepcopy(bad['assets'][0]))
            else: bad['assets'][1]['path'] = 'pkg/other.js'
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_engine_assets(bad, self.rows)

    def test_rejects_any_worker_or_unexpected_runtime_request(self):
        for path, destination in [('/unexpected.wasm', 'empty'), ('/unexpected.js', 'script'),
                                  ('/pkg/other.txt', 'empty'),
                                  ('/worker.js', 'worker'), (self.rows[1]['path'], 'worker')]:
            with self.subTest(path=path, destination=destination), self.assertRaises(ValueError):
                check_engine_assets(self.manifest, self.rows + [dict(self.rows[1], path=path, destination=destination)])

    def test_requires_module_script_and_wasm_fetch_destinations(self):
        for indexes in [(0,), (1,), (0, 1)]:
            bad = copy.deepcopy(self.rows)
            for index in indexes:
                bad[index]['destination'] = 'script' if index == 0 else 'empty'
            with self.subTest(indexes=indexes), self.assertRaises(ValueError):
                check_engine_assets(self.manifest, bad)


if __name__ == '__main__':
    unittest.main()
