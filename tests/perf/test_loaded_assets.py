import copy
import unittest
from check_loaded_assets import check_assets


class LoadedAssets(unittest.TestCase):
    def test_requires_complete_matching_browser_receipts_for_every_asset(self):
        manifest = {'assets': [dict(path='a.wasm', kind='wasm', bytes=3, sha256='a'*64),
                               dict(path='worker.js', kind='worker_js', bytes=4, sha256='b'*64)]}
        rows = [dict(path='/'+a['path'], bytes=a['bytes'], sha256=a['sha256'], complete=True,
                     user_agent='Mozilla/test', destination='empty' if a['kind']=='wasm' else 'worker') for a in manifest['assets']]
        self.assertTrue(check_assets(manifest, rows)['passed'])
        for field, value in [('bytes', 0), ('sha256', 'bad'), ('complete', False), ('user_agent', 'curl'), ('destination', 'document')]:
            bad = copy.deepcopy(rows); bad[0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                check_assets(manifest, bad)
        with self.assertRaises(ValueError):
            check_assets(manifest, rows[:1])
        with self.assertRaisesRegex(ValueError, 'unexpected runtime'):
            check_assets(manifest, rows + [{**rows[0], 'path': '/unexpected.wasm'}])


if __name__ == '__main__':
    unittest.main()
