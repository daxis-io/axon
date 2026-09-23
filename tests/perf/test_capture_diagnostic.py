import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from qualification_pairs import read_public_result


class CaptureDiagnosticTests(unittest.TestCase):
    def test_capture_only_config_admits_only_capture_without_probe_or_sampler(self):
        app = Path(__file__).resolve().parents[2] / 'apps/axon-web'
        node = shutil.which('node')
        self.assertIsNotNone(node, 'Node 22 is required')
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ['dist', 'fixture']:
                (root/name).mkdir()
            env = {'PATH': os.environ['PATH'], 'HOME': str(Path.home()),
                'AXON_QUALIFY_DIST': str(root/'dist'), 'AXON_CHECKPOINT_TAIL_FIXTURE': str(root/'fixture'),
                'AXON_QUALIFY_HTTP_RECEIPTS': str(root/'http.jsonl'), 'AXON_QUALIFY_OUTPUT': str(root/'output'),
                'AXON_QUALIFY_PYTHON': sys.executable, 'AXON_QUALIFY_CHECKPOINT_TAIL': '1',
                'AXON_QUALIFY_OVERHEAD_MODE': 'capture-only', 'AXON_QUALIFY_CAPTURE_IPC': '1', 'AXON_QUALIFY_PROBE': '0'}
            command = [node, '--experimental-strip-types', '--input-type=module', '-e', "await import('./playwright.qualification.config.ts')"]
            good = subprocess.run(command, cwd=app, env=env, capture_output=True, text=True)
            self.assertEqual(good.returncode, 0, good.stderr)
            for changes in [{'AXON_QUALIFY_CAPTURE_IPC':'0'}, {'AXON_QUALIFY_PROBE':'1'},
                    {'AXON_QUALIFICATION_MARKERS':str(root/'markers')}, {'AXON_QUALIFICATION_ACKS':str(root/'acks')}]:
                bad = subprocess.run(command, cwd=app, env=dict(env, **changes), capture_output=True, text=True)
                self.assertNotEqual(bad.returncode, 0, changes)

    def test_capture_only_rejects_sampler_channels_before_launch(self):
        from unittest.mock import patch
        import qualification_pairs as module
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for index, key in enumerate(['AXON_QUALIFICATION_MARKERS','AXON_QUALIFICATION_ACKS']):
                env = {'AXON_QUALIFY_PYTHON':sys.executable,'AXON_QUALIFY_OUTPUT':'{run}/results',
                    'AXON_QUALIFY_HTTP_RECEIPTS':'{run}/http.jsonl','AXON_QUALIFY_OVERHEAD_MODE':'capture-only',
                    'AXON_QUALIFY_CAPTURE_IPC':'1','AXON_QUALIFY_PROBE':'0',key:str(root/'unexpected-channel')}
                plan = {'python':sys.executable,'identities':{__file__:module.digest(__file__)},
                    'deadline_utc':'2099-01-01T00:00:00+00:00','commands':{'capture-only':{'argv':[sys.executable,'-E','-s','-B','-c','pass'],'env':env}},
                    'cwd':str(root),'process_markers':['unused-diagnostic-test-marker'],'guard_receipt':str(root/'guard.json')}
                with patch.object(module,'process_inventory',return_value=[]), patch('subprocess.Popen',side_effect=AssertionError('invalid diagnostic arm launched')):
                    with self.assertRaisesRegex(ValueError,'capture-only'):
                        module.run_observation(plan,root/str(index),'capture-only')

    def test_capture_only_receipt_proves_capture_present_and_probe_absent(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp); path = root/'results/query/public-timing.json'; path.parent.mkdir(parents=True)
            valid = {'mode':'capture-only','cell':'checkpoint-tail-latest-7','capture_absent':False,'probe_absent':True,
                'receipt':{'status':'passed','started_at_ms':10,'public_dom_complete_at_ms':20,
                    'public_running_seen':True,'observer_disconnected':True,'worker_observer_unchanged':True}}
            path.write_text(json.dumps(valid)); self.assertEqual(read_public_result(root,'capture-only')['latency_ms'],10)
            for changes in [{'capture_absent':True},{'probe_absent':False},{'capture_absent':None},{'probe_absent':None}]:
                path.write_text(json.dumps(dict(valid,**changes)))
                with self.assertRaises(ValueError): read_public_result(root,'capture-only')


if __name__ == '__main__':
    unittest.main()
