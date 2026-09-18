"""Bind browser-origin worker/WASM requests to the frozen artifact manifest.

Usage: check_loaded_assets.py manifest.json http.jsonl new-result.json
Run after the owned server has stopped. This proves sent bytes, not execution by itself.
"""
import json
from pathlib import Path
import sys
from urllib.parse import urlsplit


def check_assets(manifest, requests):
    assets = manifest['assets']
    if not assets or not any(a['kind'] == 'wasm' for a in assets) or not any(a['kind'] == 'worker_js' for a in assets):
        raise ValueError('missing worker/WASM artifact identities')
    expected_paths = {'/' + a['path'] for a in assets}
    for row in requests:
        path = urlsplit(row['path']).path
        if (path.endswith('.wasm') or row.get('destination') == 'worker') and path not in expected_paths:
            raise ValueError(f'unexpected runtime asset: {path}')
    matched = []
    for asset in assets:
        observations = [r for r in requests if urlsplit(r['path']).path == '/' + asset['path']]
        if not observations:
            raise ValueError(f"browser never loaded {asset['path']}")
        for row in observations:
            if (row.get('complete') is not True or row['bytes'] != asset['bytes']
                    or row['sha256'] != asset['sha256']):
                raise ValueError(f"incomplete or mismatched asset {asset['path']}")
        browser = [r for r in observations if (r.get('user_agent') or '').startswith('Mozilla/')
                   and r.get('destination') in ('worker', 'script', 'empty')]
        if not browser:
            raise ValueError(f"no browser-origin receipt for {asset['path']}")
        matched.append(dict(path=asset['path'], sha256=asset['sha256'], bytes=asset['bytes'], browser_requests=len(browser)))
    return dict(passed=True, assets=matched, scope='browser-requested sent bytes; combine with execution and full-result receipts')


if __name__ == '__main__':
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    manifest, requests, output = map(Path, sys.argv[1:])
    with output.open('x') as receipt:
        try:
            report = check_assets(json.loads(manifest.read_text()), [json.loads(line) for line in requests.read_text().splitlines()])
        except Exception as error:
            json.dump(dict(passed=False, error=f'{type(error).__name__}: {error}'), receipt, indent=2)
            raise
        json.dump(report, receipt, indent=2)
        receipt.write('\n')
