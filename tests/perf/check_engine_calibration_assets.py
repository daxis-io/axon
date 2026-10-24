"""Verify the standalone Phase-D page driver without claiming a worker topology."""
from urllib.parse import urlsplit


def check_engine_assets(manifest, requests):
    assets = manifest['assets']
    expected = {'pkg/datafusion_wasmtest.js': 'module_js',
                'pkg/datafusion_wasmtest_bg.wasm': 'wasm'}
    if len(assets) != 2 or {a['path']: a['kind'] for a in assets} != expected:
        raise ValueError('requires the exact engine page-module/WASM identities')
    expected_paths = {'/' + path for path in expected}
    for row in requests:
        path = urlsplit(row['path']).path
        if (row.get('destination') == 'worker'
                or ((path.startswith('/pkg/') or path.endswith(('.js', '.wasm')))
                    and path not in expected_paths)):
            raise ValueError('unexpected engine runtime asset or worker')
    matched = []
    for asset in assets:
        rows = [r for r in requests if urlsplit(r['path']).path == '/' + asset['path']]
        if not rows:
            raise ValueError('browser never loaded ' + asset['path'])
        for row in rows:
            if (row.get('complete') is not True or row['bytes'] != asset['bytes']
                    or row['sha256'] != asset['sha256']):
                raise ValueError('incomplete or mismatched engine asset ' + asset['path'])
        destination = 'script' if asset['kind'] == 'module_js' else 'empty'
        browser = [r for r in rows if (r.get('user_agent') or '').startswith('Mozilla/')
                   and r.get('destination') == destination]
        if not browser:
            raise ValueError('no browser-origin receipt for ' + asset['path'])
        matched.append(dict(path=asset['path'], sha256=asset['sha256'],
                            bytes=asset['bytes'], browser_requests=len(browser)))
    return dict(passed=True, assets=matched,
                scope='page-driver sent bytes; combine with native/oracle execution receipts')
