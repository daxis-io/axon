"""Check deterministic inline-DV generation and malformed framing rejection.
Usage: check_inline_dv_fixture.py <corpus-root> <new-check-output>
"""
import base64
import json
from pathlib import Path
import sys
from generate_inline_dv_fixture import DV_NAME, generate, inline_payload
from generate_checkpoint_tail_fixture import digest, write_json


def check(corpus, output):
    source = (corpus / 'upstream/table-with-dv-small' / DV_NAME).read_bytes()
    assert inline_payload(source) == '^Bg9^0rr910000000000iXQKl0rr91000315c8Xg000r9'
    for bad in (source[:-1], bytes([2])+source[1:], source[:5]+b'bad!'+source[9:], source[:-1]+bytes([source[-1]^1])):
        try:
            inline_payload(bad)
        except ValueError:
            pass
        else:
            raise AssertionError('malformed DV framing or checksum accepted')
    output.mkdir(exist_ok=False)
    for name in ('one', 'two'):
        generate(corpus, output / name)
    def hashes(root):
        return {p.relative_to(root).as_posix():digest(p) for p in root.rglob('*') if p.is_file()}
    assert hashes(output/'one') == hashes(output/'two')
    root = output/'one'
    manifest = json.loads((root/'fixture-manifest.json').read_text())
    oracle = json.loads((root/'independent-oracle.json').read_text())
    assert len(manifest['objects']) == 3 and not (root/'table'/DV_NAME).exists()
    actions = [json.loads(s) for s in (root/'table/_delta_log/00000000000000000001.json').read_text().splitlines()]
    dv = next(a['add']['deletionVector'] for a in actions if 'add' in a)
    assert dv['storageType'] == 'i' and 'offset' not in dv
    assert base64.z85decode(dv['pathOrInlineDv']) == source[5:41]
    assert [len(c['expected_rows']) for c in oracle['cases']] == [10,8,8,4]
    assert oracle['cases'][-1]['expected_rows'] == [['1'],['2'],['7'],['8']]
    result = dict(passed=True, scope='generation and framing guards only; native/product execution pending',
                  manifest_sha256=digest(root/'fixture-manifest.json'), oracle_sha256=digest(root/'independent-oracle.json'))
    write_json(output/'result.json', result)
    print(json.dumps(result))


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    check(*(Path(a) for a in sys.argv[1:]))
