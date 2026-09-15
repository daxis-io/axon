"""Check deterministic generation and literal tail semantics; not an engine query.
Usage: check_checkpoint_tail_fixture.py <corpus-root> <new-check-output>
"""
import json
from pathlib import Path
import sys
from generate_checkpoint_tail_fixture import digest, generate


def check(corpus, output):
    output.mkdir(exist_ok=False)
    for name in ('one', 'two'):
        generate(corpus, output/name)
    def hashes(root):
        return {p.relative_to(root).as_posix():digest(p) for p in root.rglob('*') if p.is_file()}
    assert hashes(output/'one') == hashes(output/'two'), 'generation is not byte reproducible'
    root=output/'one'
    manifest=json.loads((root/'fixture-manifest.json').read_text())
    oracle=json.loads((root/'independent-oracle.json').read_text())
    assert len(manifest['objects']) == 11
    assert len(list((root/'table').glob('*.parquet'))) == 5, 'removed files were not retained'
    assert not (root/'table/_delta_log/00000000000000000000.json').exists(), 'fixture permits replay without checkpoint'
    assert (root/'table/_delta_log/00000000000000000005.checkpoint.parquet').is_file()
    expected = [(5, ['1','2','3','4','5']), (6, ['1','2','3','4']),
                (7, ['1','2','3','5']), (7, ['1','2','3','5'])]
    assert [(c['version'], [r[0] for r in c['expected_rows']]) for c in oracle['cases']] == expected
    assert [c['selection'] for c in oracle['cases']] == ['Version','Version','Version','Latest']
    six=[json.loads(s) for s in (root/'table/_delta_log/00000000000000000006.json').read_text().splitlines()]
    seven=[json.loads(s) for s in (root/'table/_delta_log/00000000000000000007.json').read_text().splitlines()]
    assert six[0]['remove']['path'] == seven[0]['add']['path'], 'tail must re-add the removed file'
    assert seven[1]['remove']['path'] != seven[0]['add']['path'], 'tail must remove a different retained file'
    result=dict(passed=True, scope='deterministic fixture generation and declared tail semantics; native/product queries pending',
                manifest_sha256=digest(root/'fixture-manifest.json'),oracle_sha256=digest(root/'independent-oracle.json'),
                object_count=11,physically_retained_data_files=5)
    (output/'result.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result))


if __name__ == '__main__':
    if len(sys.argv)!=3:raise SystemExit(__doc__)
    check(*(Path(p) for p in sys.argv[1:]))
