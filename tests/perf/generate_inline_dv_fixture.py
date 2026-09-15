"""Re-encode the pinned persisted DV as an inline DV, preserving its exact bitmap.

Usage: generate_inline_dv_fixture.py <corpus-root> <new-output-root>
Requires Python 3.13+ for the standard-library Z85 codec. No engine produces the oracle.
"""
import base64
import json
from pathlib import Path
import shutil
import sys
import zlib
from check_native_table_provider import verify_objects
from generate_checkpoint_tail_fixture import digest, write_json

SOURCE_MANIFEST_SHA256 = '3b73b6e494d145894a09d0313ae84d3129d826c97e4966110348814b23a70b06'
EXPECTED_SHA256 = '0d083b0637e130a64c17bfd01f322c0eb8cbc0032a3f1581bcdf01c1293f2ccc'
DV_NAME = 'deletion_vector_61d16c75-6994-46b7-a15b-8b538852e50e.bin'


def inline_payload(data):
    if len(data) != 45 or data[0] != 1 or int.from_bytes(data[1:5], 'big') != 36:
        raise ValueError('unexpected pinned DV framing')
    payload = data[5:41]
    if int.from_bytes(payload[:4], 'little') != 1681511377:
        raise ValueError('unexpected portable bitmap magic')
    if zlib.crc32(payload) != int.from_bytes(data[41:45], 'big'):
        raise ValueError('DV checksum mismatch')
    encoded = base64.z85encode(payload).decode('ascii')
    if base64.z85decode(encoded) != payload:
        raise ValueError('inline encoding did not preserve bitmap bytes')
    return encoded


def generate(corpus, output):
    source_manifest = corpus.parent / 'upstream-corpus-manifest.json'
    if digest(source_manifest) != SOURCE_MANIFEST_SHA256:
        raise ValueError('source manifest identity mismatch')
    source = corpus / 'upstream/table-with-dv-small'
    seed = next(f for f in json.loads(source_manifest.read_text())['fixtures'] if f['id'] == 'table-with-dv-small')
    objects = [dict(relative_path=f['path'], size_bytes=f['bytes'], sha256=f['sha256']) for f in seed['files']]
    verify_objects(source, objects)
    expected = corpus / 'upstream/upstream-expected/table-with-dv-small.expected'
    if digest(expected) != EXPECTED_SHA256:
        raise ValueError('literal expected relation identity mismatch')
    encoded = inline_payload((source / DV_NAME).read_bytes())
    actions = [json.loads(s) for s in (source / '_delta_log/00000000000000000001.json').read_text().splitlines()]
    add = next(a['add'] for a in actions if 'add' in a)
    if add['deletionVector'] != dict(storageType='u', pathOrInlineDv='vBn[lx{q8@P<9BNH/isA', offset=1, sizeInBytes=36, cardinality=2):
        raise ValueError('unexpected source DV descriptor')
    add['deletionVector'] = dict(storageType='i', pathOrInlineDv=encoded, sizeInBytes=36, cardinality=2)
    output.mkdir(exist_ok=False)
    table = output / 'table'
    (table / '_delta_log').mkdir(parents=True)
    for obj in objects:
        name = obj['relative_path']
        if name not in (DV_NAME, '_delta_log/00000000000000000001.json'):
            shutil.copyfile(source / name, table / name)
    (table / '_delta_log/00000000000000000001.json').write_text(''.join(json.dumps(a, sort_keys=True, separators=(',', ':')) + '\n' for a in actions))
    cases = []
    for name, selection, version, sql, values in [
        ('history', 'Version', 0, 'SELECT value FROM fixture ORDER BY value', list(range(10))),
        ('version', 'Version', 1, 'SELECT value FROM fixture ORDER BY value', list(range(1,9))),
        ('latest', 'Latest', 1, 'SELECT value FROM fixture ORDER BY value', list(range(1,9))),
        ('selective', 'Latest', 1, 'SELECT value FROM fixture WHERE value <= 2 OR value >= 7 ORDER BY value', [1,2,7,8]),
    ]:
        cases.append(dict(id='inline-dv-'+name, selection=selection, version=version, sql=sql,
                          logical_schema=[['value','integer']], expected_columns=['value'],
                          expected_rows=[[str(v)] for v in values]))
    write_json(output / 'independent-oracle.json', dict(cases=cases, expected_source_sha256=EXPECTED_SHA256,
        provenance='Pinned upstream literal result 1..8 after deleting physical rows0 and9; V0 source commit declares initial ten rows; inline payload is byte-identical to persisted DV'))
    objects = [dict(relative_path=p.relative_to(table).as_posix(), size_bytes=p.stat().st_size, sha256=digest(p))
               for p in sorted(table.rglob('*')) if p.is_file()]
    manifest = dict(fixture_revision='inline-dv-v1', source_manifest_sha256=SOURCE_MANIFEST_SHA256,
                    source_dv_sha256=digest(source / DV_NAME), storage_type='i', bitmap_bytes=36,
                    cardinality=2, oracle_sha256=digest(output / 'independent-oracle.json'), objects=objects,
                    status='generated; independent review and native/product execution pending; not frozen')
    write_json(output / 'fixture-manifest.json', manifest)
    verify_objects(table, objects)
    return manifest


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    print(json.dumps(generate(*(Path(a) for a in sys.argv[1:]))))
