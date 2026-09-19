"""Declare a DV position trap: two five-row groups, deleting physical rows 0 and 9.

Usage: generate_dv_pruning_fixture.py corpus-root new-output-root none|id|name
The later-group query must return 5..8 even when the first row group is pruned.
Expected values are literals; PyArrow writes fixtures, not expected query results.
"""
import copy
import json
from pathlib import Path
import shutil
import sys

import pyarrow as pa
import pyarrow.parquet as pq
from generate_checkpoint_tail_fixture import digest, write_json
from generate_inline_dv_fixture import DV_NAME, EXPECTED_SHA256

PHYSICAL_NAME = 'col-973786f0-3454-4efe-a997-1ad707454aef'
SOURCE_HASHES = {
    '_delta_log/00000000000000000000.json': 'a0186fcb3120e1fe3f26e414588cac5e77209f9a1af70afedf2ba538c1d9b73c',
    '_delta_log/00000000000000000001.json': 'ad163502bb8c3963712d21e459c8cf88d138fa9b10c032f43177ec279971fb0a',
    DV_NAME: '980a33e97cc99d3eae91af97ff302c0c99c37883662951fd02ce9dc8e0ca7d79',
}


def generate(corpus, output, mode):
    if mode not in ('none', 'id', 'name') or pa.__version__ != '22.0.0':
        raise ValueError('requires mapping none/id/name and pinned PyArrow 22.0.0')
    source = corpus / 'upstream/table-with-dv-small'
    for name, expected in SOURCE_HASHES.items():
        if digest(source / name) != expected:
            raise ValueError(f'seed identity mismatch: {name}')
    if digest(corpus / 'upstream/upstream-expected/table-with-dv-small.expected') != EXPECTED_SHA256:
        raise ValueError('independent literal source identity mismatch')
    initial = [json.loads(line) for line in (source / '_delta_log/00000000000000000000.json').read_text().splitlines()]
    deleted = [json.loads(line) for line in (source / '_delta_log/00000000000000000001.json').read_text().splitlines()]
    protocol = copy.deepcopy(next(a['protocol'] for a in initial if 'protocol' in a))
    metadata = copy.deepcopy(next(a['metaData'] for a in initial if 'metaData' in a))
    dv = next(a['add']['deletionVector'] for a in deleted if 'add' in a)
    logical = dict(name='value', type='integer', nullable=True, metadata={})
    physical = 'value'
    parquet_metadata = None
    if mode != 'none':
        physical = PHYSICAL_NAME
        logical['metadata'] = {'delta.columnMapping.id': 1, 'delta.columnMapping.physicalName': physical}
        metadata['configuration'].update({'delta.columnMapping.mode': mode, 'delta.columnMapping.maxColumnId': '1'})
        for feature_set in ('readerFeatures', 'writerFeatures'):
            protocol[feature_set].append('columnMapping')
        parquet_metadata = {b'PARQUET:field_id': b'1'}
    metadata['id'] = f'qualification-dv-two-rowgroups-{mode}'
    metadata['schemaString'] = json.dumps(dict(type='struct', fields=[logical]), separators=(',', ':'))
    output.mkdir(exist_ok=False)
    table = output / 'table'
    (table / '_delta_log').mkdir(parents=True)
    schema = pa.schema([pa.field(physical, pa.int32(), nullable=True, metadata=parquet_metadata)])
    values = pa.Table.from_arrays([pa.array(range(10), type=pa.int32())], schema=schema)
    data = table / 'data.parquet'
    pq.write_table(values, data, row_group_size=5, compression='NONE', write_statistics=True, store_schema=False)
    shutil.copyfile(source / DV_NAME, table / DV_NAME)
    stats = dict(numRecords=10, minValues={physical: 0}, maxValues={physical: 9}, nullCount={physical: 0}, tightBounds=False)
    add = dict(path='data.parquet', partitionValues={}, size=data.stat().st_size,
               modificationTime=1700000000000, dataChange=True, stats=json.dumps(stats, separators=(',', ':')), deletionVector=dv)
    (table / '_delta_log/00000000000000000000.json').write_text(''.join(
        json.dumps(action, sort_keys=True, separators=(',', ':')) + '\n'
        for action in [dict(protocol=protocol), dict(metaData=metadata), dict(add=add)]))
    oracle_schema = [dict(name='value', type='int32', nullable=True,
                          metadata={k: str(v) for k, v in logical['metadata'].items()})]
    cases = [dict(id=f'dv-rowgroups-{mode}-full', selection='Latest', version=0,
                  sql='SELECT value FROM fixture ORDER BY value', rows=[[str(v)] for v in range(1, 9)]),
             dict(id=f'dv-rowgroups-{mode}-pruned', selection='Latest', version=0,
                  sql='SELECT value FROM fixture WHERE value >= 5 ORDER BY value', rows=[['5'], ['6'], ['7'], ['8']],
                  required_row_groups_pruned=1, physical_row_groups=[[0, 4], [5, 9]], deleted_physical_positions=[0, 9])]
    for case in cases:
        case.update(schema=oracle_schema, schema_metadata={}, columns=['value'])
    write_json(output / 'independent-oracle.json', dict(cases=cases, expected_source_sha256=EXPECTED_SHA256,
        provenance='Literal rows 0..9 and pinned DV deleting global physical positions 0/9; independently declared surviving full/pruned relations'))
    objects = [dict(relative_path=str(p.relative_to(table)), size_bytes=p.stat().st_size, sha256=digest(p))
               for p in sorted(table.rglob('*')) if p.is_file()]
    manifest = dict(fixture_revision='dv-rowgroups-v1', mapping_mode=mode, pyarrow=pa.__version__, source_hashes=SOURCE_HASHES,
                    objects=objects, oracle_sha256=digest(output / 'independent-oracle.json'),
                    status='generated; independent review, engine execution and actual pruning proof pending')
    write_json(output / 'fixture-manifest.json', manifest)
    return manifest


if __name__ == '__main__':
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    print(json.dumps(generate(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])))
