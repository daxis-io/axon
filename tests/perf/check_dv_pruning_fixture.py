"""Check the two-row-group DV/mapping fixtures without executing a query engine.
Usage: check_dv_pruning_fixture.py corpus-root new-output-root
"""
import json
from pathlib import Path
import shutil
import sys

import pyarrow.parquet as pq
from generate_dv_pruning_fixture import generate, DV_NAME
from generate_checkpoint_tail_fixture import digest, write_json


def check(corpus, output):
    output.mkdir(exist_ok=False)
    for mode in ('none', 'id', 'name'):
        roots = [output / f'{mode}-{attempt}' for attempt in ('one', 'two')]
        for root in roots:
            generate(corpus, root, mode)
        hashes = [{str(p.relative_to(root)): digest(p) for p in root.rglob('*') if p.is_file()} for root in roots]
        assert hashes[0] == hashes[1]
        root = roots[0]
        parquet = pq.ParquetFile(root / 'table/data.parquet')
        assert parquet.metadata.num_row_groups == 2
        assert [parquet.metadata.row_group(i).num_rows for i in range(2)] == [5, 5]
        assert [(parquet.metadata.row_group(i).column(0).statistics.min,
                 parquet.metadata.row_group(i).column(0).statistics.max) for i in range(2)] == [(0, 4), (5, 9)]
        assert parquet.read().column(0).to_pylist() == list(range(10))
        if mode != 'none':
            assert 'field_id=1' in str(parquet.schema)
            assert parquet.schema.names == ['col-973786f0-3454-4efe-a997-1ad707454aef']
        actions = [json.loads(line) for line in (root / 'table/_delta_log/00000000000000000000.json').read_text().splitlines()]
        protocol = next(a['protocol'] for a in actions if 'protocol' in a)
        features = ['deletionVectors'] + (['columnMapping'] if mode != 'none' else [])
        assert protocol == dict(minReaderVersion=3, minWriterVersion=7, readerFeatures=features, writerFeatures=features)
        metadata = next(a['metaData'] for a in actions if 'metaData' in a)
        assert metadata['configuration']['delta.columnMapping.mode'] == mode
        logical = json.loads(metadata['schemaString'])['fields']
        mapping = {'delta.columnMapping.id': 1, 'delta.columnMapping.physicalName': parquet.schema.names[0]} if mode != 'none' else {}
        assert logical == [dict(name='value', type='integer', nullable=True, metadata=mapping)]
        if mode != 'none':
            assert metadata['configuration']['delta.columnMapping.maxColumnId'] == '1'
        add = next(a['add'] for a in actions if 'add' in a)
        assert add['deletionVector'] == dict(storageType='u', pathOrInlineDv='vBn[lx{q8@P<9BNH/isA', offset=1, sizeInBytes=36, cardinality=2)
        assert digest(root / 'table' / DV_NAME) == digest(corpus / 'upstream/table-with-dv-small' / DV_NAME)
        assert json.loads(add['stats']) == dict(numRecords=10, minValues={parquet.schema.names[0]: 0},
            maxValues={parquet.schema.names[0]: 9}, nullCount={parquet.schema.names[0]: 0}, tightBounds=False)
        oracle = json.loads((root / 'independent-oracle.json').read_text())
        assert oracle['cases'][0]['rows'] == [[str(v)] for v in range(1, 9)]
        assert oracle['cases'][1]['rows'] == [['5'], ['6'], ['7'], ['8']]
        assert oracle['cases'][1]['required_row_groups_pruned'] == 1
        try:
            generate(corpus, root, mode)
        except FileExistsError:
            pass
        else:
            raise AssertionError('existing fixture overwritten')
    bad = output / 'corrupt-seed'
    (bad / 'upstream/upstream-expected').mkdir(parents=True)
    shutil.copytree(corpus / 'upstream/table-with-dv-small', bad / 'upstream/table-with-dv-small')
    shutil.copyfile(corpus / 'upstream/upstream-expected/table-with-dv-small.expected',
                    bad / 'upstream/upstream-expected/table-with-dv-small.expected')
    (bad / 'upstream/table-with-dv-small' / DV_NAME).write_bytes(b'corrupt')
    try:
        generate(bad, output / 'must-not-exist', 'none')
    except ValueError as error:
        assert 'identity mismatch' in str(error)
    else:
        raise AssertionError('corrupt source accepted')
    assert not (output / 'must-not-exist').exists()
    write_json(output / 'result.json', dict(passed=True, scope='deterministic fixture layout and independent declarations only; actual DV pruning execution pending'))


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    check(*(Path(p) for p in sys.argv[1:]))
