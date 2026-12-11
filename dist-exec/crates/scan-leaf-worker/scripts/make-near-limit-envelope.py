"""Writes one authorized envelope whose source is near the 8 MiB cap (Arco #608's bound).

The source is a single uncompressed Parquet file with one int64 column `value` of 1,000,000 rows
(about 8.0 MB, 95% of 8 MiB). Its aggregate is closed form: COUNT(*) = 1000000, SUM(value) =
499999500000. Needs pyarrow (installed in the proof's scratch venv). Synthetic data only.

usage: make-near-limit-envelope.py OUT_DIR
"""
import base64
import hashlib
import json
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq

out = pathlib.Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)
rows = 1_000_000
table = pa.table({'value': pa.array(range(rows), type=pa.int64())})
parquet = out / 'near-limit.parquet'
pq.write_table(table, parquet, compression='NONE', use_dictionary=False)
data = parquet.read_bytes()
groups = pq.ParquetFile(parquet).metadata
assert groups.num_row_groups == 1, groups.num_row_groups
num_rows = groups.row_group(0).num_rows
assert num_rows == rows

schema = {'type': 'struct', 'fields': [{'name': 'value', 'type': 'long', 'nullable': True, 'metadata': {}}]}
root = 's3://supplied-fixture/near-limit/'
task = {
    'contract_version': 1, 'query_id': 'private-near-limit', 'task_id': 'near-limit', 'attempt': 0,
    'table': {'root_uri': root, 'snapshot_version': 0, 'column_mapping_mode': 'None', 'reader_features': []},
    'physical_schema': schema, 'logical_schema': schema, 'physical_predicate': None,
    'files': [{'path': 'near-limit.parquet', 'size': len(data), 'modification_time': 0,
               'num_records': rows, 'partition_values': {}, 'deletion_vector': None, 'transform': None,
               'row_groups': [{'index': 0, 'first_row_index': 0, 'num_rows': num_rows}]}],
    'projection': ['value'], 'residual_filter': None,
    'aggregate': {'group_by': [], 'aggs': [{'func': 'CountStar', 'column': None, 'alias': 'count'},
                                           {'func': 'Sum', 'column': 'value', 'alias': 'sum'}]},
    'limits': {'max_buffered_bytes': 16 * 1024 * 1024, 'max_groups': 100, 'max_output_bytes': 1048576,
               'deadline_ms': 60000},
}
snapshot = {
    'catalog_id': '11111111-2222-4333-8444-555555555555',
    'table_id': '77777777-8888-4999-8aaa-bbbbbbbbbbbb',
    'snapshot_id': hashlib.sha256(b'synthetic-private-near-limit-snapshot').hexdigest(),
    'delta_version': 0,
}
obj = {'path': 'near-limit.parquet', 'byte_size': len(data),
       'sha256': hashlib.sha256(data).hexdigest(),
       'data_base64': base64.b64encode(data).decode()}
(out / 'near-limit.json').write_text(json.dumps({'task': task, 'snapshot': snapshot, 'objects': [obj]}))
print(json.dumps({'source_bytes': len(data), 'rows': rows, 'expected_count': rows,
                  'expected_sum': rows * (rows - 1) // 2}))
