"""Writes the private supplied-bytes envelopes for the local workerd proof.

The authorized envelope is shaped like the Arco managed-snapshot bundle: data-file objects with
`path`, `byte_size`, `sha256` and `data_base64`, plus the accepted snapshot key. Log objects are
omitted because the scan does not read them. Every identifier and the snapshot digest are
synthetic. The refusal envelopes are one mutation each of the authorized envelope.

usage: make-private-envelopes.py OUT_DIR TABLE_DIR
"""
import base64
import copy
import hashlib
import json
import pathlib
import sys

out, table = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)

adds = {}
protocol = metadata = None
for log in sorted((table / '_delta_log').glob('*.json')):
    for line in log.read_text().splitlines():
        action = json.loads(line)
        metadata = action.get('metaData', metadata)
        protocol = action.get('protocol', protocol)
        if 'remove' in action:
            adds.pop(action['remove']['path'], None)
        if 'add' in action:
            adds[action['add']['path']] = action['add']
add, = adds.values()
schema = json.loads(metadata['schemaString'])
assert add.get('deletionVector') is None, 'fixture must not carry a deletion vector'
data = (table / add['path']).read_bytes()
assert len(data) == add['size'], 'fixture size disagrees with the log'

root = 's3://supplied-fixture/table-without-dv-small/'
task = {
    'contract_version': 1, 'query_id': 'private-proof', 'task_id': 'table-without-dv-small', 'attempt': 0,
    'table': {'root_uri': root, 'snapshot_version': 0, 'column_mapping_mode': 'None',
              'reader_features': protocol.get('readerFeatures', [])},
    'physical_schema': schema, 'logical_schema': schema, 'physical_predicate': None,
    'files': [{'path': add['path'], 'size': add['size'], 'modification_time': add['modificationTime'],
               'num_records': json.loads(add['stats'])['numRecords'], 'partition_values': add['partitionValues'],
               'deletion_vector': None, 'transform': None,
               'row_groups': [{'index': 0, 'first_row_index': 0, 'num_rows': 10}]}],
    'projection': ['value'], 'residual_filter': None,
    'aggregate': {'group_by': [], 'aggs': [{'func': 'CountStar', 'column': None, 'alias': 'count'},
                                           {'func': 'Sum', 'column': 'value', 'alias': 'sum'}]},
    'limits': {'max_buffered_bytes': 67108864, 'max_groups': 100, 'max_output_bytes': 1048576, 'deadline_ms': 60000},
}
snapshot = {
    'catalog_id': '11111111-2222-4333-8444-555555555555',
    'table_id': '66666666-7777-4888-8999-aaaaaaaaaaaa',
    'snapshot_id': hashlib.sha256(b'synthetic-private-proof-snapshot').hexdigest(),
    'delta_version': 0,
}
obj = {'path': add['path'], 'byte_size': len(data),
       'sha256': hashlib.sha256(data).hexdigest(),
       'data_base64': base64.b64encode(data).decode()}
good = {'task': task, 'snapshot': snapshot, 'objects': [obj]}


def write(name, doc):
    (out / f'{name}.json').write_text(json.dumps(doc))


def mutate(name, fn):
    doc = copy.deepcopy(good)
    fn(doc)
    write(name, doc)


write('authorized', good)
mutate('missing-object', lambda d: d.update(objects=[]))
mutate('extra-object', lambda d: d['objects'].append(
    {'path': 'extra.parquet', 'byte_size': 4, 'sha256': hashlib.sha256(b'abcd').hexdigest(),
     'data_base64': base64.b64encode(b'abcd').decode()}))
mutate('wrong-sha', lambda d: d['objects'][0].update(sha256='0' * 64))
corrupt = bytearray(data)
corrupt[len(corrupt) // 2] ^= 0x01
mutate('corrupt-byte', lambda d: d['objects'][0].update(
    data_base64=base64.b64encode(bytes(corrupt)).decode()))
late = bytearray(data)
late[-1] ^= 0x01
mutate('late-corruption', lambda d: d['objects'][0].update(
    data_base64=base64.b64encode(bytes(late)).decode()))
mutate('wrong-snapshot', lambda d: d['snapshot'].update(delta_version=1))
mutate('missing-snapshot', lambda d: d.pop('snapshot'))
mutate('flow-bearer-field', lambda d: d.update(flow_bearer='not-a-real-token'))
mutate('contract-v2', lambda d: d['task'].update(contract_version=2))
mutate('declared-oversize', lambda d: d['objects'][0].update(byte_size=17 * 1024 * 1024, data_base64=''))
# Hostile metadata inside the 12 MB wire cap (the parser's own bounds, not the body bound).
mutate('oversized-task-metadata', lambda d: d['task'].update(
    physical_schema={'pad': 'x' * (256 * 1024 + 1)}))
mutate('malformed-task-metadata', lambda d: d['task'].update(files={}))
mutate('oversized-object-list', lambda d: d.update(objects=[copy.deepcopy(d['objects'][0]) for _ in range(33)]))
mutate('unknown-nested-key', lambda d: d.update(padding=json.loads('[' * 100 + ']' * 100)))
print(f'wrote {len(list(out.glob("*.json")))} envelopes to {out}')
