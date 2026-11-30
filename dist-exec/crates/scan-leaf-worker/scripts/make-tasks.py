import json
import pathlib
import sys

out, *dirs = map(pathlib.Path, sys.argv[1:])
for directory in dirs:
    metadata = protocol = None
    adds = {}
    for log in sorted((directory / '_delta_log').glob('*.json')):
        for line in log.read_text().splitlines():
            action = json.loads(line)
            metadata = action.get('metaData', metadata)
            protocol = action.get('protocol', protocol)
            if 'remove' in action:
                adds.pop(action['remove']['path'], None)
            if 'add' in action:
                adds[action['add']['path']] = action['add']
    add, = adds.values()
    name = directory.name
    split = name.endswith('-splits')
    name = 'split' if split else name
    column = 'id' if split else 'value'
    schema = json.loads(metadata['schemaString'])
    groups = [{'index': i, 'first_row_index': i * 100, 'num_rows': 100} for i in range(3)] if split else [{'index': 0, 'first_row_index': 0, 'num_rows': 10}]
    root = f's3://tables/{name}/'
    dv = add.get('deletionVector')
    if dv is not None:
        dv.setdefault('offset', None)
    task = {'contract_version': 1, 'query_id': 'smoke', 'task_id': name, 'attempt': 0,
        'table': {'root_uri': root, 'snapshot_version': 0, 'column_mapping_mode': 'None', 'reader_features': protocol.get('readerFeatures', [])},
        'physical_schema': schema, 'logical_schema': schema, 'physical_predicate': None,
        'files': [{'path': add['path'] if name == 'table-without-dv-small' else root + add['path'], 'size': add['size'], 'modification_time': add['modificationTime'],
                   'num_records': json.loads(add['stats'])['numRecords'], 'partition_values': add['partitionValues'],
                   'deletion_vector': dv, 'transform': None, 'row_groups': groups}],
        'projection': [column], 'residual_filter': None,
        'aggregate': {'group_by': [], 'aggs': [{'func': 'CountStar', 'column': None, 'alias': 'count'}, {'func': 'Sum', 'column': column, 'alias': 'sum'}]},
        'limits': {'max_buffered_bytes': 67108864, 'max_groups': 100, 'max_output_bytes': 1048576, 'deadline_ms': 60000}}
    (out / f'{name}.json').write_text(json.dumps(task))
    if name == 'table-with-dv-small':
        # Contract version 2: COUNT(DISTINCT) and output hash partitioning, global and grouped.
        for suffix, group_by in (('', []), ('-grouped', [column])):
            v2 = dict(task, contract_version=2, task_id=f'v2{suffix}',
                      aggregate={'group_by': group_by, 'aggs': [
                          {'func': 'CountStar', 'column': None, 'alias': 'count'},
                          {'func': 'CountDistinct', 'column': column, 'alias': 'distinct'}]},
                      output_partitioning={'num_partitions': 4, 'hash': 'axon-key-hash-v1'},
                      limits=dict(task['limits'], max_distinct_values=1000))
            (out / f'v2{suffix}.json').write_text(json.dumps(v2))
    if split:
        for group in groups:
            task['files'][0]['row_groups'] = [group]
            task['task_id'] = f'split-{group["index"]}'
            (out / f'split-{group["index"]}.json').write_text(json.dumps(task))
