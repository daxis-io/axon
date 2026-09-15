"""Build a deterministic checkpoint-required tail fixture from the reviewed upstream seed.

Usage: generate_checkpoint_tail_fixture.py <corpus-root> <new-output-root>
No engine executes while generating expected rows. Original seed files remain unchanged.
"""
import hashlib
import json
from pathlib import Path
import shutil
import sys
from urllib.parse import unquote
from check_native_table_provider import PACKETS_SHA256, path_under, verify_objects


def digest(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def generate(corpus, output):
    packet_file = corpus / 'upstream-static-query-packets.json'
    if digest(packet_file) != PACKETS_SHA256:
        raise ValueError('reviewed seed packet SHA-256 mismatch')
    cells = json.loads(packet_file.read_text())['cells']
    seed = next(c for c in cells if c['id'] == 'v1-single-part-struct-stats-only')
    source = path_under(corpus, seed['table_root'])
    verify_objects(source, seed['objects'])
    output.mkdir(exist_ok=False)
    table = output / 'table'
    table.mkdir()
    omitted = {f'_delta_log/{v:020}.{suffix}' for v in range(5) for suffix in ('json', 'crc')}
    for obj in seed['objects']:
        name = obj['relative_path']
        if name in omitted:
            continue
        target = table / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / name, target)
    # The upstream Kernel literal fixture declares five rows (id 1..5),
    # value_i. Pin versions 4/5 to select their known physical files, not to
    # derive the expected result by replaying a candidate engine.
    adds = {}
    for version in (4, 5):
        actions = [json.loads(line) for line in (source / f'_delta_log/{version:020}.json').read_text().splitlines()]
        add = next(a['add'] for a in actions if 'add' in a)
        stats = json.loads(add['stats'])
        if stats['numRecords'] != 1 or stats['minValues']['id'] != version or stats['maxValues']['id'] != version:
            raise ValueError('unexpected seed file layout')
        adds[version] = add
    removed_at = 1_800_000_000_000
    def remove(add, timestamp):
        return {'remove': {'path': add['path'], 'deletionTimestamp': timestamp, 'dataChange': True}}
    commits = {6: [remove(adds[5], removed_at)],
               7: [{'add': adds[5]}, remove(adds[4], removed_at + 1000)]}
    for version, actions in commits.items():
        (table / f'_delta_log/{version:020}.json').write_text(''.join(json.dumps(a, sort_keys=True, separators=(',', ':')) + '\n' for a in actions))
    for add in adds.values():
        if not (table / unquote(add['path'])).is_file():
            raise ValueError('removed data must remain physically present')
    cases = []
    # Literal expected relations: checkpoint, first tail commit, latest tail.
    for selection, version, ids in [('Version',5,[1,2,3,4,5]),('Version',6,[1,2,3,4]),
                                    ('Version',7,[1,2,3,5]),('Latest',7,[1,2,3,5])]:
        cases.append(dict(id=f'checkpoint-tail-{selection.lower()}-{version}', selection=selection,
                          version=version, sql='SELECT id, value FROM fixture ORDER BY id',
                          logical_schema=[['id','long'],['value','string']],
                          expected_columns=['id','value'], expected_rows=[[str(i),f'value_{i}'] for i in ids]))
    write_json(output / 'independent-oracle.json', dict(
        provenance='Pinned upstream Kernel read test literal five-row seed plus explicitly declared remove/re-add operations; no engine-generated expected values',
        upstream_source='kernel/tests/integration/read/mod.rs', upstream_commit='40b7e71544864c7bcc5486a82ee1483b88f580a1',
        upstream_source_sha256=json.loads(packet_file.read_text())['sources']['kernel/tests/integration/read/mod.rs']['sha256'],
        cases=cases))
    objects = [dict(relative_path=p.relative_to(table).as_posix(),size_bytes=p.stat().st_size,sha256=digest(p))
               for p in sorted(table.rglob('*')) if p.is_file()]
    manifest = dict(fixture_revision='checkpoint-tail-v1', source_packet_sha256=PACKETS_SHA256,
                    seed_id=seed['id'], checkpoint_version=5, earliest_supported_version=5, latest_version=7,
                    omitted_seed_objects=sorted(omitted), physically_retained_removed_paths=[unquote(adds[i]['path']) for i in (4,5)],
                    oracle_sha256=digest(output/'independent-oracle.json'), objects=objects,
                    status='generated; independent review and native/product query execution pending; not frozen')
    write_json(output/'fixture-manifest.json',manifest)
    verify_objects(table, objects)
    return manifest


if __name__ == '__main__':
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    print(json.dumps(generate(*(Path(p) for p in sys.argv[1:]))))
