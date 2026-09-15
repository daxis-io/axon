"""Execute reviewed upstream packets against the native baseline probe, with no retries.

Usage: check_native_table_provider.py <binary> <corpus-root> <new-output>
"""
import hashlib
import json
from pathlib import Path, PurePosixPath
import stat
import subprocess
import sys

PACKETS_SHA256 = 'ce518b93f04056a62ea4e656f643f0f35759217686ca17ab862512b946179f82'


def path_under(root, relative):
    parts = PurePosixPath(relative).parts
    if not parts or PurePosixPath(relative).is_absolute() or any(p in ('.', '..') for p in parts):
        raise ValueError('unsafe fixture path')
    path = root
    for part in parts:
        path = path / part
        if path.is_symlink():
            raise ValueError('symlink fixture path')
    return path


def verify_objects(root, objects):
    declared = set()
    for obj in objects:
        relative = obj['relative_path']
        if relative in declared:
            raise ValueError('duplicate fixture object')
        declared.add(relative)
        path = path_under(root, relative)
        info = path.stat()
        if not stat.S_ISREG(info.st_mode) or info.st_size != obj['size_bytes']:
            raise ValueError('object size or type mismatch')
        with path.open('rb') as source:
            digest = hashlib.file_digest(source, 'sha256').hexdigest()
        if digest != obj['sha256']:
            raise ValueError('object SHA-256 mismatch')
    actual = set()
    for path in root.rglob('*'):
        if path.is_symlink():
            raise ValueError('symlink fixture path')
        if not path.is_dir():
            actual.add(path.relative_to(root).as_posix())
    if actual != declared or not declared:
        raise ValueError('fixture object closure mismatch')


def validate_report(report, cell):
    if 'selection' in cell and report['selection'] != cell['selection']:
        raise ValueError('snapshot selection evidence mismatch')
    if (report['status'] != 'passed' or report['id'] != cell['id']
            or type(report['version']) is not int or report['version'] != cell['version']
            or type(report['rows']) is not int or report['rows'] != len(cell['expected_rows'])
            or report['logical_schema'] != cell['logical_schema']):
        raise ValueError('oracle identity or schema evidence mismatch')
    for key in ('plan', 'plan_metrics'):
        if not isinstance(report[key], str) or not report[key].strip():
            raise ValueError('missing plan evidence')
    if not isinstance(report['session_config'], list) or not report['session_config']:
        raise ValueError('missing session configuration evidence')
    profile = dict(operator_bytes=134217728, spill_bytes=603979776,
                   target_partitions=2, batch_size=8192, runtime_threads=2)
    if report['profile'] != profile or any(type(v) is not int for v in report['profile'].values()):
        raise ValueError('profile evidence mismatch')
    for key in ('operator_reserved_bytes', 'spill_bytes', 'spill_handles', 'spill_files'):
        if type(report['terminal'][key]) is not int or report['terminal'][key] != 0:
            raise ValueError('terminal resource evidence mismatch')
    keys = ('setup', 'loaded_discovery_replay', 'provider_registered', 'logical_plan',
            'physical_plan_including_active_file_selection', 'stream_created', 'first_output_batch',
            'exhausted_including_oracle', 'cleanup')
    values = [report['timestamps_ns_since_setup_start'][k] for k in keys]
    if any(type(v) is not int or v < 0 for v in values) or values != sorted(values):
        raise ValueError('missing or unordered timing evidence')


def run(binary, corpus, output):
    output.mkdir(exist_ok=False)
    packet_bytes = (corpus / 'upstream-static-query-packets.json').read_bytes()
    if hashlib.sha256(packet_bytes).hexdigest() != PACKETS_SHA256:
        raise ValueError('reviewed packet SHA-256 mismatch')
    document = json.loads(packet_bytes)
    with binary.open('rb') as source:
        binary_sha256 = hashlib.file_digest(source, 'sha256').hexdigest()
    results = []
    for cell in document['cells']:
        table = path_under(corpus, cell['table_root'])
        verify_objects(table, cell['objects'])
        if 'catalog' in cell:
            results.append(dict(id=cell['id'], status='unsupported', reason='catalog injection is not implemented by this local file probe'))
            continue
        case = output / cell['id']
        case.mkdir()
        packet = case / 'packet.json'
        packet.write_text(json.dumps(cell, indent=2) + '\n')
        args = [str(binary.resolve()), str(packet.resolve()), str(table.resolve()), str((case / 'spill').resolve())]
        try:
            process = subprocess.run(args, capture_output=True, text=True, timeout=120)
            receipt = dict(argv=args, exit_status=process.returncode, stdout=process.stdout, stderr=process.stderr)
        except subprocess.TimeoutExpired as error:
            receipt = dict(argv=args, exit_status=None, timeout_seconds=120,
                           stdout=(error.stdout or b'').decode(errors='replace'),
                           stderr=(error.stderr or b'').decode(errors='replace'))
        (case / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n')
        passed = False
        if receipt['exit_status'] == 0:
            try:
                report = json.loads(receipt['stdout'])
                validate_report(report, cell)
                passed = True
            except (KeyError, ValueError, TypeError):
                pass
        results.append(dict(id=cell['id'], status='passed' if passed else 'failed', receipt=str(case / 'receipt.json')))
    with binary.open('rb') as source:
        if hashlib.file_digest(source, 'sha256').hexdigest() != binary_sha256:
            raise ValueError('binary changed during execution')
    summary = dict(scope='native table-provider correctness preparation only; catalog and performance remain pending',
                   packet_sha256=PACKETS_SHA256, binary_sha256=binary_sha256, results=results)
    (output / 'results.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary))
    return not any(r['status'] == 'failed' for r in results)


if __name__ == '__main__':
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    raise SystemExit(0 if run(*(Path(a) for a in sys.argv[1:])) else 1)
