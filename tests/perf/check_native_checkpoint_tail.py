"""Check pinned checkpoint-tail exact/latest results and reject deliberately wrong oracles.

Usage: check_native_checkpoint_tail.py <binary> <checkpoint-tail-root> <new-output>
These are independent correctness cases, never performance samples or retries.
"""
import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from check_native_table_provider import validate_report, verify_objects

MANIFEST_SHA256 = '4f59406456a7a5542ed90c25497f3e300ea727407dea9640e3af55607b1ebb68'
ORACLE_SHA256 = 'af21bd457a63f636d0230cb8d96fe5971bd59a6e09d8277492c2eb077f275128'


def digest(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def cases(oracle):
    result = [(cell, None) for cell in oracle['cases']]
    base = oracle['cases'][1]  # Version 6: Latest must ignore this expected version.
    mutations = [
        ('latest-ignores-expected-version', 'snapshot version mismatch',
         lambda c: c.update(selection='Latest')),
        ('unknown-selection', 'unknown variant', lambda c: c.update(selection='Future')),
        ('wrong-row', 'oracle mismatch', lambda c: c['expected_rows'][0].__setitem__(1, 'wrong')),
        ('wrong-null', 'oracle mismatch', lambda c: c['expected_rows'][0].__setitem__(1, None)),
        ('wrong-schema', 'logical schema mismatch', lambda c: c['logical_schema'][0].__setitem__(1, 'string')),
        ('missing-expected-row', 'unexpected extra result row', lambda c: c['expected_rows'].pop()),
        ('extra-expected-row', 'missing result rows', lambda c: c['expected_rows'].append(['99', 'value_99'])),
    ]
    for name, error, mutate in mutations:
        cell = copy.deepcopy(base)
        cell['id'] = 'negative-' + name
        mutate(cell)
        result.append((cell, error))
    return result


def run(binary, fixture, output):
    output.mkdir(exist_ok=False)
    if digest(fixture / 'fixture-manifest.json') != MANIFEST_SHA256:
        raise ValueError('manifest identity mismatch')
    if digest(fixture / 'independent-oracle.json') != ORACLE_SHA256:
        raise ValueError('oracle identity mismatch')
    manifest = json.loads((fixture / 'fixture-manifest.json').read_text())
    oracle = json.loads((fixture / 'independent-oracle.json').read_text())
    table = fixture / 'table'
    verify_objects(table, manifest['objects'])
    binary_sha256 = digest(binary)
    results = []
    for cell, expected_error in cases(oracle):
        case = output / cell['id']
        case.mkdir()
        packet = case / 'packet.json'
        packet.write_text(json.dumps(cell, indent=2) + '\n')
        args = [str(binary.resolve()), str(packet.resolve()), str(table.resolve()), str((case / 'spill').resolve())]
        try:
            process = subprocess.run(args, text=True, capture_output=True, timeout=120)
            receipt = dict(argv=args, exit_status=process.returncode, stdout=process.stdout, stderr=process.stderr)
        except subprocess.TimeoutExpired as error:
            receipt = dict(argv=args, exit_status=None, timeout_seconds=120,
                           stdout=(error.stdout or b'').decode(errors='replace'),
                           stderr=(error.stderr or b'').decode(errors='replace'))
        (case / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n')
        passed = False
        if expected_error is not None:
            # A crash, timeout, or unrelated failure does not prove oracle enforcement.
            passed = (receipt['exit_status'] == 1 and not receipt['stdout']
                      and expected_error in receipt['stderr'])
        elif receipt['exit_status'] == 0:
            try:
                validate_report(json.loads(receipt['stdout']), cell)
                passed = True
            except (KeyError, ValueError, TypeError):
                pass
        results.append(dict(id=cell['id'], passed=passed, expected_error=expected_error,
                            receipt_sha256=digest(case / 'receipt.json')))
    verify_objects(table, manifest['objects'])
    if digest(binary) != binary_sha256:
        raise ValueError('binary changed during execution')
    summary = dict(passed=all(r['passed'] for r in results), results=results,
                   binary_sha256=binary_sha256, manifest_sha256=MANIFEST_SHA256,
                   oracle_sha256=ORACLE_SHA256,
                   scope='native provider correctness and oracle guards only; no performance or product claim')
    (output / 'results.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary))
    return summary['passed']


if __name__ == '__main__':
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    raise SystemExit(0 if run(*(Path(a) for a in sys.argv[1:])) else 1)
