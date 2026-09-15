"""Run the pinned Parquet fixture checker and retain positive/negative receipts.

Usage: check_shredded_variant_reader.py <binary> <shredded-variant-root> <new-output>
"""
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys


def check(binary, corpus, output):
    output.mkdir(exist_ok=False)
    results = []

    def run(name, root, expected_error=None):
        command = [str(binary.resolve()), str(root.resolve())]
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=30)
        except subprocess.TimeoutExpired as error:
            receipt = dict(name=name, argv=command, exit_status=None, timeout_seconds=30,
                           stdout=(error.stdout or b'').decode(errors='replace'),
                           stderr=(error.stderr or b'').decode(errors='replace'))
            (output / (name + '.json')).write_text(json.dumps(receipt, indent=2) + '\n')
            raise
        receipt = dict(name=name, argv=command, exit_status=result.returncode,
                       stdout=result.stdout, stderr=result.stderr, expected_error=expected_error)
        (output / (name + '.json')).write_text(json.dumps(receipt, indent=2) + '\n')
        if expected_error is None:
            report = json.loads(result.stdout)
            if result.returncode or report['status'] != 'passed' or report['rows'] != 21 or report['sql_nulls'] != 1 or len(report['files']) != 15:
                raise RuntimeError(name + ': positive oracle check failed')
        elif result.returncode == 0 or result.stdout.strip() or expected_error not in result.stderr:
            raise RuntimeError(name + ': negative case failed to reject without success output')
        results.append(dict(name=name, exit_status=result.returncode, expected_error=expected_error))

    for spelling in ('stable', 'preview'):
        run(spelling, corpus / spelling)
    cases = [('extra-object', 'table object closure mismatch'),
             ('missing-object', 'No such file'), ('symlink', 'symlink fixture path'),
             ('manifest-tamper', 'pinned manifest or oracle hash mismatch'),
             ('oracle-tamper', 'pinned manifest or oracle hash mismatch'),
             ('expected-binary-tamper', 'expected binary hash mismatch'),
             ('parquet-tamper', 'object hash, size, or uniqueness mismatch')]
    for name, error in cases:
        root = output / name
        shutil.copytree(corpus / 'stable', root)
        if name == 'extra-object':
            (root / 'table/extra.parquet').write_bytes(b'undeclared')
        elif name == 'missing-object':
            (root / 'table/case-001.parquet').rename(root / 'retained-original.parquet')
        elif name == 'symlink':
            original = root / 'table/case-001.parquet'
            original.rename(root / 'retained-original.parquet')
            original.symlink_to('../retained-original.parquet')
        else:
            target = {'manifest-tamper':'fixture-manifest.json', 'oracle-tamper':'independent-oracle.json',
                      'expected-binary-tamper':'expected/case-001_row-0.variant.bin',
                      'parquet-tamper':'table/case-001.parquet'}[name]
            path = root / target
            body = bytearray(path.read_bytes())
            body[len(body)//2] ^= 1
            path.write_bytes(body)
        run(name, root, error)
    summary = dict(binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                   scope='direct Parquet fixture validation only', checks=results)
    (output / 'results.json').write_text(json.dumps(summary, indent=2) + '\n')
    print(json.dumps(summary))


if __name__ == '__main__':
    if len(sys.argv) != 4:
        raise SystemExit(__doc__)
    check(*(Path(arg) for arg in sys.argv[1:]))
