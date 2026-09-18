"""Validate full browser IPC against an independently frozen Arrow relation.

Usage: check_browser_query_capture.py capture.json oracle.arrow oracle_sha256 worker request_id new_result.json
PyArrow is a qualification-only decoder; it does not compute the expected relation.
"""
import base64
import hashlib
import json
import math
from pathlib import Path
import sys

import pyarrow as pa

MAX_BYTES = 8 * 1024 * 1024


def check_capture(capture, oracle, oracle_sha256, worker, request_id):
    def counter(value):
        if type(value) is not int or not 0 <= value <= 2**53 - 1:
            raise ValueError('invalid integer capture counter')
        return value

    counter(worker)
    if not isinstance(request_id, str) or not request_id:
        raise ValueError('invalid request identity')
    if hashlib.sha256(oracle).hexdigest() != oracle_sha256:
        raise ValueError('oracle identity mismatch')
    if len(oracle) > MAX_BYTES or capture['errors'] or len(capture['frames']) > 10_000:
        raise ValueError('incomplete or oversized capture/oracle')
    frames = []
    for frame in capture['frames']:
        counter(frame['worker'])
        if frame['worker'] != worker:
            continue
        message = frame['message']
        if 'worker_error' in message:
            raise ValueError('worker failed during capture')
        selected = [key for key in ('success', 'error', 'arrow_ipc_chunk')
                    if key in message and message[key].get('request_id') == request_id]
        if len(selected) > 1:
            raise ValueError('ambiguous captured envelope')
        if selected:
            now = frame['at_ms']
            if isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now) or now < 0:
                raise ValueError('invalid capture timestamp')
            if frames and now < frames[-1][1]['at_ms']:
                raise ValueError('capture timestamps out of order')
            frames.append((selected[0], frame))
    terminals = [f for kind, f in frames if kind in ('success', 'error')]
    if len(terminals) != 1 or not frames or frames[-1][0] != 'success':
        raise ValueError('requires exactly one final successful terminal; no late chunks')
    terminal = terminals[0]
    success = terminal['message']['success']
    if success['response'].get('executed_on') != 'browser_wasm' or success['response'].get('fallback_reason') is not None:
        raise ValueError('query did not exclusively execute in browser WASM')
    result = success['result']
    counter(result['byte_length'])
    counter(result['chunk_count'])
    if result['format'] != 'stream' or result['content_type'] != 'application/vnd.apache.arrow.stream':
        raise ValueError('expected Arrow IPC stream')
    pieces = []
    size = 0
    for sequence, (kind, frame) in enumerate(frames):
        if kind == 'success' and result['delivery'] == 'chunked_buffers':
            if 'ipc_base64' in frame:
                raise ValueError('chunked terminal contains bytes')
            continue
        encoded = frame.get('ipc_base64')
        if not isinstance(encoded, str) or len(encoded) > ((MAX_BYTES + 2) // 3) * 4:
            raise ValueError('missing or oversized captured bytes')
        data = base64.b64decode(encoded, validate=True)
        if kind == 'arrow_ipc_chunk':
            chunk = frame['message'][kind]
            for field in ('sequence', 'byte_offset', 'byte_length'):
                counter(chunk[field])
            if result['delivery'] != 'chunked_buffers' or (chunk['sequence'], chunk['byte_offset'], chunk['byte_length']) != (sequence, size, len(data)):
                raise ValueError('chunk sequence/offset/length mismatch')
        elif result['delivery'] != 'single_buffer' or sequence != 0:
            raise ValueError('invalid single-buffer delivery')
        size += len(data)
        if size > MAX_BYTES:
            raise ValueError('captured IPC exceeds output budget')
        pieces.append(data)
    if size != result['byte_length'] or len(pieces) != result['chunk_count']:
        raise ValueError('missing chunks or wrong result length/count')
    actual_bytes = b''.join(pieces)
    actual_source = pa.BufferReader(actual_bytes)
    with pa.ipc.open_stream(actual_source) as reader:
        actual = reader.read_all()
    if actual_source.tell() != len(actual_bytes):
        raise ValueError('trailing IPC data')
    with pa.ipc.open_stream(oracle) as reader:
        expected = reader.read_all()
    if not actual.schema.equals(expected.schema, check_metadata=True):
        raise ValueError('full output schema differs from independent oracle')
    if not actual.equals(expected, check_metadata=True):
        raise ValueError('complete ordered relation differs from independent oracle')
    return dict(passed=True, rows=actual.num_rows, schema=str(actual.schema),
                result_sha256=hashlib.sha256(actual_bytes).hexdigest(), oracle_sha256=oracle_sha256,
                worker=worker, request_id=request_id, bytes=size,
                first_public_chunk_ms=next((f['at_ms'] for kind, f in frames if kind == 'arrow_ipc_chunk'), None),
                first_public_bytes_ms=frames[0][1]['at_ms'], raw_public_terminal_ms=terminal['at_ms'],
                decoder_pyarrow=pa.__version__,
                scope='full IPC relation/schema equality; not SDK completion, memory or performance qualification')


if __name__ == '__main__':
    if len(sys.argv) != 7:
        raise SystemExit(__doc__)
    capture_path, oracle_path, digest, worker, request_id, output = sys.argv[1:]
    with Path(output).open('x') as receipt:
        try:
            if Path(capture_path).stat().st_size > 32 * 1024 * 1024 or Path(oracle_path).stat().st_size > MAX_BYTES:
                raise ValueError('capture/oracle file exceeds admission limit')
            report = check_capture(json.loads(Path(capture_path).read_text()), Path(oracle_path).read_bytes(), digest, int(worker), request_id)
        except Exception as error:
            json.dump(dict(passed=False, error=f'{type(error).__name__}: {error}'), receipt, indent=2)
            raise
        json.dump(report, receipt, indent=2)
        receipt.write('\n')
