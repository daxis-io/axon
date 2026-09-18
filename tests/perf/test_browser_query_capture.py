"""Full-result regression: previews cannot establish schema or relation correctness."""
import base64
import copy
import hashlib
import unittest

import pyarrow as pa
from check_browser_query_capture import check_capture


def ipc(table):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def capture(data, delivery='chunked_buffers'):
    result = dict(format='stream', content_type='application/vnd.apache.arrow.stream',
                  delivery=delivery, byte_length=len(data), chunk_count=1)
    terminal = dict(worker=0, at_ms=2, message=dict(success=dict(
        request_id='query', response=dict(executed_on='browser_wasm'), result=result)))
    if delivery == 'single_buffer':
        terminal['ipc_base64'] = base64.b64encode(data).decode()
        frames = [terminal]
    else:
        frames = [dict(worker=0, at_ms=1, ipc_base64=base64.b64encode(data).decode(),
                       message=dict(arrow_ipc_chunk=dict(request_id='query', sequence=0,
                           byte_offset=0, byte_length=len(data)))), terminal]
    return dict(frames=frames, errors=[])


class FullResultCheck(unittest.TestCase):
    def test_entire_relation_and_nullability_not_only_preview(self):
        schema = pa.schema([pa.field('id', pa.int64(), nullable=False)])
        expected = ipc(pa.Table.from_arrays([pa.array(range(600))], schema=schema))
        digest = hashlib.sha256(expected).hexdigest()
        for delivery in ('chunked_buffers', 'single_buffer'):
            result = check_capture(capture(expected, delivery), expected, digest, 0, 'query')
            self.assertEqual(result['rows'], 600)
            self.assertEqual(result['first_public_chunk_ms'], None if delivery == 'single_buffer' else 1)
        wrong_rows = ipc(pa.Table.from_arrays([pa.array([*range(599), 900])], schema=schema))
        wrong_schema = ipc(pa.table({'id': range(600)}))
        for wrong in (wrong_rows, wrong_schema):
            with self.assertRaisesRegex(ValueError, 'schema|relation'):
                check_capture(capture(wrong), expected, digest, 0, 'query')
        with self.assertRaisesRegex(ValueError, 'oracle identity'):
            check_capture(capture(expected), expected, '0'*64, 0, 'query')

    def test_missing_corrupt_late_cross_worker_and_failed_capture_are_rejected(self):
        expected = ipc(pa.table({'id': [1, 2, 3]}))
        digest = hashlib.sha256(expected).hexdigest()
        original = capture(expected)
        variants = []
        missing = copy.deepcopy(original); missing['frames'].pop(0); variants.append(missing)
        late = copy.deepcopy(original); late['frames'].reverse(); variants.append(late)
        duplicate = copy.deepcopy(original); duplicate['frames'].append(duplicate['frames'][-1]); variants.append(duplicate)
        other = copy.deepcopy(original); other['frames'][0]['worker'] = 1; variants.append(other)
        failed = copy.deepcopy(original); failed['errors'] = ['capture limit']; variants.append(failed)
        bad_offset = copy.deepcopy(original); bad_offset['frames'][0]['message']['arrow_ipc_chunk']['byte_offset'] = 1; variants.append(bad_offset)
        for field in ('sequence', 'byte_offset', 'byte_length'):
            bad = copy.deepcopy(original)
            bad['frames'][0]['message']['arrow_ipc_chunk'][field] = float(bad['frames'][0]['message']['arrow_ipc_chunk'][field])
            variants.append(bad)
        bad = copy.deepcopy(original); bad['frames'][0]['worker'] = False; variants.append(bad)
        bad = copy.deepcopy(original); bad['frames'][-1]['message']['success']['result']['chunk_count'] = True; variants.append(bad)
        for value in variants:
            with self.subTest(value=value), self.assertRaises(ValueError):
                check_capture(value, expected, digest, 0, 'query')


if __name__ == '__main__':
    unittest.main()
